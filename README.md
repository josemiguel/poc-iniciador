# poc-iniciador — GitHub Ingestion + Semantic Query Platform

A monorepo that ingests GitHub data, stores it in Postgres, builds semantic embeddings in Qdrant, models an ontology in Neo4j, and exposes a 2-tool MCP server for Claude Code.

## Architecture

```
GitHub API
    │
    ▼
┌─────────────────────────────────────┐
│           Dagster Pipeline          │
│  github_users / repositories /      │
│  commits  →  upsert_*  →            │
│  upsert_*_embeddings  →             │
│  populate_neo4j_*                   │
└──────┬──────────┬──────────┬────────┘
       │          │          │
       ▼          ▼          ▼
  Postgres     Qdrant      Neo4j
  (rows)    (embeddings) (ontology)
       │          │          │
       └──────────┴──────────┘
                  │
                  ▼
          MCP Server (Claude Code)
          ├── query_source
          └── query_ontology
```

### Services (Docker Compose)

| Service | URL | Purpose |
|---|---|---|
| `postgres` | `localhost:5432` | Structured data store |
| `qdrant` | `localhost:6333` | Vector embeddings |
| `neo4j` | `localhost:7474` (UI) / `7687` (Bolt) | Ontology graph |
| `dagster-webserver` | `localhost:3000` | Dagster UI |
| `dagster-daemon` | — | Schedules & sensors |
| `mcp-server` | `localhost:8000` | MCP HTTP endpoint |

---

## Quick Start

### 1. Prerequisites

- Docker ≥ 24 with Docker Compose v2
- A GitHub Personal Access Token with `read:org`, `repo`, `read:user` scopes

### 2. Configure environment

```bash
cp .env.example .env
# Edit .env and fill in:
#   GITHUB_TOKEN=ghp_...
#   GITHUB_ORG=your-org
#   POSTGRES_PASSWORD=your-password
#   NEO4J_PASSWORD=your-password
```

### 3. Start all services

```bash
docker compose up -d
```

Watch logs:
```bash
docker compose logs -f dagster-webserver
```

Wait for all services to be healthy (≈60s for Neo4j first boot):
```bash
docker compose ps
```

---

## Running the Dagster Pipeline

### Option A — Dagster UI

Open `http://localhost:3000`, navigate to **Assets**, select all, click **Materialize**.

### Option B — CLI (full pipeline)

```bash
docker compose exec dagster-webserver \
  dagster asset materialize \
  -m github_pipeline.definitions \
  --select "*"
```

### Option C — Run specific asset groups

```bash
# Ingest from GitHub and persist to Postgres only
docker compose exec dagster-webserver \
  dagster job execute -j github_ingestion_job \
  -m github_pipeline.definitions

# Refresh embeddings only
docker compose exec dagster-webserver \
  dagster job execute -j embedding_refresh_job \
  -m github_pipeline.definitions
```

### Asset dependency order

```
github_users ──► upsert_users ──► upsert_user_embeddings
                                         │
github_repositories ──► upsert_repositories ──► upsert_repo_embeddings
         │                                             │
         └──► github_commits ──► upsert_commits ──► upsert_commit_embeddings
                                                       │
create_qdrant_collections ◄────────────────────────────┘
                                                       │
upsert_* ──► populate_neo4j_nodes ──► populate_neo4j_relationships
setup_neo4j_schema (no deps)
```

---

## Verifying the Data Stores

### Postgres

```bash
docker compose exec postgres psql -U github_user -d github_db -c "
  SELECT 'users' AS t, COUNT(*) FROM users
  UNION ALL SELECT 'repositories', COUNT(*) FROM repositories
  UNION ALL SELECT 'commits', COUNT(*) FROM commits;
"
```

### Qdrant

Open `http://localhost:6333/dashboard` → verify collections `github_repos`, `github_commits`, `github_users`.

Or via curl:
```bash
curl http://localhost:6333/collections | python3 -m json.tool
```

### Neo4j

Open `http://localhost:7474`, login with `neo4j` / `<NEO4J_PASSWORD>`, run:
```cypher
MATCH (n) RETURN labels(n)[0] AS label, count(n) AS count
ORDER BY count DESC;
```

---

## MCP Server

### Using from Claude Code (stdio mode — recommended)

Add to your `.mcp.json` (project-level) or `claude_desktop_config.json`:

```json
{
  "mcpServers": {
    "github-data": {
      "command": "docker",
      "args": [
        "exec", "-i", "poc_mcp_server",
        "python", "-m", "mcp_server.server"
      ]
    }
  }
}
```

Or run locally (after `pip install -e mcp_server/`):

```json
{
  "mcpServers": {
    "github-data": {
      "command": "python",
      "args": ["-m", "mcp_server.server"],
      "cwd": "/path/to/poc-iniciador/mcp_server",
      "env": {
        "POSTGRES_HOST": "localhost",
        "POSTGRES_DB": "github_db",
        "POSTGRES_USER": "github_user",
        "POSTGRES_PASSWORD": "changeme",
        "QDRANT_HOST": "localhost",
        "NEO4J_URI": "bolt://localhost:7687",
        "NEO4J_USER": "neo4j",
        "NEO4J_PASSWORD": "changeme"
      }
    }
  }
}
```

### Tool Reference

#### `query_source`

Direct low-level queries against Postgres or Qdrant.

```json
// Example: top Python repos by stars
{
  "source_type": "postgres",
  "target": "repositories",
  "query": {
    "sql": "SELECT full_name, stargazers_count FROM repositories WHERE language = $1 ORDER BY stargazers_count DESC LIMIT 10",
    "params": ["Python"]
  }
}

// Example: semantic search in commits
{
  "source_type": "vector_db",
  "target": "github_commits",
  "query": {
    "text": "fix authentication security vulnerability",
    "limit": 5
  }
}
```

#### `query_ontology`

Federated queries via the Neo4j ontology. Automatically traverses relationships and enriches results from Postgres / Qdrant.

```json
// Example: repos owned by a user with Python language
{
  "intent": "Find Python repositories owned by octocat",
  "entity_types": ["Repository"],
  "relations": ["OWNS"],
  "filters": {"login": "octocat", "language": "Python"}
}

// Example: semantic search with full enrichment
{
  "intent": "Find commits related to database migrations",
  "entity_types": ["Commit"],
  "relations": ["BELONGS_TO"],
  "semantic_query": "database schema migration upgrade"
}
```

### Testing the MCP server manually

```bash
# List available tools
echo '{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}' | \
  docker exec -i poc_mcp_server python -m mcp_server.server

# Call query_source
echo '{
  "jsonrpc":"2.0","id":2,"method":"tools/call",
  "params":{
    "name":"query_source",
    "arguments":{
      "source_type":"postgres",
      "target":"repositories",
      "query":{"sql":"SELECT full_name FROM repositories LIMIT 5","params":[]}
    }
  }
}' | docker exec -i poc_mcp_server python -m mcp_server.server
```

---

## Data Model

### Postgres Tables

| Table | Primary Key | Description |
|---|---|---|
| `users` | `id` (BIGINT) | GitHub users/org members |
| `repositories` | `id` (BIGINT) | GitHub repositories |
| `commits` | `sha` (VARCHAR 40) | Repository commits |

### Qdrant Collections

| Collection | Dimensions | Text Source |
|---|---|---|
| `github_repos` | 384 | `full_name + description + topics` |
| `github_commits` | 384 | `message` |
| `github_users` | 384 | `login + name + bio + company` |

Embedding model: `sentence-transformers/all-MiniLM-L6-v2`

### Neo4j Ontology

**Node Labels:** `User`, `Repository`, `Commit`, `DataSource`

**Relationships:**

| Pattern | Meaning |
|---|---|
| `(User)-[:OWNS]->(Repository)` | User owns a repository |
| `(User)-[:AUTHORED]->(Commit)` | User authored a commit |
| `(Commit)-[:BELONGS_TO]->(Repository)` | Commit is in a repository |
| `(Entity)-[:STORED_IN]->(DataSource)` | Entity data lives in this store |
| `(Entity)-[:HAS_EMBEDDING]->(DataSource)` | Entity has a vector in this collection |

**DataSource nodes** store routing metadata (host, table/collection, key fields) enabling the MCP `query_ontology` tool to automatically federate queries.

---

## Stopping Services

```bash
docker compose down

# Remove all data volumes (destructive!)
docker compose down -v
```
