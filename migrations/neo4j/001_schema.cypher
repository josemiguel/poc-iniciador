// Neo4j Ontology Schema — GitHub Knowledge Graph
// Run this once at startup (idempotent via IF NOT EXISTS / MERGE)

// ─── Constraints ──────────────────────────────────────────────────────────────
CREATE CONSTRAINT user_pg_id IF NOT EXISTS
  FOR (u:User) REQUIRE u.pg_id IS UNIQUE;

CREATE CONSTRAINT repo_pg_id IF NOT EXISTS
  FOR (r:Repository) REQUIRE r.pg_id IS UNIQUE;

CREATE CONSTRAINT commit_sha IF NOT EXISTS
  FOR (c:Commit) REQUIRE c.sha IS UNIQUE;

CREATE CONSTRAINT datasource_name IF NOT EXISTS
  FOR (d:DataSource) REQUIRE d.name IS UNIQUE;

// ─── Indexes ──────────────────────────────────────────────────────────────────
CREATE INDEX user_login IF NOT EXISTS
  FOR (u:User) ON (u.login);

CREATE INDEX repo_full_name IF NOT EXISTS
  FOR (r:Repository) ON (r.full_name);

CREATE INDEX repo_language IF NOT EXISTS
  FOR (r:Repository) ON (r.language);

CREATE INDEX commit_author_login IF NOT EXISTS
  FOR (c:Commit) ON (c.author_login);

// ─── DataSource Virtual Nodes ─────────────────────────────────────────────────
// These nodes describe WHERE the authoritative data for each entity lives.
// They act as a virtual registry connecting the Neo4j graph to external stores.

// Postgres data sources
MERGE (:DataSource {
  name:        'postgres_users',
  type:        'postgres',
  host:        'postgres',
  port:        5432,
  database:    'github_db',
  schema:      'public',
  table:       'users',
  key_column:  'id'
});

MERGE (:DataSource {
  name:        'postgres_repositories',
  type:        'postgres',
  host:        'postgres',
  port:        5432,
  database:    'github_db',
  schema:      'public',
  table:       'repositories',
  key_column:  'id'
});

MERGE (:DataSource {
  name:        'postgres_commits',
  type:        'postgres',
  host:        'postgres',
  port:        5432,
  database:    'github_db',
  schema:      'public',
  table:       'commits',
  key_column:  'sha'
});

// Qdrant vector data sources
MERGE (:DataSource {
  name:        'qdrant_github_repos',
  type:        'qdrant',
  host:        'qdrant',
  port:        6333,
  collection:  'github_repos',
  key_field:   'postgres_id',
  vector_size: 384,
  distance:    'Cosine',
  text_fields: ['name', 'description']
});

MERGE (:DataSource {
  name:        'qdrant_github_commits',
  type:        'qdrant',
  host:        'qdrant',
  port:        6333,
  collection:  'github_commits',
  key_field:   'postgres_id',
  vector_size: 384,
  distance:    'Cosine',
  text_fields: ['message']
});

MERGE (:DataSource {
  name:        'qdrant_github_users',
  type:        'qdrant',
  host:        'qdrant',
  port:        6333,
  collection:  'github_users',
  key_field:   'postgres_id',
  vector_size: 384,
  distance:    'Cosine',
  text_fields: ['login', 'bio']
});
