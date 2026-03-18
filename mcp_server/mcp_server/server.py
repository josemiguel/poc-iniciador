"""
MCP server entrypoint.

Exposes two tools to Claude / Claude Code:
  - query_source    : low-level queries against Postgres or Qdrant
  - query_ontology  : federated queries via the Neo4j virtual ontology

Transport options:
  stdio (default for Claude Code integration)
  http  (for Docker / remote access)

Usage:
  # stdio (for Claude Code .mcp.json config)
  python -m mcp_server.server

  # HTTP (used inside Docker)
  python -m mcp_server.server --transport http --port 8000
"""
from __future__ import annotations

import argparse
import os

from dotenv import load_dotenv
from fastmcp import FastMCP

from mcp_server.tools.query_ontology import QueryOntologyInput, query_ontology
from mcp_server.tools.query_source import QuerySourceInput, query_source

load_dotenv()

mcp = FastMCP(
    name="github-data-mcp",
    version="1.0.0",
    instructions=(
        "This MCP server provides access to a GitHub data platform with three backing stores: "
        "Postgres (structured data), Qdrant (semantic vector search), and Neo4j (ontology/relationships). "
        "\n\n"
        "Use query_source for targeted, low-level queries when you know exactly which table or "
        "collection to query.\n"
        "Use query_ontology when you want to traverse relationships between entities, perform "
        "semantic search, or need the system to automatically federate across stores."
    ),
)

# Register tools with FastMCP
mcp.tool()(query_source)
mcp.tool()(query_ontology)


def main() -> None:
    parser = argparse.ArgumentParser(description="GitHub Data MCP Server")
    parser.add_argument(
        "--transport",
        choices=["stdio", "http"],
        default="stdio",
        help="Transport mode: 'stdio' (default, for Claude Code) or 'http' (for Docker).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("MCP_PORT", "8000")),
        help="Port for HTTP transport (default: 8000).",
    )
    args = parser.parse_args()

    if args.transport == "http":
        mcp.run(transport="streamable-http", host="0.0.0.0", port=args.port)
    else:
        mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
