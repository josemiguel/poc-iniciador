"""Dagster configurable resource for Neo4j."""
from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Generator

from dagster import ConfigurableResource, get_dagster_logger
from neo4j import GraphDatabase, Driver


class Neo4jResource(ConfigurableResource):
    """Neo4j driver wrapper for running Cypher queries."""

    uri: str
    user: str
    password: str

    @contextmanager
    def get_driver(self) -> Generator[Driver, None, None]:
        driver = GraphDatabase.driver(self.uri, auth=(self.user, self.password))
        try:
            driver.verify_connectivity()
            yield driver
        finally:
            driver.close()

    def run_cypher(
        self, query: str, params: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        """Execute a Cypher statement and return results as a list of dicts."""
        log = get_dagster_logger()
        params = params or {}
        with self.get_driver() as driver:
            with driver.session() as session:
                result = session.run(query, parameters=params)
                records = [dict(r) for r in result]
        log.debug(f"Cypher returned {len(records)} record(s).")
        return records

    def run_cypher_many(self, statements: list[tuple[str, dict]]) -> None:
        """Execute multiple Cypher statements in a single session."""
        with self.get_driver() as driver:
            with driver.session() as session:
                for query, params in statements:
                    session.run(query, parameters=params)
