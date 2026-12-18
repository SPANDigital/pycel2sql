"""The four databases the suite's ``rows`` checks run on.

Each engine is one session: the fixture SQL sets the session time zone, so
SPEC.md requires the queries to run in the session that loaded the fixtures.
For the in-memory engines it is also the only connection that sees the tables.

The generated SQL is executed exactly as generated, placeholders included:
every driver is used in the mode that accepts the dialect's own placeholder
(``$1`` for PostgreSQL and DuckDB, ``?`` for MySQL and SQLite), so nothing is
rewritten between the converter and the database.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from tests.conformance.suite import ENGINE_VERSIONS, SUITE_DIR

DATABASE = "conformance"

_VERSION_QUERY = {
    "postgresql": "SHOW server_version",
    "mysql": "SELECT VERSION()",
    "sqlite": "SELECT sqlite_version()",
    "duckdb": "SELECT version()",
}


def fixture_statements(engine: str, suite_dir: Path = SUITE_DIR) -> list[str]:
    """``fixtures/ddl/<engine>.sql``, one statement per line, as SPEC.md reads it:
    blank lines and lines that begin with ``--`` are skipped. The file is UTF-8
    and holds characters outside ASCII."""
    path = suite_dir / "fixtures" / "ddl" / f"{engine}.sql"
    # Split on "\n" only: str.splitlines() would also split on characters such
    # as U+2028 that may legitimately occur inside a statement.
    lines = path.read_text(encoding="utf-8").split("\n")
    return [line for line in lines if line.strip() and not line.startswith("--")]


class _Session:
    """A connection, the fixtures loaded into it, and how to query it."""

    def __init__(self, name: str, conn: Any, run: Callable[[Any, str, Sequence[Any] | None], Any]):
        self.name = name
        self._conn = conn
        self._run = run
        for number, statement in enumerate(fixture_statements(name), start=1):
            try:
                self._run(conn, statement, None)
            except Exception as exc:
                raise RuntimeError(f"fixtures/ddl/{name}.sql, statement {number}: {exc}") from exc
        # Reported in the summary: results can depend on the engine's version.
        ENGINE_VERSIONS[name] = str(self._run(conn, _VERSION_QUERY[name], None)[0][0])

    def query_ids(self, query: str, parameters: Sequence[Any] | None) -> list[int]:
        rows = self._run(self._conn, query, parameters)
        return sorted({int(row[0]) for row in rows or ()})

    def close(self) -> None:
        self._conn.close()


def _run_dbapi(conn: Any, query: str, parameters: Sequence[Any] | None) -> Any:
    """sqlite3 and duckdb: execute on the connection, native placeholders."""
    cursor = conn.execute(query) if not parameters else conn.execute(query, list(parameters))
    return cursor.fetchall() if cursor.description else None


def open_sqlite() -> _Session:
    import sqlite3

    # isolation_level=None is autocommit; a failed query leaves nothing open.
    return _Session("sqlite", sqlite3.connect(":memory:", isolation_level=None), _run_dbapi)



def open_duckdb() -> _Session:
    import duckdb

    return _Session("duckdb", duckdb.connect(":memory:"), _run_dbapi)


def _run_postgresql(conn: Any, query: str, parameters: Sequence[Any] | None) -> Any:
    import psycopg

    # A plain cursor with no parameters sends the text untouched (no "%"
    # handling). RawCursor binds PostgreSQL's own $1, $2, ... placeholders.
    if not parameters:
        cursor = conn.cursor()
        cursor.execute(query)
    else:
        cursor = psycopg.RawCursor(conn)
        cursor.execute(query, list(parameters))
    try:
        return cursor.fetchall() if cursor.description else None
    finally:
        cursor.close()


def open_postgresql(container: Any) -> _Session:
    """An empty database in the given testcontainers PostgreSQL container."""
    import psycopg

    def connect(dbname: str) -> Any:
        return psycopg.connect(
            host=container.get_container_host_ip(),
            port=container.get_exposed_port(5432),
            user=container.username,
            password=container.password,
            dbname=dbname,
            autocommit=True,  # a failed query must not poison the session
        )

    with connect(container.dbname) as admin:
        admin.execute(f"DROP DATABASE IF EXISTS {DATABASE}")
        admin.execute(f"CREATE DATABASE {DATABASE}")
    return _Session("postgresql", connect(DATABASE), _run_postgresql)


def _run_mysql(conn: Any, query: str, parameters: Sequence[Any] | None) -> Any:
    # With no parameters the text is sent untouched. A prepared cursor binds
    # MySQL's own "?" placeholders.
    cursor = conn.cursor(prepared=True) if parameters else conn.cursor()
    try:
        if parameters:
            cursor.execute(query, tuple(parameters))
        else:
            cursor.execute(query)
        return cursor.fetchall() if cursor.with_rows else None
    finally:
        cursor.close()


def open_mysql(container: Any) -> _Session:
    """An empty database in the given testcontainers MySQL container."""
    import mysql.connector

    conn = mysql.connector.connect(
        host=container.get_container_host_ip(),
        port=int(container.get_exposed_port(3306)),
        user="root",  # the container's test user may not create databases
        password=container.root_password,
        autocommit=True,
        # The fixtures hold characters outside ASCII; SPEC.md requires utf8mb4.
        charset="utf8mb4",
        collation="utf8mb4_0900_ai_ci",
        use_unicode=True,
        # The C extension reports a statement that fails to prepare as "2006
        # MySQL server has gone away"; the pure-Python client gives the
        # server's own error, which is what a gap's reason should quote.
        use_pure=True,
    )
    for statement in (
        f"DROP DATABASE IF EXISTS {DATABASE}",
        f"CREATE DATABASE {DATABASE} CHARACTER SET utf8mb4",
        f"USE {DATABASE}",
    ):
        _run_mysql(conn, statement, None)
    return _Session("mysql", conn, _run_mysql)
