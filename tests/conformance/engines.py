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
    """Run a statement; with parameters, as a server-side prepared statement.

    With no parameters the text is sent untouched. With parameters the
    statement, with MySQL's own "?" placeholders, is prepared and executed by
    the server through SQL: PREPARE, a user variable for each value, and
    EXECUTE ... USING. mysql-connector-python's prepared cursor (the binary
    protocol) is not used: its pure-Python client (9.6.0) waits forever for
    the rows of some statements the server answers at once, such as
    ``SELECT id FROM people WHERE DATE(?) > birthday + INTERVAL age - ? DAY``
    (timestamps/date_plus_interval_expression) or ``EXTRACT(...) - ? = ?``,
    and its C extension, which does not hang, is not installed everywhere
    and reports a statement that fails to prepare as "2006 MySQL server has
    gone away" rather than the server's error. A user variable takes the type
    of its value, as a bound parameter does: an int is a BIGINT, a float a
    DOUBLE, a str a string, bytes a binary string, None NULL.
    """
    cursor = conn.cursor()
    try:
        if not parameters:
            cursor.execute(query)
            return cursor.fetchall() if cursor.with_rows else None
        cursor.execute("SET @pycel2sql_query = %s", (query,))
        cursor.execute("PREPARE pycel2sql_statement FROM @pycel2sql_query")
        try:
            names = []
            for number, value in enumerate(parameters, start=1):
                name = f"@pycel2sql_p{number}"
                # A float written as a literal would be a DECIMAL.
                cast = "CAST(%s AS DOUBLE)" if isinstance(value, float) else "%s"
                cursor.execute(f"SET {name} = {cast}", (value,))
                names.append(name)
            cursor.execute(f"EXECUTE pycel2sql_statement USING {', '.join(names)}")
            return cursor.fetchall() if cursor.with_rows else None
        finally:
            cursor.execute("DEALLOCATE PREPARE pycel2sql_statement")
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
        # SPEC.md ("Tested engines"): a TIMESTAMP column (people.logged_at)
        # reads as the instant it holds only in a UTC session.
        "SET time_zone = '+00:00'",
        f"DROP DATABASE IF EXISTS {DATABASE}",
        f"CREATE DATABASE {DATABASE} CHARACTER SET utf8mb4",
        f"USE {DATABASE}",
    ):
        _run_mysql(conn, statement, None)
    return _Session("mysql", conn, _run_mysql)


# ---------------------------------------------------------------------------
# OpenSearch: no SQL DDL. Each dataset is an index created from
# fixtures/opensearch/<dataset>.json and filled from <dataset>.ndjson, and
# queries go through the SQL plugin (POST /_plugins/_sql?format=jdbc), as the
# suite's own runner (cmd/conformance/opensearch.go) does.
# ---------------------------------------------------------------------------

# The plugin runs each condition it cannot turn into a query as a new script;
# the default limit (75 every 5 minutes) is less than the cases need.
_OPENSEARCH_CLUSTER_SETTINGS = {
    "persistent": {"script.context.filter.max_compilations_rate": "10000/1m"}
}


def _opensearch_param(value: Any) -> dict[str, Any]:
    """A bound value as an entry of the SQL plugin's ``parameters`` array."""
    if isinstance(value, bool):  # before int: bool is an int in Python
        return {"type": "boolean", "value": value}
    if isinstance(value, int):
        return {"type": "long", "value": value}
    if isinstance(value, float):
        return {"type": "double", "value": value}
    if isinstance(value, str):
        return {"type": "string", "value": value}
    raise ValueError(f"no OpenSearch parameter type for {type(value).__name__}")


class OpenSearchSession:
    """The fixtures loaded into an OpenSearch node, queried through its SQL
    plugin.

    A query that the plugin's current engine cannot plan falls back to its
    legacy engine; SPEC.md ("OpenSearch") requires the current engine, so such
    a query fails here, as a query error does.
    """

    name = "opensearch"

    def __init__(self, url: str, suite_dir: Path = SUITE_DIR) -> None:
        self._url = url.rstrip("/")
        self._request("PUT", "/_cluster/settings", _OPENSEARCH_CLUSTER_SETTINGS)
        fixtures = suite_dir / "fixtures" / "opensearch"
        for index_file in sorted(fixtures.glob("*.json")):
            index = index_file.stem
            self._request("DELETE", f"/{index}", None, ok=(200, 404))
            self._request("PUT", f"/{index}", index_file.read_bytes())
            docs = index_file.with_suffix(".ndjson").read_bytes()
            result = self._request(
                "POST", "/_bulk?refresh=true", docs, content_type="application/x-ndjson"
            )
            if result.get("errors"):
                raise RuntimeError(f"fixtures/opensearch/{index}.ndjson: bulk load failed")
        ENGINE_VERSIONS[self.name] = str(self._request("GET", "/", None)["version"]["number"])

    def _request(
        self,
        method: str,
        path: str,
        body: Any,
        *,
        content_type: str = "application/json",
        ok: tuple[int, ...] = (200,),
    ) -> Any:
        import json
        import urllib.error
        import urllib.request

        data = body if isinstance(body, bytes) or body is None else json.dumps(body).encode()
        request = urllib.request.Request(self._url + path, data=data, method=method)
        if data is not None:
            request.add_header("Content-Type", content_type)
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                status, payload = response.status, response.read()
        except urllib.error.HTTPError as exc:
            status, payload = exc.code, exc.read()
        if status not in ok:
            raise RuntimeError(
                f"{method} {path}: {status} {' '.join(payload.decode('utf-8', 'replace').split())}"
            )
        return json.loads(payload) if payload else None

    def query_ids(self, query: str, parameters: Sequence[Any] | None) -> list[int]:
        body: dict[str, Any] = {"query": query}
        if parameters:
            body["parameters"] = [_opensearch_param(v) for v in parameters]
        result = self._request("POST", "/_plugins/_sql?format=jdbc", body, ok=(200, 400, 500, 503))
        if not isinstance(result, dict) or "error" in result or "datarows" not in result:
            error = result.get("error") if isinstance(result, dict) else result
            if isinstance(error, dict):
                error = f"{error.get('type')}: {error.get('reason')}: {error.get('details')}"
            raise RuntimeError(" ".join(str(error).split()))
        # Asked to explain a query, the current engine answers with its plan
        # under "root"; the legacy engine with the search request it sends.
        plan = self._request("POST", "/_plugins/_sql/_explain", body)
        if not isinstance(plan, dict) or "root" not in plan:
            raise RuntimeError("the query runs on the SQL plugin's legacy engine only")
        return sorted({int(row[0]) for row in result["datarows"]})

    def close(self) -> None:
        pass


def open_opensearch(url: str) -> OpenSearchSession:
    """The fixtures loaded into the OpenSearch node at ``url``."""
    return OpenSearchSession(url)
