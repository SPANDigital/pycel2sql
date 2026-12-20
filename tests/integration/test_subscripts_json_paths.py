"""Execute the forms that were invalid SQL before (see
tests/test_subscripts_json_paths_dates.py for the text):

- PostgreSQL: a subscripted list that is not a column, ``(ARRAY[1, 2, 3])[1]``.
- MySQL: a nested JSON path as one path, ``doc->>'$.specs.color'``.
- DuckDB: a nested JSON chain in parentheses, and JSON array membership that
  compares ``json_extract_string(value, '$')``.

The BigQuery date arithmetic cannot be executed here (the emulator is not
BigQuery); it is covered as text only.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql.dialect._base import Dialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.schema import FieldSchema, Schema
from tests.integration.conftest import execute_cel, execute_cel_parameterized, get_names

pytestmark = pytest.mark.integration

ALL_NAMES = {"Alice", "Bob", "Charlie", "Diana", "Eve"}


class TestPostgresSubscript:
    pytestmark = [pytest.mark.docker, pytest.mark.postgres]

    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            ("[1, 2, 3][2] == 1", set()),
            ("[1, 2, 3][age - age] == 1", ALL_NAMES),
            ('name.split("l")[0] == "A"', {"Alice"}),
            ('tags.map(t, t + "!")[0] == "python!"', {"Alice", "Charlie"}),
            ('tags.filter(t, t != "python")[0] == "go"', {"Bob", "Charlie"}),
        ],
    )
    def test_expression_subscript(self, pg_db, cel, expected):
        rows = execute_cel(pg_db, cel, PostgresDialect(), "pg")
        assert get_names(rows) == expected

    def test_parameterized(self, pg_db):
        rows = execute_cel_parameterized(pg_db, "[1, 2, 3][0] == 1", PostgresDialect(), "pg")
        assert get_names(rows) == ALL_NAMES


# ---------------------------------------------------------------------------
# Nested JSON: a table of its own, as the shared seed data is flat.
# ---------------------------------------------------------------------------

DOCS = [
    ("A", {"specs": {"color": "red", "size": {"w": "1"}}, "brand": "Acme"}, ["electronics", "sale"]),
    ("B", {"specs": {"color": "blue", "size": {"w": "2"}}, "brand": "Other"}, ["books"]),
    ("C", {"brand": "Acme"}, []),
]
# The PostgreSQL table is jsonb, and declared so: the JSON null test of != is
# jsonb_typeof there, and json_typeof does not take jsonb.
SCHEMAS = {
    "d": Schema([
        FieldSchema("doc", type="json", is_json=True, is_jsonb=True),
        FieldSchema("tags", type="json", is_json=True, is_jsonb=True),
    ])
}


def _setup(conn: Any, db: str) -> None:
    if db == "duckdb":
        conn.execute("CREATE TABLE IF NOT EXISTS nested_docs (name VARCHAR, doc JSON, tags JSON)")
        conn.execute("DELETE FROM nested_docs")
        for name, doc, tags in DOCS:
            conn.execute("INSERT INTO nested_docs VALUES ($1, $2, $3)", [name, json.dumps(doc), json.dumps(tags)])
        return
    cur = conn.cursor()
    kind = "JSONB" if db == "pg" else "JSON"
    cur.execute(f"CREATE TABLE IF NOT EXISTS nested_docs (name VARCHAR(10), doc {kind}, tags {kind})")
    cur.execute("DELETE FROM nested_docs")
    for name, doc, tags in DOCS:
        cur.execute("INSERT INTO nested_docs VALUES (%s, %s, %s)", (name, json.dumps(doc), json.dumps(tags)))
    conn.commit()
    cur.close()


def _query(conn: Any, db: str, where: str, params: list[Any] | None = None) -> set[str]:
    query = f"SELECT name FROM nested_docs AS d WHERE {where}"
    if db == "duckdb":
        rows = (conn.execute(query, params) if params else conn.execute(query)).fetchall()
        return {r[0] for r in rows}
    cur = conn.cursor()
    try:
        if params:
            # The shared fixtures' drivers take %s placeholders.
            query = query.replace("?", "%s") if db == "mysql" else query
            if db == "pg":
                import re

                query = re.sub(r"\$\d+", "%s", query)
            cur.execute(query, tuple(params))
        else:
            cur.execute(query)
        return {r[0] for r in cur.fetchall()}
    finally:
        cur.close()


NESTED_DBS = [
    pytest.param(("pg", PostgresDialect()), id="pg", marks=(pytest.mark.docker, pytest.mark.postgres)),
    pytest.param(("mysql", MySQLDialect()), id="mysql", marks=(pytest.mark.docker, pytest.mark.mysql)),
    pytest.param(("duckdb", DuckDBDialect()), id="duckdb", marks=pytest.mark.duckdb),
]


@pytest.fixture(params=NESTED_DBS)
def nested_db(request) -> tuple[Any, Dialect, str]:
    db, dialect = request.param
    conn = request.getfixturevalue(f"{db}_db")
    _setup(conn, db)
    return conn, dialect, db


class TestNestedJson:
    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            ('d.doc.brand == "Acme"', {"A", "C"}),
            ('d.doc.specs.color == "red"', {"A"}),
            ('d.doc.specs.color != "red"', {"B"}),
            ('d.doc.specs.size.w == "2"', {"B"}),
            ("has(d.doc.specs.color)", {"A", "B"}),
            # The nested chain on the right of OR. (A single step there,
            # x OR a->>'k' = 'v', fails on DuckDB 1.x, which reads it as
            # (x OR a)->>...; DuckDB 2.0 does not. Not covered here.)
            ('d.doc.brand == "Other" || d.doc.specs.color == "red"', {"A", "B"}),
            ('!(d.doc.specs.color == "red")', {"B"}),
        ],
    )
    def test_schema_path(self, nested_db, cel, expected):
        conn, dialect, db = nested_db
        assert _query(conn, db, convert(cel, dialect=dialect, schemas=SCHEMAS)) == expected

    @pytest.mark.parametrize(
        "cel",
        ['doc.specs.color == "red"', 'doc["specs"]["color"] == "red"', 'doc.specs["color"] == "red"'],
    )
    def test_json_variable_path(self, nested_db, cel):
        conn, dialect, db = nested_db
        where = convert(cel, dialect=dialect, json_variables={"doc"})
        assert _query(conn, db, where) == {"A"}

    def test_parameterized(self, nested_db):
        conn, dialect, db = nested_db
        result = convert_parameterized('d.doc.specs.color == "red"', dialect=dialect, schemas=SCHEMAS)
        assert _query(conn, db, result.sql, list(result.parameters)) == {"A"}


class TestDuckDBJsonArrayMembership:
    pytestmark = pytest.mark.duckdb

    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            ('"electronics" in d.tags', {"A"}),
            ('"books" in d.tags', {"B"}),
            ('"nothing" in d.tags', set()),
            ('!("books" in d.tags)', {"A", "C"}),
        ],
    )
    def test_membership(self, duckdb_db, cel, expected):
        _setup(duckdb_db, "duckdb")
        where = convert(cel, dialect=DuckDBDialect(), schemas=SCHEMAS)
        assert _query(duckdb_db, "duckdb", where) == expected

    def test_parameterized(self, duckdb_db):
        _setup(duckdb_db, "duckdb")
        result = convert_parameterized('"electronics" in d.tags', dialect=DuckDBDialect(), schemas=SCHEMAS)
        assert _query(duckdb_db, "duckdb", result.sql, list(result.parameters)) == {"A"}
