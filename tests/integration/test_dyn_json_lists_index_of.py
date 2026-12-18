"""Execute the fixes for the defects the conformance suite v0.7.0 exposed, where
the suite does not execute them (see tests/test_dyn_json_lists_index_of.py for
the text):

- Comprehensions over a ``dyn`` list of objects under a JSON column (jsonb and
  json on PostgreSQL) other than exists(): all(), exists_one(), filter(),
  map(), a bracketed key, a path of two keys, a JSON value on the right of the
  comparison, and the same list read as text when no field is read.
- On DuckDB, the bare ``v->>'k' = ...`` condition of a comprehension over a
  typed JSON array of objects.
- indexOf() with an offset bound as a parameter.

A table of its own, as the shared seed data has none of these values.
"""

from __future__ import annotations

import json
import re
from typing import Any

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql.dialect._base import Dialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

pytestmark = pytest.mark.integration

TABLE = "dyn_rows"
# name, meta (jsonb on PostgreSQL), attrs (the same document; json on
# PostgreSQL), items (meta's variants as a typed array of objects)
ROWS: list[tuple[str, dict[str, Any]]] = [
    (
        "Carol",
        {
            "labels": ["new"],
            "variants": [{"color": "red", "sku": {"code": "A1"}}, {"color": "blue"}],
        },
    ),
    ("Hugo", {"labels": ["old"], "variants": [{"color": "blue", "sku": {"code": None}}]}),
    ("bob", {"labels": [], "variants": [{"color": "red"}, {"color": "red", "sku": {}}]}),
    ("ann", {"labels": ["new"], "variants": []}),
]
SCHEMAS = {
    TABLE: Schema(
        [
            FieldSchema("name"),
            FieldSchema("meta", is_json=True, is_jsonb=True),
            FieldSchema("attrs", is_json=True),
            FieldSchema(
                "items", repeated=True, is_json=True, is_jsonb=True, element_type="jsonb"
            ),
        ]
    )
}


def _setup(conn: Any, db: str) -> None:
    def values(row: tuple[str, dict[str, Any]]) -> list[Any]:
        name, doc = row
        return [name, json.dumps(doc), json.dumps(doc), json.dumps(doc["variants"])]

    if db in ("duckdb", "sqlite"):
        if db == "duckdb":
            ddl = (
                f"CREATE OR REPLACE TABLE {TABLE} (name VARCHAR, meta JSON, attrs JSON,"
                " items JSON)"
            )
            insert = f"INSERT INTO {TABLE} VALUES ($1, $2, $3, $4)"
        else:
            conn.execute(f"DROP TABLE IF EXISTS {TABLE}")
            ddl = f"CREATE TABLE {TABLE} (name TEXT, meta TEXT, attrs TEXT, items TEXT)"
            insert = f"INSERT INTO {TABLE} VALUES (?, ?, ?, ?)"
        conn.execute(ddl)
        for row in ROWS:
            conn.execute(insert, values(row))
        return
    cur = conn.cursor()
    cur.execute(f"DROP TABLE IF EXISTS {TABLE}")
    if db == "pg":
        cur.execute(f"CREATE TABLE {TABLE} (name TEXT, meta JSONB, attrs JSON, items JSONB)")
    else:
        # Case-sensitive, as CEL compares strings exactly.
        cs = "CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs"
        cur.execute(
            f"CREATE TABLE {TABLE} (name VARCHAR(20) {cs}, meta JSON, attrs JSON, items JSON)"
        )
    for row in ROWS:
        cur.execute(f"INSERT INTO {TABLE} VALUES (%s, %s, %s, %s)", values(row))
    conn.commit()
    cur.close()


def _query(conn: Any, db: str, where: str, params: list[Any] | None = None) -> set[str]:
    query = f"SELECT name FROM {TABLE} WHERE {where}"
    if db in ("duckdb", "sqlite"):
        return {r[0] for r in conn.execute(query, params or []).fetchall()}
    # psycopg and mysql-connector take %s.
    if params:
        query = re.sub(r"\$\d+", "%s", query) if db == "pg" else query.replace("?", "%s")
    cur = conn.cursor()
    try:
        cur.execute(query, tuple(params) if params else None)
        return {r[0] for r in cur.fetchall()}
    except Exception:
        # The connection is shared by the session: leave it usable.
        conn.rollback()
        raise
    finally:
        cur.close()


def _db_params(*names: str) -> list[Any]:
    all_dbs = {
        "pg": pytest.param(
            ("pg", PostgresDialect()), id="pg", marks=(pytest.mark.docker, pytest.mark.postgres)
        ),
        "mysql": pytest.param(
            ("mysql", MySQLDialect()), id="mysql", marks=(pytest.mark.docker, pytest.mark.mysql)
        ),
        "duckdb": pytest.param(("duckdb", DuckDBDialect()), id="duckdb", marks=pytest.mark.duckdb),
        "sqlite": pytest.param(("sqlite", SQLiteDialect()), id="sqlite", marks=pytest.mark.sqlite),
    }
    return [all_dbs[n] for n in names]


@pytest.fixture(params=_db_params("pg", "mysql", "duckdb", "sqlite"))
def any_db(request) -> tuple[Any, Dialect, str]:
    db, dialect = request.param
    conn = request.getfixturevalue(f"{db}_db")
    _setup(conn, db)
    return conn, dialect, db


V = f"{TABLE}.meta.variants"
A = f"{TABLE}.attrs.variants"


@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        # all() is true over an empty list.
        (f'{V}.all(v, v.color == "red")', {"bob", "ann"}),
        (f'{A}.all(v, v.color == "red")', {"bob", "ann"}),
        (f"{V}.exists_one(v, has(v.sku))", {"Carol", "Hugo", "bob"}),
        (f'{V}.exists(v, v["color"] == "blue")', {"Carol", "Hugo"}),
        (f'{V}.exists(v, v.sku.code == "A1")', {"Carol"}),
        (f'{A}.exists(v, v.sku.code == "A1")', {"Carol"}),
        (f'{V}.exists(v, "blue" == v.color)', {"Carol", "Hugo"}),
        (f'{V}.exists(v, v.color == "red" || v.color == "blue")', {"Carol", "Hugo", "bob"}),
        (f"{V}.filter(v, has(v.sku)).size() == 2", set()),
        (f'{V}.filter(v, v.color == "red").size() == 2', {"bob"}),
        (f'{V}.map(v, v.color).exists(c, c == "blue")', {"Carol", "Hugo"}),
        # No field is read: the elements are taken as text.
        (f'{TABLE}.meta.labels.exists(l, l == "new")', {"Carol", "ann"}),
        # A typed array of objects (the bare condition on DuckDB).
        (f'{TABLE}.items.exists(i, i.color == "blue")', {"Carol", "Hugo"}),
        (f'{TABLE}.items.all(i, i.color.startsWith("r"))', {"bob", "ann"}),
    ],
)
def test_comprehensions(any_db, cel, expected):
    conn, dialect, db = any_db
    assert _query(conn, db, convert(cel, dialect=dialect, schemas=SCHEMAS)) == expected


@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        (f'{V}.exists(v, v.color == "blue")', {"Carol", "Hugo"}),
        (f'{TABLE}.name.indexOf("o", 2) == 3', {"Carol", "Hugo"}),
    ],
)
def test_parameterized(any_db, cel, expected):
    conn, dialect, db = any_db
    result = convert_parameterized(cel, dialect=dialect, schemas=SCHEMAS)
    assert _query(conn, db, result.sql, list(result.parameters)) == expected
