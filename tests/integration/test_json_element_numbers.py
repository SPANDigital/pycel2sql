"""Execute the fix for the defect the conformance suite v0.8.0 exposed, where
the suite does not execute it (see tests/test_json_element_numbers.py for the
text): a JSON value of CEL type ``dyn`` (a field of a JSON column, or of an
element of a JSON list of objects) as a number under unary minus, ``+``, ``-``,
``/`` and ``*``, and compared with a number written on its left.

A table of its own, as the shared seed data has none of these values.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from pycel2sql import convert
from pycel2sql.dialect._base import Dialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

pytestmark = pytest.mark.integration

TABLE = "json_number_rows"
# name, meta (jsonb on PostgreSQL), attrs (the same document; json on
# PostgreSQL), items (meta's variants as a typed array of objects)
ROWS: list[tuple[str, dict[str, Any]]] = [
    ("ann", {"qty": 10, "variants": [{"qty": 10}, {"qty": 2}]}),
    ("bob", {"qty": 9, "variants": [{"qty": 9}]}),
    ("cid", {"qty": 2.5, "variants": [{"qty": 2.5}]}),
    ("dee", {"qty": 0, "variants": []}),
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
        cur.execute(f"CREATE TABLE {TABLE} (name VARCHAR(20), meta JSON, attrs JSON, items JSON)")
    for row in ROWS:
        cur.execute(f"INSERT INTO {TABLE} VALUES (%s, %s, %s, %s)", values(row))
    conn.commit()
    cur.close()


def _query(conn: Any, db: str, where: str) -> set[str]:
    query = f"SELECT name FROM {TABLE} WHERE {where}"
    if db in ("duckdb", "sqlite"):
        return {r[0] for r in conn.execute(query).fetchall()}
    cur = conn.cursor()
    try:
        cur.execute(query)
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


M = f"{TABLE}.meta"
A = f"{TABLE}.attrs"
V = f"{TABLE}.meta.variants"
IT = f"{TABLE}.items"


@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        # A field of a JSON column (jsonb, then json on PostgreSQL).
        (f"{M}.qty * 1.5 > 14.0", {"ann"}),
        (f"{A}.qty / 2.0 > 4.0", {"ann", "bob"}),
        (f"-{M}.qty < -5.0", {"ann", "bob"}),
        (f"{M}.qty + 1.0 > 9.5", {"ann", "bob"}),
        (f"3.0 > {A}.qty", {"cid", "dee"}),
        # A field of an element of a JSON list of objects.
        (f"{V}.exists(v, -v.qty < -9.5)", {"ann"}),
        (f"{V}.exists(v, 9.5 < v.qty)", {"ann"}),
        (f"{V}.exists(v, v.qty - 1.0 > 7.5)", {"ann", "bob"}),
        (f"{IT}.exists(i, i.qty / 2.0 < 1.5)", {"ann", "cid"}),
        (f"{IT}.all(i, i.qty * 2.0 > 4.5)", {"bob", "cid", "dee"}),
    ],
)
def test_json_numbers(any_db, cel, expected):
    conn, dialect, db = any_db
    assert _query(conn, db, convert(cel, dialect=dialect, schemas=SCHEMAS)) == expected
