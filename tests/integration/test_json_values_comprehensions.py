"""Execute the fixes for the defects the conformance suite v0.5.0 exposed, where
the suite does not execute them (see tests/test_json_values_comprehensions.py
for the text):

- JSON numbers under ``* /``, unary minus and with a double value, and bound
  as a parameter.
- has() on a two-key path of a JSON variable whose value is JSON null.
- size() and comprehensions over a JSON array column.
- map() with a filter, and map() over map(), as a comprehension source (MySQL
  reads these as derived tables).
- A two-step JSON access on the right of string concatenation (PostgreSQL).
- startsWith() / endsWith() whose argument is a column holding ``_`` or ``%``.
- indexOf() with an offset (SQLite INSTR).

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

# name, prefix, m, obj, jtags, string_list
ROWS: list[tuple[str, str, dict[str, Any], dict[str, Any], list[str], list[str]]] = [
    ("Alice", "A_", {"k": 2}, {"a": {"b": None}}, ["dev", "ops"], ["a", "b"]),
    ("A_x", "A_", {"k": 3}, {"a": {}}, [], ["z"]),
    ("5%off", "5%", {"k": 1.5}, {"a": {"b": 1}}, ["dev"], []),
    ("bob", "x", {}, {"a": {"c": "q"}}, ["ops"], ["a"]),
]
TABLE = "jv_rows"
JSON_VARS = {"m": "double", "obj": "map<string,string>"}
SCHEMAS = {
    TABLE: Schema(
        [
            FieldSchema("name"),
            FieldSchema("prefix"),
            FieldSchema("jtags", repeated=True, is_json=True, is_jsonb=True, element_type="text"),
            FieldSchema("string_list", repeated=True, element_type="text"),
        ]
    )
}


def _setup(conn: Any, db: str) -> None:
    def values(row: tuple[Any, ...], native_list: bool) -> list[Any]:
        name, prefix, m, obj, jtags, string_list = row
        return [
            name,
            prefix,
            json.dumps(m),
            json.dumps(obj),
            json.dumps(jtags),
            string_list if native_list else json.dumps(string_list),
        ]

    if db in ("duckdb", "sqlite"):
        if db == "duckdb":
            ddl = (
                f"CREATE OR REPLACE TABLE {TABLE} (name VARCHAR, prefix VARCHAR, m JSON,"
                " obj JSON, jtags JSON, string_list VARCHAR[])"
            )
            insert = f"INSERT INTO {TABLE} VALUES ($1, $2, $3, $4, $5, $6)"
        else:
            conn.execute(f"DROP TABLE IF EXISTS {TABLE}")
            ddl = (
                f"CREATE TABLE {TABLE} (name TEXT, prefix TEXT, m TEXT, obj TEXT,"
                " jtags TEXT, string_list TEXT)"
            )
            insert = f"INSERT INTO {TABLE} VALUES (?, ?, ?, ?, ?, ?)"
        conn.execute(ddl)
        for row in ROWS:
            conn.execute(insert, values(row, db == "duckdb"))
        return
    cur = conn.cursor()
    cur.execute(f"DROP TABLE IF EXISTS {TABLE}")
    if db == "pg":
        cur.execute(
            f"CREATE TABLE {TABLE} (name TEXT, prefix TEXT, m JSONB, obj JSONB,"
            " jtags JSONB, string_list TEXT[])"
        )
    else:
        # Case-sensitive, as CEL compares strings exactly.
        cs = "CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs"
        cur.execute(
            f"CREATE TABLE {TABLE} (name VARCHAR(20) {cs}, prefix VARCHAR(20) {cs}, m JSON,"
            " obj JSON, jtags JSON, string_list JSON)"
        )
    for row in ROWS:
        cur.execute(
            f"INSERT INTO {TABLE} VALUES (%s, %s, %s, %s, %s, %s)", values(row, db == "pg")
        )
    conn.commit()
    cur.close()


def _query(conn: Any, db: str, where: str, params: list[Any] | None = None) -> set[str]:
    query = f"SELECT name FROM {TABLE} WHERE {where}"
    if db in ("duckdb", "sqlite"):
        return {r[0] for r in conn.execute(query, params or []).fetchall()}
    # psycopg and mysql-connector take %s. A plain (not prepared) cursor: the
    # pure-Python prepared cursor of mysql-connector can hang on some
    # parameterized queries.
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


def _run(any_db: tuple[Any, Dialect, str], cel: str) -> set[str]:
    conn, dialect, db = any_db
    where = convert(cel, dialect=dialect, schemas=SCHEMAS, json_variables=JSON_VARS)
    return _query(conn, db, where)


@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        # JSON numbers. Unparenthesized, (x) + 0 * 2.0 would be x.
        ("m.k * 2.0 > 3.5", {"Alice", "A_x"}),
        ("-m.k < -2.5", {"A_x"}),
        ("m.k + 1.0 == 2.5", {"5%off"}),
        # has() of a key whose value is JSON null: present.
        ("has(obj.a.b)", {"Alice", "5%off"}),
        # A JSON array column.
        (f"size({TABLE}.jtags) == 1", {"5%off", "bob"}),
        (f'{TABLE}.jtags.exists(t, t == "ops")', {"Alice", "bob"}),
        (f'{TABLE}.jtags.all(t, t != "dev")', {"A_x", "bob"}),
        # The result of map() as a comprehension source.
        ('string_list.map(x, x != "z", x + "!").exists(y, y == "a!")', {"Alice", "bob"}),
        ('string_list.map(x, x + "!").map(y, y + "?").exists(z, z == "z!?")', {"A_x"}),
        # A two-step JSON access on the right of ||.
        ('"x" + obj.a.c == "xq"', {"bob"}),
        # A prefix from a column: A_ must not match Alice, 5% must match 5%off only.
        ("name.startsWith(prefix)", {"A_x", "5%off"}),
        ('"zA_".endsWith(prefix)', {"Alice", "A_x"}),
        ('name.indexOf("o", 1) == 1', {"bob"}),
    ],
)
def test_fixes(any_db, cel, expected):
    assert _run(any_db, cel) == expected


def test_json_number_parameterized(any_db):
    conn, dialect, db = any_db
    result = convert_parameterized("m.k > 2.5", dialect=dialect, json_variables=JSON_VARS)
    assert _query(conn, db, result.sql, list(result.parameters)) == {"A_x"}
