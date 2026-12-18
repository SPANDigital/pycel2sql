"""Execute the fixes for the defects the conformance suite v0.6.0 exposed, where
the suite does not execute them (see tests/test_substring_bounds_json_objects.py
and tests/test_string_functions.py for the text):

- substring(), charAt(), indexOf() and lastIndexOf() whose bounds come from a
  BIGINT column, or from an int bound as int8: PostgreSQL's SUBSTRING takes
  only integer ("function substring(text, bigint, bigint) does not exist").
- lastIndexOf() with an offset that is not a literal.
- Comprehensions over a JSON array of objects: has() on one key and on a path,
  and a field compared with a value, on jsonb and json columns.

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

TABLE = "sb_rows"
# name, n, items (an array of objects; jsonb on PostgreSQL), parts (the same
# array; json on PostgreSQL)
ROWS: list[tuple[str, int, list[dict[str, Any]]]] = [
    ("Carol", 3, [{"sku": {"code": "A1"}, "qty": 2}]),
    ("Hugo", 1, [{"sku": {"code": None}}]),
    ("bob", 0, [{"sku": {}}, {"qty": 5}]),
    ("ann", 2, []),
]
SCHEMAS = {
    TABLE: Schema(
        [
            FieldSchema("name"),
            FieldSchema("n", type="int"),
            FieldSchema(
                "items", repeated=True, is_json=True, is_jsonb=True, element_type="jsonb"
            ),
            FieldSchema("parts", repeated=True, is_json=True, element_type="json"),
        ]
    )
}


def _setup(conn: Any, db: str) -> None:
    def values(row: tuple[str, int, list[dict[str, Any]]]) -> list[Any]:
        name, n, items = row
        return [name, n, json.dumps(items), json.dumps(items)]

    if db in ("duckdb", "sqlite"):
        if db == "duckdb":
            ddl = (
                f"CREATE OR REPLACE TABLE {TABLE} (name VARCHAR, n BIGINT, items JSON,"
                " parts JSON)"
            )
            insert = f"INSERT INTO {TABLE} VALUES ($1, $2, $3, $4)"
        else:
            conn.execute(f"DROP TABLE IF EXISTS {TABLE}")
            ddl = f"CREATE TABLE {TABLE} (name TEXT, n INTEGER, items TEXT, parts TEXT)"
            insert = f"INSERT INTO {TABLE} VALUES (?, ?, ?, ?)"
        conn.execute(ddl)
        for row in ROWS:
            conn.execute(insert, values(row))
        return
    cur = conn.cursor()
    cur.execute(f"DROP TABLE IF EXISTS {TABLE}")
    if db == "pg":
        cur.execute(f"CREATE TABLE {TABLE} (name TEXT, n BIGINT, items JSONB, parts JSON)")
    else:
        # Case-sensitive, as CEL compares strings exactly.
        cs = "CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs"
        cur.execute(
            f"CREATE TABLE {TABLE} (name VARCHAR(20) {cs}, n BIGINT, items JSON, parts JSON)"
        )
    for row in ROWS:
        cur.execute(f"INSERT INTO {TABLE} VALUES (%s, %s, %s, %s)", values(row))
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


def _connect(request: pytest.FixtureRequest) -> tuple[Any, Dialect, str]:
    db, dialect = request.param
    conn = request.getfixturevalue(f"{db}_db")
    _setup(conn, db)
    return conn, dialect, db


@pytest.fixture(params=_db_params("pg", "mysql", "duckdb", "sqlite"))
def any_db(request) -> tuple[Any, Dialect, str]:
    return _connect(request)


@pytest.fixture(params=_db_params("pg", "mysql", "duckdb"))
def reverse_db(request) -> tuple[Any, Dialect, str]:
    """The engines with REVERSE, which lastIndexOf() needs (not SQLite)."""
    return _connect(request)


def _run(db_: tuple[Any, Dialect, str], cel: str) -> set[str]:
    conn, dialect, db = db_
    return _query(conn, db, convert(cel, dialect=dialect, schemas=SCHEMAS))


@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        # Bounds from a BIGINT column.
        (f'{TABLE}.name.substring({TABLE}.n) == "ol"', {"Carol"}),
        (f'{TABLE}.name.substring({TABLE}.n - 1, {TABLE}.n) == "r"', {"Carol"}),
        (f'{TABLE}.name.substring(0, {TABLE}.n) == "Car"', {"Carol"}),
        (f'{TABLE}.name.substring({TABLE}.n, 4) == "o"', {"Carol"}),
        (f'{TABLE}.name.charAt({TABLE}.n) == "o"', {"Carol"}),
        (f'{TABLE}.name.indexOf("o", {TABLE}.n) == 3', {"Carol", "Hugo"}),
        # Elements of a JSON array of objects (jsonb and json on PostgreSQL).
        (f"{TABLE}.items.exists(i, has(i.sku))", {"Carol", "Hugo", "bob"}),
        (f"{TABLE}.parts.exists(p, has(p.sku))", {"Carol", "Hugo", "bob"}),
        # A key whose value is JSON null is present.
        (f"{TABLE}.items.exists(i, has(i.sku.code))", {"Carol", "Hugo"}),
        (f'{TABLE}.items.exists(i, i.sku.code == "A1")', {"Carol"}),
        (f'{TABLE}.parts.exists(p, p.sku.code == "A1")', {"Carol"}),
        (f"{TABLE}.parts.all(p, has(p.sku))", {"Carol", "Hugo", "ann"}),
    ],
)
def test_fixes(any_db, cel, expected):
    assert _run(any_db, cel) == expected


@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        # The last o that starts at or before n: Carol's at 3, which is n;
        # Hugo's o at 3 is after his n, 1; bob and ann have none by then.
        (f'{TABLE}.name.lastIndexOf("o", {TABLE}.n) == 3', {"Carol"}),
        (f'{TABLE}.name.lastIndexOf("o", {TABLE}.n) == -1', {"Hugo", "bob", "ann"}),
        # A match that starts at the offset and ends after it.
        (f'{TABLE}.name.lastIndexOf("ol", {TABLE}.n) == 3', {"Carol"}),
    ],
)
def test_last_index_of_offset_from_column(reverse_db, cel, expected):
    assert _run(reverse_db, cel) == expected


def test_substring_parameterized_int8(any_db):
    """An int bound as a parameter: most drivers send int8. psycopg sends a
    small Python int as int2, so it is bound as int8 here explicitly."""
    conn, dialect, db = any_db
    result = convert_parameterized(
        f'{TABLE}.name.substring({TABLE}.n - 1, {TABLE}.n + 1) == "ro"',
        dialect=dialect,
        schemas=SCHEMAS,
    )
    params: list[Any] = list(result.parameters)
    if db == "pg":
        from psycopg.types.numeric import Int8

        params = [Int8(p) if isinstance(p, int) and not isinstance(p, bool) else p for p in params]
    assert _query(conn, db, result.sql, params) == {"Carol"}
