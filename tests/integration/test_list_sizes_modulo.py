"""The size of a list of lists on PostgreSQL, an empty map()/filter() in a
concatenation on MySQL, and % in integer division on SQLite, executed on the
engines.

    id  age  scores   grid
    1   6    [1]      [[1, 2], [3, 4]]
    2   7    NULL     NULL
    3   8    [1, 5]   [[1, 2]]
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql.dialect._base import Dialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema
from tests.conformance.engines import _run_dbapi, _run_mysql, _run_postgresql

pytestmark = pytest.mark.integration

SCHEMAS = {
    "size_data": Schema(
        [
            FieldSchema("id", type="integer"),
            FieldSchema("age", type="bigint"),
            FieldSchema("scores", type="bigint", repeated=True),
            FieldSchema("grid", type="bigint", repeated=True, dimensions=2),
        ]
    )
}


class _Db:
    def __init__(self, conn: Any, run: Any, dialect: Dialect, ddl: list[str]) -> None:
        self.conn, self.run, self.dialect = conn, run, dialect
        for statement in ["DROP TABLE IF EXISTS size_data", *ddl]:
            run(conn, statement, None)

    def values(self, cel: str) -> list[Any]:
        """The value of ``cel`` on each row, by id; inline and parameterized
        must agree."""

        def run(sql: str, parameters: list[Any] | None) -> list[Any]:
            rows = self.run(self.conn, f"SELECT id, {sql} FROM size_data ORDER BY id", parameters)
            return [None if v is None else int(v) if float(v).is_integer() else v for _, v in rows]

        inline = run(convert(cel, dialect=self.dialect, schemas=SCHEMAS), None)
        result = convert_parameterized(cel, dialect=self.dialect, schemas=SCHEMAS)
        assert run(result.sql, result.parameters) == inline, result.sql
        return inline


@pytest.fixture(scope="module")
def size_postgresql(pg_container) -> Iterator[_Db]:
    import psycopg

    conn = psycopg.connect(
        host=pg_container.get_container_host_ip(),
        port=pg_container.get_exposed_port(5432),
        user=pg_container.username,
        password=pg_container.password,
        dbname=pg_container.dbname,
        autocommit=True,
    )
    yield _Db(
        conn,
        _run_postgresql,
        PostgresDialect(),
        [
            "CREATE TABLE size_data (id INTEGER, age BIGINT, scores BIGINT[], grid BIGINT[][])",
            "INSERT INTO size_data VALUES (1, 6, '{1}', '{{1,2},{3,4}}'), (2, 7, NULL, NULL),"
            " (3, 8, '{1,5}', '{{1,2}}')",
        ],
    )
    conn.close()


@pytest.fixture(scope="module")
def size_mysql(mysql_container) -> Iterator[_Db]:
    import mysql.connector

    conn = mysql.connector.connect(
        host=mysql_container.get_container_host_ip(),
        port=int(mysql_container.get_exposed_port(3306)),
        user=mysql_container.username,
        password=mysql_container.password,
        database=mysql_container.dbname,
        autocommit=True,
        use_pure=True,
    )
    yield _Db(
        conn,
        _run_mysql,
        MySQLDialect(),
        [
            "CREATE TABLE size_data (id INTEGER, age BIGINT, scores JSON)",
            "INSERT INTO size_data VALUES (1, 6, '[1]'), (2, 7, NULL), (3, 8, '[1, 5]')",
        ],
    )
    conn.close()


@pytest.fixture(scope="module")
def size_sqlite() -> Iterator[_Db]:
    import sqlite3

    conn = sqlite3.connect(":memory:", isolation_level=None)
    yield _Db(
        conn,
        _run_dbapi,
        SQLiteDialect(),
        [
            "CREATE TABLE size_data (id INTEGER, age INTEGER, scores TEXT)",
            "INSERT INTO size_data VALUES (1, 6, '[1]'), (2, 7, NULL), (3, 8, '[1, 5]')",
        ],
    )
    conn.close()


@pytest.fixture(scope="module")
def size_duckdb() -> Iterator[_Db]:
    import duckdb

    conn = duckdb.connect(":memory:")
    yield _Db(
        conn,
        _run_dbapi,
        DuckDBDialect(),
        [
            "CREATE TABLE size_data (id INTEGER, age BIGINT, scores BIGINT[], grid BIGINT[][])",
            "INSERT INTO size_data VALUES (1, 6, [1], [[1,2],[3,4]]), (2, 7, NULL, NULL),"
            " (3, 8, [1,5], [[1,2]])",
        ],
    )
    conn.close()


def _db(request, name: str) -> _Db:
    return request.getfixturevalue(f"size_{name}")


_PG = pytest.param("postgresql", marks=[pytest.mark.docker, pytest.mark.postgres])
_MY = pytest.param("mysql", marks=[pytest.mark.docker, pytest.mark.mysql])
_LITE = pytest.param("sqlite", marks=pytest.mark.sqlite)
_DUCK = pytest.param("duckdb", marks=pytest.mark.duckdb)


@pytest.mark.parametrize("engine", [_PG, _DUCK])
@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        # CARDINALITY would count every scalar: 6, 8 and 2.
        ("size([[1, 2], [3, 4]] + [[5, 6]])", [3, 3, 3]),
        ("size(grid + grid)", [4, None, 2]),
        ("size(grid)", [2, None, 1]),
        ("grid.size()", [2, None, 1]),
        ("(grid + grid).size()", [4, None, 2]),
        ("([[1, 2], [3, 4]] + [[5, 6]]).size()", [3, 3, 3]),
        # Lists of lists inside conditional branches; CARDINALITY gives 4.
        ("size((id > 1 ? [[1, 2]] : [[3, 4]]) + (id > 1 ? [[5, 6]] : [[7, 8]]))", [2, 2, 2]),
        ("((id > 1 ? [[1, 2]] : [[3, 4]]) + (id > 1 ? [[5, 6]] : [[7, 8]])).size()", [2, 2, 2]),
    ],
)
def test_list_of_lists_size(request, engine: str, cel: str, expected: list[Any]) -> None:
    assert _db(request, engine).values(cel) == expected


# MySQL only: its JSON_ARRAYAGG over no rows is NULL. (SQLite has no list
# concatenation; PostgreSQL's || drops a NULL operand.)
@pytest.mark.parametrize("engine", [_MY])
@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        # An empty filter() is the empty list; over a NULL list it is NULL.
        ("size([1].filter(x, x > 1) + [])", [0, 0, 0]),
        ("size(scores.filter(x, x > 1) + [])", [0, None, 1]),
        ("size(scores.filter(x, x > 1) + [7])", [1, None, 2]),
    ],
)
def test_empty_comprehension_in_concatenation(
    request, engine: str, cel: str, expected: list[Any]
) -> None:
    assert _db(request, engine).values(cel) == expected


@pytest.mark.parametrize("engine", [_LITE, _PG, _MY, _DUCK])
@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        ("(7 % 4) / 2", [1, 1, 1]),  # SQLite's MOD() is REAL: 1.5 uncast
        ("7 / (age % 4)", [3, 2, None]),
        ("(age % 4 + 1) / 2", [1, 2, 0]),
    ],
)
def test_modulo_in_integer_division(
    request, engine: str, cel: str, expected: list[Any]
) -> None:
    assert _db(request, engine).values(cel) == expected
