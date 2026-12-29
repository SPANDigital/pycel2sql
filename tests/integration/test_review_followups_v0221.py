"""Review follow-ups to conformance suite v0.22.1, executed on the engines:
duration totals in integer division, elements of typed JSON lists, and NULL
lists in concatenations that
are written more than once, joined with an empty list, or hidden behind an
empty concatenation.

    id  string_list         matrix                  updated_at - created_at
    1   ['unique']          [['a', 'b']]            75 s
    2   NULL                NULL                    90 s
    3   ['a', 'unique']     [['a', 'b'], ['c', 'd']] 30 s

    id  nums_doc (map<string,list<int>>)  doc (map<string,list<string>>)
    1   {"nums": [1, 10]}                 {"labels": ["a", "b"]}
    2   NULL                              NULL
    3   {"nums": [3]}                     {"labels": ["c"]}

    id  notes (a repeated JSON column)
    1   ["n"]
    2   NULL
    3   []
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
    "fu_data": Schema(
        [
            FieldSchema("id", type="integer"),
            FieldSchema("string_list", type="text", repeated=True),
            FieldSchema("matrix", type="text", repeated=True, dimensions=2),
            FieldSchema("created_at", type="timestamp"),
            FieldSchema("updated_at", type="timestamp"),
            FieldSchema("nums_doc", type="jsonb", is_json=True),
            FieldSchema("doc", type="jsonb", is_json=True),
            FieldSchema(
                "notes", type="jsonb", is_json=True, is_jsonb=True, repeated=True,
                element_type="text",
            ),
        ]
    )
}
JSON_VARIABLES = {"nums_doc": "list<int>", "doc": "list<string>"}
_NUMS = ("'{\"nums\": [1, 10]}'", "NULL", "'{\"nums\": [3]}'")
_NOTES = ("'[\"n\"]'", "NULL", "'[]'")
_DOCS = ("'{\"labels\": [\"a\", \"b\"]}'", "NULL", "'{\"labels\": [\"c\"]}'")

_TIMES = (
    "TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-01-01 00:01:15'",
    "TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-01-01 00:01:30'",
    "TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-01-01 00:00:30'",
)


class _Db:
    def __init__(self, conn: Any, run: Any, dialect: Dialect, ddl: list[str]) -> None:
        self.conn, self.run, self.dialect = conn, run, dialect
        for statement in ["DROP TABLE IF EXISTS fu_data", *ddl]:
            run(conn, statement, None)

    def values(self, cel: str) -> list[Any]:
        """The value of ``cel`` on each row, by id; inline and parameterized
        must agree. A whole number is an int whatever its SQL type, so that a
        7.5 shows."""

        def run(sql: str, parameters: list[Any] | None) -> list[Any]:
            rows = self.run(self.conn, f"SELECT id, {sql} FROM fu_data ORDER BY id", parameters)
            return [
                None
                if v is None
                else v
                if isinstance(v, (bool, str))
                else int(v)
                if float(v).is_integer()
                else float(v)
                for _, v in rows
            ]

        options = {"dialect": self.dialect, "schemas": SCHEMAS, "json_variables": JSON_VARIABLES}
        inline = run(convert(cel, **options), None)
        result = convert_parameterized(cel, **options)
        assert run(result.sql, result.parameters) == inline, result.sql
        return inline


@pytest.fixture(scope="module")
def fu_postgresql(pg_container) -> Iterator[_Db]:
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
            "CREATE TABLE fu_data (id INTEGER, string_list TEXT[], matrix TEXT[][],"
            " created_at TIMESTAMP, updated_at TIMESTAMP, nums_doc JSONB, doc JSONB, notes JSONB)",
            "INSERT INTO fu_data VALUES"
            f" (1, ARRAY['unique'], ARRAY[ARRAY['a', 'b']], {_TIMES[0]}, {_NUMS[0]}, {_DOCS[0]},"
            f" {_NOTES[0]}),"
            f" (2, NULL, NULL, {_TIMES[1]}, NULL, NULL, NULL),"
            f" (3, ARRAY['a', 'unique'], ARRAY[ARRAY['a', 'b'], ARRAY['c', 'd']], {_TIMES[2]},"
            f" {_NUMS[2]}, {_DOCS[2]}, {_NOTES[2]})",
        ],
    )
    conn.close()


@pytest.fixture(scope="module")
def fu_mysql(mysql_container) -> Iterator[_Db]:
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
            "CREATE TABLE fu_data (id INTEGER, string_list JSON, matrix JSON,"
            " created_at DATETIME, updated_at DATETIME, nums_doc JSON, doc JSON, notes JSON)",
            "INSERT INTO fu_data VALUES"
            " (1, '[\"unique\"]', '[[\"a\", \"b\"]]', '2024-01-01 00:00:00', '2024-01-01 00:01:15',"
            f" {_NUMS[0]}, {_DOCS[0]}, {_NOTES[0]}),"
            " (2, NULL, NULL, '2024-01-01 00:00:00', '2024-01-01 00:01:30', NULL, NULL, NULL),"
            " (3, '[\"a\", \"unique\"]', '[[\"a\", \"b\"], [\"c\", \"d\"]]',"
            f" '2024-01-01 00:00:00', '2024-01-01 00:00:30', {_NUMS[2]}, {_DOCS[2]},"
            f" {_NOTES[2]})",
        ],
    )
    conn.close()


@pytest.fixture(scope="module")
def fu_sqlite() -> Iterator[_Db]:
    import sqlite3

    conn = sqlite3.connect(":memory:", isolation_level=None)
    yield _Db(
        conn,
        _run_dbapi,
        SQLiteDialect(),
        [
            "CREATE TABLE fu_data (id INTEGER, string_list TEXT, matrix TEXT,"
            " created_at TEXT, updated_at TEXT, nums_doc TEXT, doc TEXT, notes TEXT)",
            "INSERT INTO fu_data VALUES"
            " (1, '[\"unique\"]', '[[\"a\", \"b\"]]', '2024-01-01 00:00:00', '2024-01-01 00:01:15',"
            f" {_NUMS[0]}, {_DOCS[0]}, {_NOTES[0]}),"
            " (2, NULL, NULL, '2024-01-01 00:00:00', '2024-01-01 00:01:30', NULL, NULL, NULL),"
            " (3, '[\"a\", \"unique\"]', '[[\"a\", \"b\"], [\"c\", \"d\"]]',"
            f" '2024-01-01 00:00:00', '2024-01-01 00:00:30', {_NUMS[2]}, {_DOCS[2]},"
            f" {_NOTES[2]})",
        ],
    )
    conn.close()


@pytest.fixture(scope="module")
def fu_duckdb() -> Iterator[_Db]:
    import duckdb

    conn = duckdb.connect(":memory:")
    yield _Db(
        conn,
        _run_dbapi,
        DuckDBDialect(),
        [
            "CREATE TABLE fu_data (id INTEGER, string_list TEXT[], matrix TEXT[][],"
            " created_at TIMESTAMP, updated_at TIMESTAMP, nums_doc JSON, doc JSON, notes JSON)",
            "INSERT INTO fu_data VALUES"
            f" (1, ['unique'], [['a', 'b']], {_TIMES[0]}, {_NUMS[0]}, {_DOCS[0]}, {_NOTES[0]}),"
            f" (2, NULL, NULL, {_TIMES[1]}, NULL, NULL, NULL),"
            f" (3, ['a', 'unique'], [['a', 'b'], ['c', 'd']], {_TIMES[2]}, {_NUMS[2]}, {_DOCS[2]},"
            f" {_NOTES[2]})",
        ],
    )
    conn.close()


def _db(request, name: str) -> _Db:
    return request.getfixturevalue(f"fu_{name}")


_PG = pytest.param("postgresql", marks=[pytest.mark.docker, pytest.mark.postgres])
_MY = pytest.param("mysql", marks=[pytest.mark.docker, pytest.mark.mysql])
_LITE = pytest.param("sqlite", marks=pytest.mark.sqlite)
_DUCK = pytest.param("duckdb", marks=pytest.mark.duckdb)


@pytest.mark.parametrize("engine", [_PG, _DUCK])
@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        # DuckDB's // of the DOUBLE total gave 7.5, 22.5 and 4285.71...
        ('duration("30s").getSeconds() / 4', [7, 7, 7]),
        ('duration("90m").getMinutes() / 4', [22, 22, 22]),
        ('duration("30s").getMilliseconds() / 7', [4285, 4285, 4285]),
        ('duration("30s").getSeconds() % 4', [2, 2, 2]),
        ('(duration("30s").getSeconds() % 4) / 3', [0, 0, 0]),
        ("(updated_at - created_at).getSeconds() / 4", [18, 22, 7]),
        ("(updated_at - created_at).getSeconds() % 7", [5, 6, 2]),
        ("(updated_at - created_at).getMinutes() / 1", [1, 1, 0]),
    ],
)
def test_duration_total_in_integer_division(
    request, engine: str, cel: str, expected: list[Any]
) -> None:
    assert _db(request, engine).values(cel) == expected


@pytest.mark.parametrize("engine", [_PG, _DUCK])
@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        # PostgreSQL writes the concatenation twice; both copies keep the guard.
        ('size(matrix + [["x","y"]])', [2, None, 3]),
        ('size(matrix + [["x","y"]]) == 2', [True, None, False]),
        # The split's receiver is written four times.
        ('(["x"] + string_list).join(",").split(" ", 2)[0] == "x,unique"', [True, None, False]),
    ],
)
def test_concatenation_written_twice_keeps_its_guard(
    request, engine: str, cel: str, expected: list[Any]
) -> None:
    assert _db(request, engine).values(cel) == expected


@pytest.mark.parametrize("engine", [_PG, _MY, _LITE, _DUCK])
@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        ("size(string_list + [])", [1, None, 2]),
        ("size([] + string_list) == 0", [False, None, False]),
    ],
)
def test_schema_field_with_empty_list_stays_null(
    request, engine: str, cel: str, expected: list[Any]
) -> None:
    assert _db(request, engine).values(cel) == expected


@pytest.mark.parametrize("engine", [_PG, _MY, _DUCK])
@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        # Row 1's filter() is empty: MySQL's JSON_ARRAYAGG is NULL there.
        ('size((string_list.filter(x, x != "unique") + []) + ["z"])', [1, None, 2]),
        ('size(([] + string_list.filter(x, x != "unique")) + ["z"])', [1, None, 2]),
    ],
)
def test_empty_concatenation_keeps_the_comprehension_guard(
    request, engine: str, cel: str, expected: list[Any]
) -> None:
    assert _db(request, engine).values(cel) == expected


# Not PostgreSQL: the [] branch is ARRAY[], which it cannot type.
@pytest.mark.parametrize("engine", [_MY, _DUCK])
@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        ('size((id > 0 ? string_list.filter(x, x != "unique") + [] : []) + ["z"])', [1, None, 2]),
    ],
)
def test_empty_concatenation_in_a_branch_keeps_the_comprehension_guard(
    request, engine: str, cel: str, expected: list[Any]
) -> None:
    assert _db(request, engine).values(cel) == expected


@pytest.mark.parametrize("engine", [_PG, _MY, _LITE, _DUCK])
@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        # PostgreSQL compared the text nums_doc->'nums'->>0 with an integer.
        ("nums_doc.nums[0] == 1", [True, None, False]),
        ("nums_doc.nums[0] + 1", [2, None, 4]),
        ("nums_doc.nums[1] / 4", [2, None, None]),
        # PostgreSQL read 'prefix' || doc->'labels'->>0 as ('prefix' || doc)->...
        ('"prefix" + doc.labels[0]', ["prefixa", None, "prefixc"]),
        ('doc.labels[1] + "!"', ["b!", None, None]),
    ],
)
def test_typed_json_list_element(request, engine: str, cel: str, expected: list[Any]) -> None:
    assert _db(request, engine).values(cel) == expected


@pytest.mark.parametrize("engine", [_PG, _MY, _LITE, _DUCK])
@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        # NULL for the NULL list, as without "+ []".
        ('!("a" in string_list + [])', [True, None, False]),
        ('!("a" in [] + string_list)', [True, None, False]),
        ('!(string_list + []).exists(x, x == "a")', [True, None, False]),
        ('(string_list + []).all(x, x != "a")', [True, None, False]),
    ],
)
def test_membership_in_empty_concatenation_keeps_the_guard(
    request, engine: str, cel: str, expected: list[Any]
) -> None:
    db = _db(request, engine)
    assert db.values(cel) == expected
    assert db.values(cel.replace(" + []", "").replace("[] + ", "")) == expected


# SQLite has no list concatenation.
@pytest.mark.parametrize("engine", [_PG, _MY, _DUCK])
@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        # PostgreSQL has no jsonb || text[]: the JSON list is made a text[].
        ('size(fu_data.notes + ["x"])', [2, None, 1]),
        ('size(["x"] + fu_data.notes) == 1', [False, None, True]),
        ('!("n" in fu_data.notes + ["z"])', [False, None, True]),
        ('size(doc.labels + ["x"])', [3, None, 2]),
        ('!("y" in doc.labels + ["z"])', [True, None, True]),
        ('!("c" in doc.labels + ["z"])', [True, None, False]),
        # Away from the top, DuckDB's = ANY(NULL || ['z']) was false.
        ('!("y" in string_list + ["z"])', [True, None, True]),
        ('size(doc.labels + string_list)', [3, None, 3]),
        ('size(fu_data.notes + doc.labels)', [3, None, 1]),
        # The column named by itself, as fu_data.notes.
        ('size(notes + ["x"])', [2, None, 1]),
        ('!("n" in notes + ["z"])', [False, None, True]),
    ],
)
def test_json_list_in_concatenation(request, engine: str, cel: str, expected: list[Any]) -> None:
    assert _db(request, engine).values(cel) == expected
