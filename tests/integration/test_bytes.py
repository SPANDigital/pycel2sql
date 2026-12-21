"""Bytes literals and size() of bytes, executed on PostgreSQL, MySQL, SQLite and DuckDB.

A CEL bytes literal denotes bytes: ``b"\\xc3\\xab"`` is the two bytes C3 AB, and
``size()`` of it is 2. The literal must be written as a binary value where
nothing else gives it a type (PostgreSQL and DuckDB read an untyped string
literal as text), and untyped beside a bytes column it is compared with.

    id  data
    1   zoë in UTF-8 (7A 6F C3 AB): three characters in four bytes
    2   empty
    3   test
    4   NULL
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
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

SCHEMAS = {"bytes_data": Schema([FieldSchema("data", type="bytes")])}
ALL = {1, 2, 3, 4}

Run = Callable[[Any, str, Any], Any]


class _Db:
    def __init__(
        self, conn: Any, run: Run, dialect: Dialect, column_type: str, values: list[str]
    ) -> None:
        self.conn, self.run, self.dialect = conn, run, dialect
        run(conn, "DROP TABLE IF EXISTS bytes_data", None)
        run(conn, f"CREATE TABLE bytes_data (id INTEGER PRIMARY KEY, data {column_type})", None)
        for i, value in enumerate(values, start=1):
            run(conn, f"INSERT INTO bytes_data (id, data) VALUES ({i}, {value})", None)

    def ids(self, where: str, parameters: list[Any] | None = None) -> set[int]:
        rows = self.run(self.conn, f"SELECT id FROM bytes_data WHERE {where}", parameters)
        return {int(row[0]) for row in rows}

    def select(self, cel: str) -> set[int]:
        """The ids the expression selects; inline and parameterized must agree."""
        inline = self.ids(convert(cel, dialect=self.dialect, schemas=SCHEMAS))
        result = convert_parameterized(cel, dialect=self.dialect, schemas=SCHEMAS)
        assert self.ids(result.sql, result.parameters) == inline, result.sql
        return inline


@pytest.fixture(scope="module")
def bytes_postgresql(pg_container) -> Iterator[_Db]:
    import psycopg

    conn = psycopg.connect(
        host=pg_container.get_container_host_ip(),
        port=pg_container.get_exposed_port(5432),
        user=pg_container.username,
        password=pg_container.password,
        dbname=pg_container.dbname,
        autocommit=True,
    )
    values = ["'\\x7a6fc3ab'::bytea", "'\\x'::bytea", "'\\x74657374'::bytea", "NULL"]
    yield _Db(conn, _run_postgresql, PostgresDialect(), "BYTEA", values)
    conn.close()


@pytest.fixture(scope="module")
def bytes_mysql(mysql_container) -> Iterator[_Db]:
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
    values = ["X'7a6fc3ab'", "X''", "X'74657374'", "NULL"]
    yield _Db(conn, _run_mysql, MySQLDialect(), "VARBINARY(64)", values)
    conn.close()


@pytest.fixture(scope="module")
def bytes_sqlite() -> Iterator[_Db]:
    import sqlite3

    conn = sqlite3.connect(":memory:", isolation_level=None)
    values = ["X'7a6fc3ab'", "X''", "X'74657374'", "NULL"]
    yield _Db(conn, _run_dbapi, SQLiteDialect(), "BLOB", values)
    conn.close()


@pytest.fixture(scope="module")
def bytes_duckdb() -> Iterator[_Db]:
    import duckdb

    conn = duckdb.connect(":memory:")
    values = ["'\\x7A\\x6F\\xC3\\xAB'::BLOB", "''::BLOB", "'test'::BLOB", "NULL"]
    yield _Db(conn, _run_dbapi, DuckDBDialect(), "BLOB", values)
    conn.close()


ENGINES = [
    pytest.param("postgresql", marks=[pytest.mark.docker, pytest.mark.postgres]),
    pytest.param("mysql", marks=[pytest.mark.docker, pytest.mark.mysql]),
    pytest.param("sqlite", marks=pytest.mark.sqlite),
    pytest.param("duckdb", marks=pytest.mark.duckdb),
]


@pytest.fixture(params=ENGINES)
def db(request) -> _Db:
    return request.getfixturevalue(f"bytes_{request.param}")


# size() of a literal is a constant: the condition selects every row or none.
LITERAL_SIZES = [
    (r'size(b"\xc3\xab") == 2', ALL),  # \xHH is one byte
    (r'size(b"\xC3\xAB") == 2', ALL),  # hexadecimal digits in either case
    (r'size(b"\303\253") == 2', ALL),  # three octal digits are one byte
    (r'size(b"\377\000\x00") == 3', ALL),  # byte 255, and NUL bytes
    ('size(b"zoë") == 4', ALL),  # unescaped text is its UTF-8
    (r'size(b"ë") == 2', ALL),  # \u is the UTF-8 of the code point
    (r'size(b"a\n\t\\\"\'\?") == 7', ALL),  # one-character escapes
    (r'size(br"\x") == 2', ALL),  # a raw literal is its text
    ('size(b"") == 0', ALL),
    (r'size(b"\xc3\xab") == 8', set()),  # not the 8 characters of the escapes
    (r'b"\xc3\xab".size() == 2', ALL),
]

COLUMN_CASES = [
    ("size(data) == 4", {1, 3}),  # bytes: zoë is 4, not 3
    ("size(data) == 3", set()),
    ("size(data) == 0", {2}),
    (r'data == b"zo\xc3\xab"', {1}),  # untyped beside the column
    ('data == b"zoë"', {1}),
    (r'data == b"\164\145\163\164"', {3}),
    ('data == b"test"', {3}),
    # Row 4's NULL is CEL's null, and null != b"test" is true (conformance
    # SPEC.md, "NULL columns").
    ('data != b"test"', {1, 2, 4}),
    ('data == b""', {2}),
    (r'size(data) == size(b"\xc3\xab") + 2', {1, 3}),
]


@pytest.mark.parametrize(("cel", "expected"), LITERAL_SIZES)
def test_size_of_a_bytes_literal(db: _Db, cel: str, expected: set[int]) -> None:
    assert db.select(cel) == expected


@pytest.mark.parametrize(("cel", "expected"), COLUMN_CASES)
def test_bytes_column(db: _Db, cel: str, expected: set[int]) -> None:
    assert db.select(cel) == expected


def test_two_literals_compared(db: _Db) -> None:
    """Nothing gives either literal a type, so both are written as binary."""
    assert db.select(r'b"\xc3\xab" == b"\303\253"') == ALL
    assert db.select(r'b"\xc3\xab" == b"\xc3\xac"') == set()


@pytest.mark.parametrize(
    ("cel", "size"),
    [(r'size(b"\xc3\xab") == 2', 2), (r'size(b"zo\xc3\xab") == 4', 4),
     (r'size(b"a\x00b\000") == 4', 4)],
)
def test_parameterized_size_of_a_literal(db: _Db, cel: str, size: int) -> None:
    """The bound value is bytes, and the driver sends it as binary (psycopg:
    bytea; DuckDB: BLOB), so LENGTH($1) / octet_length($1) measure bytes, and a
    zero byte is a byte, not an encoding error."""
    result = convert_parameterized(cel, dialect=db.dialect, schemas=SCHEMAS)
    assert isinstance(result.parameters[0], bytes)
    assert result.parameters[1] == size
    assert db.ids(result.sql, result.parameters) == ALL
    assert db.ids(convert(cel, dialect=db.dialect, schemas=SCHEMAS)) == ALL
