"""Timestamp accessors and string(bool), executed on PostgreSQL, MySQL, SQLite and DuckDB.

Every accessor must give CEL's value, with and without a zone, from both
``convert`` and ``convert_parameterized``. The table is chosen so that a form
that counts differently selects different rows:

    id  ts (UTC)                  in Asia/Tokyo             flag
    1   2024-03-08 15:25:07.123   2024-03-09 00:25:07.123   TRUE   Fri -> Sat, a fraction
    2   2023-12-31 20:00:00       2024-01-01 05:00:00       FALSE  Sun -> Mon, year boundary
    3   2024-02-29 23:59:59.999   2024-03-01 08:59:59.999   NULL   leap day, month boundary
    4   2024-01-01 00:00:00       2024-01-01 09:00:00       TRUE   first day of the year
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import UnsupportedDialectFeatureError
from pycel2sql.dialect._base import Dialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema
from tests.conformance.engines import _run_dbapi, _run_mysql, _run_postgresql

pytestmark = pytest.mark.integration

ROWS = [
    (1, "2024-03-08 15:25:07.123", "TRUE"),
    (2, "2023-12-31 20:00:00.000", "FALSE"),
    (3, "2024-02-29 23:59:59.999", "NULL"),
    (4, "2024-01-01 00:00:00.000", "TRUE"),
]
SCHEMAS = {"accessor_data": Schema([FieldSchema("flag", type="boolean")])}

Run = Callable[[Any, str, Any], Any]


class _Db:
    def __init__(self, conn: Any, run: Run, dialect: Dialect, ddl: list[str]) -> None:
        self.conn, self.run, self.dialect = conn, run, dialect
        for statement in ["DROP TABLE IF EXISTS accessor_data", *ddl]:
            run(conn, statement, None)

    def ids(self, where: str, parameters: list[Any] | None = None) -> set[int]:
        rows = self.run(self.conn, f"SELECT id FROM accessor_data WHERE {where}", parameters)
        return {int(row[0]) for row in rows}

    def select(self, cel: str) -> set[int]:
        """The ids the expression selects; inline and parameterized must agree."""
        inline = self.ids(convert(cel, dialect=self.dialect, schemas=SCHEMAS))
        result = convert_parameterized(cel, dialect=self.dialect, schemas=SCHEMAS)
        assert self.ids(result.sql, result.parameters) == inline, result.sql
        return inline


def _ddl(ts_type: str, flag_type: str, value: Callable[[str], str]) -> list[str]:
    return [
        f"CREATE TABLE accessor_data (id INTEGER PRIMARY KEY, ts {ts_type}, flag {flag_type})",
        *(
            f"INSERT INTO accessor_data (id, ts, flag) VALUES ({i}, {value(ts)}, {flag})"
            for i, ts, flag in ROWS
        ),
    ]


@pytest.fixture(scope="module")
def acc_postgresql(pg_container) -> Iterator[_Db]:
    import psycopg

    conn = psycopg.connect(
        host=pg_container.get_container_host_ip(),
        port=pg_container.get_exposed_port(5432),
        user=pg_container.username,
        password=pg_container.password,
        dbname=pg_container.dbname,
        autocommit=True,
    )
    conn.execute("SET TIME ZONE 'UTC'")
    yield _Db(
        conn, _run_postgresql, PostgresDialect(),
        _ddl("TIMESTAMPTZ", "BOOLEAN", lambda ts: f"'{ts}+00'"),
    )
    conn.close()


@pytest.fixture(scope="module")
def acc_mysql(mysql_container) -> Iterator[_Db]:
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
    _run_mysql(conn, "SET time_zone = '+00:00'", None)
    yield _Db(
        conn, _run_mysql, MySQLDialect(), _ddl("DATETIME(6)", "BOOLEAN", lambda ts: f"'{ts}'")
    )
    conn.close()


@pytest.fixture(scope="module")
def acc_sqlite() -> Iterator[_Db]:
    import sqlite3

    conn = sqlite3.connect(":memory:", isolation_level=None)
    yield _Db(conn, _run_dbapi, SQLiteDialect(), _ddl("TEXT", "INTEGER", lambda ts: f"'{ts}'"))
    conn.close()


@pytest.fixture(scope="module")
def acc_duckdb() -> Iterator[_Db]:
    import duckdb

    conn = duckdb.connect(":memory:")
    conn.execute("SET TimeZone = 'UTC'")
    yield _Db(
        conn, _run_dbapi, DuckDBDialect(), _ddl("TIMESTAMPTZ", "BOOLEAN", lambda ts: f"'{ts}+00'")
    )
    conn.close()


ENGINES = [
    pytest.param("postgresql", marks=[pytest.mark.docker, pytest.mark.postgres]),
    pytest.param("mysql", marks=[pytest.mark.docker, pytest.mark.mysql]),
    pytest.param("sqlite", marks=pytest.mark.sqlite),
    pytest.param("duckdb", marks=pytest.mark.duckdb),
]


@pytest.fixture(params=ENGINES)
def db(request) -> _Db:
    return request.getfixturevalue(f"acc_{request.param}")


@pytest.fixture(params=[p for p in ENGINES if p.values[0] != "sqlite"])
def zoned_db(request) -> _Db:
    return request.getfixturevalue(f"acc_{request.param}")


UTC_CASES = [
    ("ts.getFullYear() == 2023", {2}),
    ("ts.getMonth() == 0", {4}),  # January is 0
    ("ts.getMonth() == 11", {2}),  # December is 11
    ("ts.getDate() == 1", {4}),  # 1-based
    ("ts.getDate() == 29", {3}),
    ("ts.getDayOfMonth() == 0", {4}),  # 0-based
    ("ts.getDayOfMonth() == 30", {2}),
    ("ts.getDayOfWeek() == 0", {2}),  # Sunday is 0
    ("ts.getDayOfWeek() == 1", {4}),
    ("ts.getDayOfWeek() == 4", {3}),
    ("ts.getDayOfWeek() == 5", {1}),
    ("ts.getDayOfYear() == 0", {4}),  # 0-based
    ("ts.getDayOfYear() == 59", {3}),  # 29 February
    ("ts.getDayOfYear() == 67", {1}),
    ("ts.getDayOfYear() == 364", {2}),  # 31 December, not a leap year
    ("ts.getHours() == 15", {1}),
    ("ts.getMinutes() == 25", {1}),
    ("ts.getSeconds() == 7", {1}),  # 07.123: the fraction is dropped
    ("ts.getSeconds() == 59", {3}),  # 59.999 is not rounded up
    ("ts.getSeconds() == 0", {2, 4}),
    ("ts.getMilliseconds() == 123", {1}),
    ("ts.getMilliseconds() == 999", {3}),
    ("ts.getMilliseconds() == 0", {2, 4}),
    ("ts.getMilliseconds() < 1000", {1, 2, 3, 4}),  # within the second
]

TOKYO_CASES = [
    ('ts.getFullYear("Asia/Tokyo") == 2024', {1, 2, 3, 4}),  # row 2 crosses the year
    ('ts.getFullYear("Asia/Tokyo") == 2023', set()),
    ('ts.getMonth("Asia/Tokyo") == 0', {2, 4}),
    ('ts.getMonth("Asia/Tokyo") == 2', {1, 3}),  # row 3 crosses the month
    ('ts.getDate("Asia/Tokyo") == 1', {2, 3, 4}),
    ('ts.getDate("Asia/Tokyo") == 9', {1}),  # row 1 crosses midnight
    ('ts.getDayOfMonth("Asia/Tokyo") == 0', {2, 3, 4}),
    ('ts.getDayOfMonth("Asia/Tokyo") == 8', {1}),
    ('ts.getDayOfWeek("Asia/Tokyo") == 1', {2, 4}),
    ('ts.getDayOfWeek("Asia/Tokyo") == 5', {3}),
    ('ts.getDayOfWeek("Asia/Tokyo") == 6', {1}),
    ('ts.getDayOfYear("Asia/Tokyo") == 0', {2, 4}),
    ('ts.getDayOfYear("Asia/Tokyo") == 60', {3}),
    ('ts.getDayOfYear("Asia/Tokyo") == 68', {1}),
    ('ts.getHours("Asia/Tokyo") == 0', {1}),
    ('ts.getHours("Asia/Tokyo") == 5', {2}),
    ('ts.getMinutes("Asia/Kolkata") == 55', {1}),  # +05:30
    ('ts.getMinutes("Asia/Kolkata") == 30', {2, 4}),
    ('ts.getSeconds("Asia/Tokyo") == 7', {1}),
    ('ts.getSeconds("Asia/Tokyo") == 59', {3}),
    ('ts.getMilliseconds("Asia/Tokyo") == 123', {1}),
    ('ts.getMilliseconds("Asia/Tokyo") == 999', {3}),
    ('ts.getHours("UTC") == 15', {1}),
]


@pytest.mark.parametrize(("cel", "expected"), UTC_CASES)
def test_accessor_in_utc(db: _Db, cel: str, expected: set[int]) -> None:
    assert db.select(cel) == expected


@pytest.mark.parametrize(("cel", "expected"), TOKYO_CASES)
def test_accessor_in_a_zone(zoned_db: _Db, cel: str, expected: set[int]) -> None:
    assert zoned_db.select(cel) == expected


# An accessor as an operand of arithmetic or unary minus. Each case is chosen
# so that the accessor's SQL without parentheses (EXTRACT(MONTH ...) - 1 * 2,
# -DAYOFWEEK(...) - 1, 10 * ... % 1000) selects different rows; every
# multi-term form on some engine (getMonth, getDayOfMonth, getDayOfYear
# everywhere; getDayOfWeek on MySQL; getMilliseconds on PostgreSQL, MySQL and
# DuckDB) is here under a binary operator and under unary minus.
ARITHMETIC_CASES = [
    ("ts.getMonth() * 2 == 4", {1}),  # March is 2
    ("-ts.getMonth() == -2", {1}),
    # Right of a minus: without parentheses 8 - 3 - 1 is 4. (A bound value
    # right of a minus, EXTRACT(...) - ? = ?, is avoided: mysql-connector
    # 9.6.0's pure-Python prepared cursor never returns from it, with this
    # library's SQL or without; the server answers it at once.)
    ("ts.getDate() - ts.getMonth() == 6", {1}),
    ("ts.getMonth() / 2 == 1", {1}),
    ("ts.getMonth() + 1 == 12", {2}),
    ("ts.getDayOfMonth() * 2 == 14", {1}),  # the 8th is 7
    ("-ts.getDayOfMonth() == -28", {3}),
    ("ts.getDayOfYear() * 2 == 134", {1}),  # 8 March 2024 is 67
    ("-ts.getDayOfYear() == -59", {3}),
    ("ts.getDayOfWeek() * 2 == 2", {4}),  # Monday is 1
    ("-ts.getDayOfWeek() == -5", {1}),  # Friday is 5
    ("ts.getFullYear() - ts.getDayOfYear() == 1659", {2}),  # 2023 - 364
    ("10 * ts.getMilliseconds() == 1230", {1}),
    ("ts.getMilliseconds() * 2 == 1998", {3}),
    ("-ts.getMilliseconds() == -999", {3}),
    ("ts.getMilliseconds() + 1 == 1000", {3}),
]

TOKYO_ARITHMETIC_CASES = [
    ('ts.getMonth("Asia/Tokyo") * 2 == 4', {1, 3}),  # row 3 is in March in Tokyo
    ('-ts.getDayOfMonth("Asia/Tokyo") == -8', {1}),
    ('ts.getDayOfWeek("Asia/Tokyo") * 2 == 12', {1}),  # Saturday in Tokyo
    ('10 * ts.getMilliseconds("Asia/Tokyo") == 9990', {3}),
]


@pytest.mark.parametrize(("cel", "expected"), ARITHMETIC_CASES)
def test_accessor_in_arithmetic(db: _Db, cel: str, expected: set[int]) -> None:
    assert db.select(cel) == expected


@pytest.mark.parametrize(("cel", "expected"), TOKYO_ARITHMETIC_CASES)
def test_accessor_with_a_zone_in_arithmetic(
    zoned_db: _Db, cel: str, expected: set[int]
) -> None:
    assert zoned_db.select(cel) == expected


# Every accessor in an operand of integer /, alone and inside arithmetic, on
# every engine. CEL's / truncates, so each case selects different rows where
# the division does not: PostgreSQL's EXTRACT is numeric, and 2024 / 100 there
# is 20.24 unless the accessor is cast to an integer. An accessor of more than
# one term also needs parentheses: (m - 1) / 2, never m - 1 / 2.
DIVISION_CASES = [
    ("ts.getFullYear() / 100 == 20", {1, 2, 3, 4}),
    ("(ts.getFullYear() - 2000) / 7 == 3", {1, 2, 3, 4}),  # 24 / 7, 23 / 7
    ("ts.getFullYear() / 100 / 2 == 10", {1, 2, 3, 4}),
    ("-ts.getFullYear() / 100 == -20", {1, 2, 3, 4}),
    ("ts.getMonth() / 2 == 0", {3, 4}),  # February is 1, January 0
    ("ts.getMonth() / 2 == 5", {2}),  # December is 11
    ("(ts.getMonth() + 1) / 2 == 6", {2}),
    ("ts.getDate() / 10 == 2", {3}),  # the 29th
    ("100 / (ts.getDate() + 1) == 3", {2, 3}),  # 100 / 32, 100 / 30
    ("ts.getDayOfMonth() / 10 == 3", {2}),  # the 31st is 30
    ("ts.getDayOfWeek() / 2 == 2", {1, 3}),  # Friday 5, Thursday 4
    ("ts.getDayOfYear() / 7 == 9", {1}),  # 67
    ("ts.getDayOfYear() / 7 == 52", {2}),  # 364
    ("ts.getHours() / 4 == 5", {2, 3}),  # 20, 23
    ("ts.getMinutes() / 10 == 2", {1}),  # 25
    ("ts.getSeconds() / 2 == 3", {1}),  # 7
    ("ts.getSeconds() / 2 == 29", {3}),  # 59.999
    ("ts.getMilliseconds() / 100 == 9", {3}),  # 999
    ("ts.getMilliseconds() / 100 == 1", {1}),  # 123
]

TOKYO_DIVISION_CASES = [
    ('ts.getMonth("Asia/Tokyo") / 2 == 1', {1, 3}),  # March in Tokyo
    ('ts.getFullYear("Asia/Tokyo") / 100 == 20', {1, 2, 3, 4}),
    ('ts.getHours("Asia/Tokyo") / 4 == 1', {2}),  # 05:00
]


@pytest.mark.parametrize(("cel", "expected"), DIVISION_CASES)
def test_accessor_in_integer_division(db: _Db, cel: str, expected: set[int]) -> None:
    assert db.select(cel) == expected


@pytest.mark.parametrize(("cel", "expected"), TOKYO_DIVISION_CASES)
def test_accessor_with_a_zone_in_integer_division(
    zoned_db: _Db, cel: str, expected: set[int]
) -> None:
    assert zoned_db.select(cel) == expected


@pytest.mark.parametrize("cel", [cel for cel, _ in TOKYO_CASES])
def test_sqlite_refuses_a_zone(cel: str) -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert(cel, dialect=SQLiteDialect())
    with pytest.raises(UnsupportedDialectFeatureError):
        convert_parameterized(cel, dialect=SQLiteDialect())


@pytest.mark.parametrize(
    ("cel", "expected"),
    [
        # Row 3 has a NULL flag. CEL cannot convert null, so it is never selected.
        ('string(flag) == "true"', {1, 4}),
        ('string(flag) == "false"', {2}),
        ('string(flag) != "true"', {2}),
        ('string(flag) != "false"', {1, 4}),
        ('string(!flag) == "true"', {2}),
        ('string(!flag) == "false"', {1, 4}),
        # true || null is true, false || null is null: rows 1, 3 (id == 3) and 4.
        ('string(flag || id == 3) == "true"', {1, 3, 4}),
        ('string(flag || id == 3) == "false"', {2}),
        ('string(flag && id < 4) == "true"', {1}),
        ('string(flag && id < 4) == "false"', {2, 4}),
        ('string(true) == "true"', {1, 2, 3, 4}),
        ('string(false) == "false"', {1, 2, 3, 4}),
        ("int(flag) == 1", {1, 4}),
        ("int(flag) == 0", {2}),
    ],
)
def test_boolean_casts_keep_null(db: _Db, cel: str, expected: set[int]) -> None:
    assert db.select(cel) == expected
