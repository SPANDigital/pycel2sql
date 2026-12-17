"""Integration tests for string-literal escaping and interval arithmetic.

Each query is executed against a table that holds one row whose name is
``x\\' OR 1=1 -- `` (x, backslash, quote, ...). Where the literal is escaped
wrongly the backslash swallows the closing quote, the rest of the value runs
on as SQL and the query returns every row, so each test asserts the exact
set of rows matched.
"""

from __future__ import annotations

import re
from typing import Any

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql.dialect._base import Dialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.sqlite import SQLiteDialect

pytestmark = pytest.mark.integration

PAYLOAD = "x\\' OR 1=1 -- "
# CEL source for PAYLOAD.
PAYLOAD_CEL = r'''"x\\' OR 1=1 -- "'''

# (name, n, deadline); created_at is 2024-01-01 10:00:00 on every row.
ROWS = [
    (PAYLOAD, 1, "2024-01-01 10:30:00"),
    ("123", 1, "2024-01-01 11:00:00"),
    ("ddd", 2, "2024-01-01 11:45:00"),
    ("50%_", 2, "2024-01-01 13:00:00"),
    ("x' OR 1=1 -- tail", 0, "2024-01-01 09:30:00"),
    ("a' OR 1=1 -- ", 3, "2024-01-01 09:00:00"),
    ("xx50ab", 1, "2024-01-01 12:00:00"),
]
CREATED_AT = "2024-01-01 10:00:00"

_DDL = {
    "pg": (
        "CREATE TABLE escaping_data (name TEXT NOT NULL, n INTEGER NOT NULL, "
        "created_at TIMESTAMP WITH TIME ZONE NOT NULL, "
        "deadline TIMESTAMP WITH TIME ZONE NOT NULL)"
    ),
    "mysql": (
        "CREATE TABLE escaping_data (name VARCHAR(255) NOT NULL, n INTEGER NOT NULL, "
        "created_at DATETIME NOT NULL, deadline DATETIME NOT NULL)"
    ),
    "duckdb": (
        "CREATE TABLE escaping_data (name VARCHAR NOT NULL, n INTEGER NOT NULL, "
        "created_at TIMESTAMPTZ NOT NULL, deadline TIMESTAMPTZ NOT NULL)"
    ),
    "sqlite": (
        "CREATE TABLE escaping_data (name TEXT NOT NULL, n INTEGER NOT NULL, "
        "created_at TEXT NOT NULL, deadline TEXT NOT NULL)"
    ),
}


def _create_table(conn: Any, db_name: str) -> None:
    """Create and fill escaping_data. Values are bound, never inlined."""
    tz = "+00" if db_name in ("pg", "duckdb") else ""
    rows = [(name, n, CREATED_AT + tz, deadline + tz) for name, n, deadline in ROWS]
    if db_name in ("pg", "mysql"):
        cur = conn.cursor()
        cur.execute("DROP TABLE IF EXISTS escaping_data")
        cur.execute(_DDL[db_name])
        cur.executemany("INSERT INTO escaping_data VALUES (%s, %s, %s, %s)", rows)
        conn.commit()
        cur.close()
    elif db_name == "duckdb":
        conn.execute("DROP TABLE IF EXISTS escaping_data")
        conn.execute(_DDL[db_name])
        conn.executemany("INSERT INTO escaping_data VALUES ($1, $2, $3, $4)", rows)
    else:
        conn.execute("DROP TABLE IF EXISTS escaping_data")
        conn.execute(_DDL[db_name])
        conn.executemany("INSERT INTO escaping_data VALUES (?, ?, ?, ?)", rows)
        conn.commit()


def _select_names(
    conn: Any, db_name: str, where: str, params: list[Any] | None = None
) -> set[str]:
    query = f"SELECT name FROM escaping_data WHERE {where}"
    if db_name in ("pg", "mysql"):
        cur = conn.cursor()
        try:
            if params:
                # psycopg and mysql-connector use %s placeholders, so a literal
                # % (from an inlined LIKE pattern) must be doubled.
                query = query.replace("%", "%%")
                query = re.sub(r"\$\d+", "%s", query) if db_name == "pg" else (
                    query.replace("?", "%s")
                )
                cur.execute(query, tuple(params))
            else:
                cur.execute(query)
            return {row[0] for row in cur.fetchall()}
        except Exception:
            conn.rollback()
            raise
        finally:
            cur.close()
    if params:
        return {row[0] for row in conn.execute(query, params).fetchall()}
    return {row[0] for row in conn.execute(query).fetchall()}


def _names(conn: Any, db_name: str, dialect: Dialect, cel_expr: str) -> set[str]:
    return _select_names(conn, db_name, convert(cel_expr, dialect=dialect))


def _names_parameterized(
    conn: Any, db_name: str, dialect: Dialect, cel_expr: str
) -> set[str]:
    result = convert_parameterized(cel_expr, dialect=dialect)
    return _select_names(conn, db_name, result.sql, result.parameters)


_PG = pytest.param(("pg", PostgresDialect()), id="pg", marks=pytest.mark.postgres)
_MYSQL = pytest.param(("mysql", MySQLDialect()), id="mysql", marks=pytest.mark.mysql)
_DUCKDB = pytest.param(("duckdb", DuckDBDialect()), id="duckdb", marks=pytest.mark.duckdb)
_SQLITE = pytest.param(("sqlite", SQLiteDialect()), id="sqlite", marks=pytest.mark.sqlite)

_created: set[str] = set()


def _db(request: pytest.FixtureRequest) -> tuple[Any, Dialect, str]:
    db_name, dialect = request.param
    conn = request.getfixturevalue(f"{db_name}_db")
    if db_name not in _created:
        _create_table(conn, db_name)
        _created.add(db_name)
    return conn, dialect, db_name


@pytest.fixture(params=[_PG, _MYSQL, _DUCKDB, _SQLITE])
def esc_db(request):
    return _db(request)


# SQLite does not support regex
@pytest.fixture(params=[_PG, _MYSQL, _DUCKDB])
def esc_regex_db(request):
    return _db(request)


class TestPayloadLiteral:
    def test_row_count(self, esc_db):
        conn, _, name = esc_db
        assert len(_select_names(conn, name, "1 = 1")) == len(ROWS)

    def test_equality(self, esc_db):
        conn, dialect, name = esc_db
        assert _names(conn, name, dialect, f"name == {PAYLOAD_CEL}") == {PAYLOAD}

    def test_equality_parameterized(self, esc_db):
        conn, dialect, name = esc_db
        assert _names_parameterized(conn, name, dialect, f"name == {PAYLOAD_CEL}") == {PAYLOAD}

    def test_inequality(self, esc_db):
        conn, dialect, name = esc_db
        rows = _names(conn, name, dialect, f"name != {PAYLOAD_CEL}")
        assert rows == {row[0] for row in ROWS} - {PAYLOAD}

    def test_starts_with(self, esc_db):
        conn, dialect, name = esc_db
        assert _names(conn, name, dialect, f"name.startsWith({PAYLOAD_CEL})") == {PAYLOAD}

    def test_starts_with_parameterized(self, esc_db):
        conn, dialect, name = esc_db
        rows = _names_parameterized(
            conn, name, dialect, f"name.startsWith({PAYLOAD_CEL}) && n == 1"
        )
        assert rows == {PAYLOAD}

    def test_ends_with_wildcards(self, esc_db):
        conn, dialect, name = esc_db
        # % and _ are literal: 'xx50ab' must not match.
        assert _names(conn, name, dialect, 'name.endsWith("50%_")') == {"50%_"}

    def test_contains(self, esc_db):
        conn, dialect, name = esc_db
        assert _names(conn, name, dialect, f"name.contains({PAYLOAD_CEL})") == {PAYLOAD}

    def test_in_list(self, esc_db):
        conn, dialect, name = esc_db
        rows = _names(conn, name, dialect, f'name in [{PAYLOAD_CEL}, "zzz"]')
        assert rows == {PAYLOAD}

    def test_apostrophe(self, esc_db):
        conn, dialect, name = esc_db
        rows = _names(conn, name, dialect, '''name == "a' OR 1=1 -- "''')
        assert rows == {"a' OR 1=1 -- "}


class TestRegexLiteral:
    # A regex that matches the payload row only: x, a literal backslash, quote...
    _PAYLOAD_REGEX_CEL = r'''"^x\\\\' OR 1=1 -- $"'''

    def test_payload(self, esc_regex_db):
        conn, dialect, name = esc_regex_db
        rows = _names(conn, name, dialect, f"name.matches({self._PAYLOAD_REGEX_CEL})")
        assert rows == {PAYLOAD}

    def test_payload_parameterized(self, esc_regex_db):
        conn, dialect, name = esc_regex_db
        rows = _names_parameterized(
            conn, name, dialect, f"name.matches({self._PAYLOAD_REGEX_CEL}) && n == 1"
        )
        assert rows == {PAYLOAD}

    def test_trailing_backslash_quote(self, esc_regex_db):
        conn, dialect, name = esc_regex_db
        # Pattern  a\' OR 1=1 --  : an escaped quote, so it matches a' OR 1=1 --
        rows = _names(conn, name, dialect, r'''name.matches("a\\' OR 1=1 -- ")''')
        assert rows == {"a' OR 1=1 -- "}

    def test_digit_class(self, esc_regex_db):
        conn, dialect, name = esc_regex_db
        # Unescaped, '\d{3}' reaches MySQL's regex engine as d{3} and matches 'ddd'.
        assert _names(conn, name, dialect, r'name.matches("^\\d{3}$")') == {"123"}

    def test_digit_class_parameterized(self, esc_regex_db):
        conn, dialect, name = esc_regex_db
        rows = _names_parameterized(conn, name, dialect, r'name.matches("^\\d{3}$") && n == 1')
        assert rows == {"123"}


class TestDurationArithmetic:
    def test_add(self, esc_db):
        conn, dialect, name = esc_db
        rows = _names(conn, name, dialect, 'created_at + duration("60m") < deadline')
        assert rows == {"ddd", "50%_", "xx50ab"}

    def test_subtract(self, esc_db):
        conn, dialect, name = esc_db
        rows = _names(conn, name, dialect, 'deadline - duration("2h") >= created_at')
        assert rows == {"50%_", "xx50ab"}

    def test_fractional(self, esc_db):
        conn, dialect, name = esc_db
        rows = _names(conn, name, dialect, 'created_at + duration("1.5h") < deadline')
        assert rows == {"ddd", "50%_", "xx50ab"}

    def test_negative_add(self, esc_db):
        conn, dialect, name = esc_db
        rows = _names(conn, name, dialect, 'created_at + duration("-45m") > deadline')
        assert rows == {"a' OR 1=1 -- "}

    def test_negative_subtract(self, esc_db):
        conn, dialect, name = esc_db
        rows = _names(conn, name, dialect, 'created_at - duration("-1h") <= deadline')
        assert rows == {"123", "ddd", "50%_", "xx50ab"}

    def test_interval_expression(self, esc_db):
        conn, dialect, name = esc_db
        rows = _names(conn, name, dialect, "created_at + interval(n, HOUR) < deadline")
        assert rows == {"50%_", "xx50ab"}

    def test_interval_integer_literal(self, esc_db):
        conn, dialect, name = esc_db
        rows = _names(conn, name, dialect, "created_at + interval(2, HOUR) < deadline")
        assert rows == {"50%_"}

    def test_interval_parameterized(self, esc_db):
        conn, dialect, name = esc_db
        rows = _names_parameterized(
            conn, name, dialect, "created_at + interval(2, HOUR) < deadline"
        )
        assert rows == {"50%_"}
