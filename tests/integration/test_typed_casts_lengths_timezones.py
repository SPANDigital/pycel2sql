"""Boolean casts, string lengths and time-zone accessors, on real databases.

These are the forms that depend on the dialect having (or lacking) a boolean
type, a character-counting LENGTH, and AT TIME ZONE.

Seed rows (tests/integration/conftest.py), created_at in UTC and in Tokyo:

    Alice    2024-01-15 10:00  ->  2024-01-15 19:00   active
    Bob      2024-03-20 14:30  ->  2024-03-20 23:30   active
    Charlie  2023-06-01 08:00  ->  2023-06-01 17:00
    Diana    2024-07-10 16:45  ->  2024-07-11 01:45   active
    Eve      2024-11-05 12:00  ->  2024-11-05 21:00
"""

from __future__ import annotations

import pytest

from pycel2sql._errors import UnsupportedDialectFeatureError
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema
from tests.integration.conftest import execute_cel, get_names

pytestmark = pytest.mark.integration

EVERYONE = {"Alice", "Bob", "Charlie", "Diana", "Eve"}
ACTIVE = {"Alice", "Bob", "Diana"}

# The schema says `active` is boolean; nothing else can, without a type checker.
SCHEMAS = {"test_data": Schema([FieldSchema("active", type="boolean")])}

FOUR_DBS = [
    pytest.param(("pg", PostgresDialect()), id="pg", marks=[pytest.mark.docker, pytest.mark.postgres]),
    pytest.param(("mysql", MySQLDialect()), id="mysql", marks=[pytest.mark.docker, pytest.mark.mysql]),
    pytest.param(("sqlite", SQLiteDialect()), id="sqlite", marks=pytest.mark.sqlite),
    pytest.param(("duckdb", DuckDBDialect()), id="duckdb", marks=pytest.mark.duckdb),
]
ZONE_DBS = [p for p in FOUR_DBS if p.id != "sqlite"]


def _db(request, param):
    name, dialect = param
    return request.getfixturevalue(f"{name}_db"), dialect, name


@pytest.fixture(params=FOUR_DBS)
def four(request):
    return _db(request, request.param)


@pytest.fixture(params=ZONE_DBS)
def zoned(request):
    return _db(request, request.param)


class TestBooleanCasts:
    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            ("int(true) == 1", EVERYONE),
            ("int(false) == 0", EVERYONE),
            ("uint(true) == 1u", EVERYONE),
            ("int(age > 26) == 1", {"Alice", "Charlie", "Diana"}),
            ('int(age > 26 && name != "Alice") == 1', {"Charlie", "Diana"}),
            ("int(!(age > 26)) == 1", {"Bob", "Eve"}),
            ("int(active) == 1", ACTIVE),
            ("int(active) == 0", EVERYONE - ACTIVE),
        ],
    )
    def test_bool_to_int(self, four, cel, expected):
        conn, dialect, name = four
        assert get_names(execute_cel(conn, cel, dialect, name, schemas=SCHEMAS)) == expected

    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            ('string(true) == "true"', EVERYONE),
            ('string(false) == "false"', EVERYONE),
            ('string(age > 26) == "true"', {"Alice", "Charlie", "Diana"}),
            ('string(age > 26) == "false"', {"Bob", "Eve"}),
            ('string(active) == "true"', ACTIVE),
            ('string(active) == "false"', EVERYONE - ACTIVE),
        ],
    )
    def test_bool_to_string(self, four, cel, expected):
        conn, dialect, name = four
        assert get_names(execute_cel(conn, cel, dialect, name, schemas=SCHEMAS)) == expected

    def test_other_casts_still_work(self, four):
        conn, dialect, name = four
        assert get_names(execute_cel(conn, 'int("42") == 42', dialect, name)) == EVERYONE
        assert get_names(execute_cel(conn, "int(height * 100.0) > 170", dialect, name)) == {
            "Bob", "Charlie",
        }
        assert get_names(execute_cel(conn, 'string(age) == "30"', dialect, name)) == {"Alice"}


class TestStringLength:
    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            ('size("zo\u00eb") == 3', EVERYONE),  # three characters, four bytes in UTF-8
            ('size("\u65e5\u672c\u8a9e") == 3', EVERYONE),  # three characters, nine bytes
            ('"zo\u00eb".size() == 3', EVERYONE),
            ("size(name) == 3", {"Bob", "Eve"}),
        ],
    )
    def test_size_counts_characters(self, four, cel, expected):
        conn, dialect, name = four
        assert get_names(execute_cel(conn, cel, dialect, name)) == expected

    def test_size_of_bytes_counts_bytes(self, four):
        conn, dialect, name = four
        if name == "duckdb":
            pytest.skip("DuckDB refuses a non-ASCII string in a cast to BLOB")
        cel = 'size(bytes("zo\u00eb")) == 4'  # four bytes in UTF-8
        assert get_names(execute_cel(conn, cel, dialect, name)) == EVERYONE


class TestTimeZoneAccessors:
    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            ('created_at.getHours("Asia/Tokyo") == 19', {"Alice"}),
            ('created_at.getHours("Asia/Tokyo") == 1', {"Diana"}),
            ('created_at.getMinutes("Asia/Tokyo") == 45', {"Diana"}),
            ('created_at.getMinutes("Asia/Kolkata") == 0', {"Bob"}),  # +05:30
            ('created_at.getSeconds("Asia/Tokyo") == 0', EVERYONE),
            ('created_at.getDate("Asia/Tokyo") == 11', {"Diana"}),  # 1-based day
            ('created_at.getDayOfMonth("Asia/Tokyo") == 10', {"Diana"}),  # 0-based day
            ('created_at.getMonth("Asia/Tokyo") == 6', {"Diana"}),  # 0-based: July
            ('created_at.getFullYear("Asia/Tokyo") == 2024', {"Alice", "Bob", "Diana", "Eve"}),
            # Only Diana's day of the week changes: Wednesday in UTC, Thursday in Tokyo.
            ('created_at.getDayOfWeek("Asia/Tokyo") != created_at.getDayOfWeek()', {"Diana"}),
            ('created_at.getHours("UTC") == 10', {"Alice"}),
        ],
    )
    def test_accessor_in_zone(self, zoned, cel, expected):
        conn, dialect, name = zoned
        assert get_names(execute_cel(conn, cel, dialect, name)) == expected

    def test_sqlite_refuses(self, sqlite_db):
        with pytest.raises(UnsupportedDialectFeatureError):
            execute_cel(sqlite_db, 'created_at.getHours("Asia/Tokyo") == 19', SQLiteDialect(), "sqlite")
