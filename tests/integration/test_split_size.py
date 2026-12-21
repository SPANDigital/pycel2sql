"""size() of a split, executed (conformance SPEC.md, "Splitting a string").

The split of a NULL string is NULL, and so is its length: CEL fails on
``null.split(...)``. Up to 0.16.0 a COALESCE(..., 0) made it 0, so that
``email.split("@").size() == 0`` selected Charlie, whose email is NULL. The
suite's fixtures hold no NULL name, so it does not cover this. The limited
splits' length on PostgreSQL is CARDINALITY, as ARRAY_LENGTH(a, 1) is NULL for
an empty array.
"""

from __future__ import annotations

import pytest

from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.postgres import PostgresDialect
from tests.integration.conftest import execute_cel, execute_cel_parameterized, get_names

pytestmark = pytest.mark.integration

ALL_NAMES = {"Alice", "Bob", "Charlie", "Diana", "Eve"}
WITH_EMAIL = ALL_NAMES - {"Charlie"}

CASES = [
    ('email.split("@").size() == 0', set()),
    ('size(email.split("@")) == 2', WITH_EMAIL),
    ('!(email.split("@").size() == 0)', WITH_EMAIL),
    # A limit of 0 or 1 splits nothing, but the list is still NULL for a NULL
    # email (Charlie). Up to 0.17.0 they were the bare ARRAY[]::text[] and
    # ARRAY[email] and selected him.
    ('email.split("@", 0).size() == 0', WITH_EMAIL),
    ('email.split("@", 1).size() == 1', WITH_EMAIL),
    ('email.split(".", 2).size() == 2', WITH_EMAIL),
    ('"a,b,c".split(",").size() == 3', ALL_NAMES),
]


class TestPostgresSplitSize:
    pytestmark = [pytest.mark.docker, pytest.mark.postgres]

    @pytest.mark.parametrize(("cel", "expected"), CASES)
    def test_rows(self, pg_db, cel, expected):
        assert get_names(execute_cel(pg_db, cel, PostgresDialect(), "pg")) == expected

    @pytest.mark.parametrize(("cel", "expected"), CASES)
    def test_rows_parameterized(self, pg_db, cel, expected):
        rows = execute_cel_parameterized(pg_db, cel, PostgresDialect(), "pg")
        assert get_names(rows) == expected


class TestDuckDBSplitSize:
    pytestmark = pytest.mark.duckdb

    @pytest.mark.parametrize(("cel", "expected"), CASES)
    def test_rows(self, duckdb_db, cel, expected):
        assert get_names(execute_cel(duckdb_db, cel, DuckDBDialect(), "duckdb")) == expected

    @pytest.mark.parametrize(("cel", "expected"), CASES)
    def test_rows_parameterized(self, duckdb_db, cel, expected):
        rows = execute_cel_parameterized(duckdb_db, cel, DuckDBDialect(), "duckdb")
        assert get_names(rows) == expected

    @pytest.mark.parametrize(
        "cel",
        [
            # INTERVAL n UNIT for a literal; parenthesized for anything else.
            'created_at + interval(1, MONTH) > timestamp("2024-01-01T00:00:00Z")',
            'created_at + interval(age - age + 1, MONTH) > timestamp("2024-01-01T00:00:00Z")',
            'created_at - interval(-1, MONTH) > timestamp("2024-01-01T00:00:00Z")',
        ],
    )
    def test_interval(self, duckdb_db, cel):
        rows = execute_cel(duckdb_db, cel, DuckDBDialect(), "duckdb")
        assert get_names(rows) == {"Alice", "Bob", "Diana", "Eve"}
