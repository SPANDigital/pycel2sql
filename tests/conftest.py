"""Shared test fixtures."""

import pytest

from tests.conformance.suite import summary_lines

from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect


@pytest.fixture
def pg_dialect():
    return PostgresDialect()


@pytest.fixture
def duckdb_dialect():
    return DuckDBDialect()


@pytest.fixture
def bigquery_dialect():
    return BigQueryDialect()


@pytest.fixture
def mysql_dialect():
    return MySQLDialect()


@pytest.fixture
def sqlite_dialect():
    return SQLiteDialect()


@pytest.fixture
def spark_dialect():
    return SparkDialect()


ALL_DIALECTS = [
    PostgresDialect(),
    DuckDBDialect(),
    BigQueryDialect(),
    MySQLDialect(),
    SparkDialect(),
    SQLiteDialect(),
]


def pytest_terminal_summary(terminalreporter):
    """Print the conformance suite's per-dialect table, when it ran."""
    lines = summary_lines()
    if lines:
        terminalreporter.section("conformance suite")
        for line in lines:
            terminalreporter.write_line(line)
