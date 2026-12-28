"""timestamp(n) of an int: n seconds after the Unix epoch (conformance suite
v0.20.0, SPEC.md "Timestamps from numbers")."""

from __future__ import annotations

import pytest

from pycel2sql import convert
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

_SCHEMAS = {
    "t": Schema(
        [
            FieldSchema(name="created_at", type="timestamp"),
            FieldSchema(name="age", type="int"),
            FieldSchema(name="name", type="string"),
        ]
    )
}


@pytest.mark.parametrize(
    ("dialect", "outside", "compared"),
    [
        (PostgresDialect(), "to_timestamp(age * 60)", "created_at > to_timestamp(1704067200)"),
        (MySQLDialect(), "FROM_UNIXTIME(age * 60)", "created_at > FROM_UNIXTIME(1704067200)"),
        (
            SQLiteDialect(),
            "datetime(age * 60, 'unixepoch')",
            "julianday(created_at) > julianday(1704067200, 'unixepoch')",
        ),
        (DuckDBDialect(), "to_timestamp(age * 60)", "created_at > to_timestamp(1704067200)"),
        (
            BigQueryDialect(),
            "TIMESTAMP_SECONDS(age * 60)",
            "created_at > TIMESTAMP_SECONDS(1704067200)",
        ),
        (
            SparkDialect(),
            "CAST(age * 60 AS TIMESTAMP)",
            "created_at > CAST(1704067200 AS TIMESTAMP)",
        ),
        (
            OpenSearchDialect(),
            "FROM_UNIXTIME(age * 60)",
            "created_at > FROM_UNIXTIME(1704067200)",
        ),
    ],
)
def test_forms(dialect: object, outside: str, compared: str) -> None:
    assert convert("timestamp(age * 60)", dialect=dialect, schemas=_SCHEMAS) == outside  # type: ignore[arg-type]
    assert (
        convert("created_at > timestamp(1704067200)", dialect=dialect, schemas=_SCHEMAS)  # type: ignore[arg-type]
        == compared
    )


def test_sqlite_shift_after_unixepoch() -> None:
    # The modifier that reads seconds comes first, then the durations.
    assert convert(
        'timestamp(1704067200) + duration("1h") < created_at',
        dialect=SQLiteDialect(),
        schemas=_SCHEMAS,
    ) == "julianday(1704067200, 'unixepoch', '+1 hours') < julianday(created_at)"


@pytest.mark.parametrize("cel", ["timestamp(name)", 'timestamp("2024-01-01T00:00:00Z")'])
def test_string_keeps_cast(cel: str) -> None:
    assert convert(cel, dialect=PostgresDialect(), schemas=_SCHEMAS).startswith("CAST(")
