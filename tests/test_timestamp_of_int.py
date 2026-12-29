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
            FieldSchema(name="string_list", type="string", repeated=True),
        ]
    )
}


@pytest.mark.parametrize(
    ("dialect", "outside", "compared"),
    [
        (PostgresDialect(), "to_timestamp(age * 60)", "created_at > to_timestamp(1704067200)"),
        (
            MySQLDialect(),
            "TIMESTAMP '1970-01-01 00:00:00' + INTERVAL age * 60 SECOND",
            "created_at > TIMESTAMP '1970-01-01 00:00:00' + INTERVAL 1704067200 SECOND",
        ),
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


# A function or method that gives an int is an int: size() and the timestamp
# accessors take the Unix-seconds path, not the string cast.
@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (PostgresDialect(), "to_timestamp(CARDINALITY(string_list)) > created_at"),
        (
            MySQLDialect(),
            "TIMESTAMP '1970-01-01 00:00:00' + INTERVAL JSON_LENGTH(string_list) SECOND"
            " > created_at",
        ),
        (
            SQLiteDialect(),
            "julianday(json_array_length(string_list), 'unixepoch') > julianday(created_at)",
        ),
        (DuckDBDialect(), "to_timestamp(array_length(string_list)) > created_at"),
        (BigQueryDialect(), "TIMESTAMP_SECONDS(ARRAY_LENGTH(string_list)) > created_at"),
        (SparkDialect(), "CAST(array_size(string_list) AS TIMESTAMP) > created_at"),
    ],
)
def test_size_is_an_int(dialect: object, want: str) -> None:
    for cel in (
        "timestamp(size(string_list)) > created_at",
        "timestamp(string_list.size()) > created_at",
    ):
        assert convert(cel, dialect=dialect, schemas=_SCHEMAS) == want  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        ("timestamp(size(name))", "to_timestamp(LENGTH(name))"),
        (
            "timestamp(created_at.getSeconds())",
            "to_timestamp(FLOOR(EXTRACT(SECOND FROM created_at)))",
        ),
        (
            "timestamp(created_at.getFullYear() * 2)",
            "to_timestamp(EXTRACT(YEAR FROM created_at) * 2)",
        ),
    ],
)
def test_int_functions_and_accessors(cel: str, want: str) -> None:
    assert convert(cel, dialect=PostgresDialect(), schemas=_SCHEMAS) == want


def test_conditional_of_two_ints_is_an_int() -> None:
    cel = "timestamp(age > 1 ? 1704067200 : 1704153600) > created_at"
    assert convert(cel, dialect=PostgresDialect(), schemas=_SCHEMAS) == (
        "to_timestamp(CASE age > 1 WHEN TRUE THEN 1704067200 WHEN FALSE THEN 1704153600 END)"
        " > created_at"
    )
    assert convert(cel, dialect=BigQueryDialect(), schemas=_SCHEMAS).startswith(
        "TIMESTAMP_SECONDS(CASE"
    )
    # One branch not an int: the string cast stays.
    assert convert(
        "timestamp(age > 1 ? 1704067200 : name) > created_at",
        dialect=PostgresDialect(),
        schemas=_SCHEMAS,
    ).startswith("CAST(CASE")
