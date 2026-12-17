"""Timestamp accessors follow the CEL language definition on every dialect.

    getFullYear      the year
    getMonth         0-11, 0 for January
    getDate          1-31
    getDayOfMonth    0-30
    getDayOfWeek     0-6, 0 for Sunday
    getDayOfYear     0-365
    getHours, getMinutes, getSeconds   whole numbers; a fraction of a second is dropped
    getMilliseconds  the milliseconds within the second, 0-999

Each dialect's own field counts differently in places (1-based days, a
Sunday that is 1, seconds that keep their fraction); the expected text below
is where the adjustment is made. ``{0}`` is the operand, in the dialect's
zone-converted form when the accessor is given a zone.
"""

from __future__ import annotations

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import UnsupportedDialectFeatureError
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect

ACCESSORS = (
    "getFullYear", "getMonth", "getDate", "getDayOfMonth", "getDayOfWeek", "getDayOfYear",
    "getHours", "getMinutes", "getSeconds", "getMilliseconds",
)

_EXTRACT = {
    "getFullYear": "EXTRACT(YEAR FROM {0})",
    "getMonth": "EXTRACT(MONTH FROM {0}) - 1",
    "getDate": "EXTRACT(DAY FROM {0})",
    "getDayOfMonth": "EXTRACT(DAY FROM {0}) - 1",
    "getDayOfWeek": "EXTRACT(DOW FROM {0})",
    "getDayOfYear": "EXTRACT(DOY FROM {0}) - 1",
    "getHours": "EXTRACT(HOUR FROM {0})",
    "getMinutes": "EXTRACT(MINUTE FROM {0})",
    "getSeconds": "EXTRACT(SECOND FROM {0})",
}

# dialect name -> (dialect, zone form of the operand, accessor -> SQL)
DIALECTS = {
    "postgresql": (
        PostgresDialect(),
        "ts AT TIME ZONE {tz}",
        {
            **_EXTRACT,
            "getSeconds": "FLOOR(EXTRACT(SECOND FROM {0}))",
            "getMilliseconds": "FLOOR(EXTRACT(MILLISECONDS FROM {0})) % 1000",
        },
    ),
    "duckdb": (
        DuckDBDialect(),
        "ts AT TIME ZONE {tz}",
        {**_EXTRACT, "getMilliseconds": "EXTRACT(MILLISECONDS FROM {0}) % 1000"},
    ),
    "mysql": (
        MySQLDialect(),
        "CONVERT_TZ(ts, '+00:00', {tz})",
        {
            **_EXTRACT,
            "getDayOfWeek": "DAYOFWEEK({0}) - 1",
            "getDayOfYear": "DAYOFYEAR({0}) - 1",
            "getMilliseconds": "EXTRACT(MICROSECOND FROM {0}) DIV 1000",
        },
    ),
    "bigquery": (
        BigQueryDialect(),
        "ts AT TIME ZONE {tz}",
        {
            **_EXTRACT,
            "getDayOfWeek": "(EXTRACT(DAYOFWEEK FROM {0}) - 1)",
            "getDayOfYear": "EXTRACT(DAYOFYEAR FROM {0}) - 1",
            "getMilliseconds": "EXTRACT(MILLISECOND FROM {0})",
        },
    ),
    "spark": (
        SparkDialect(),
        "ts AT TIME ZONE {tz}",
        {**_EXTRACT, "getDayOfWeek": "(dayofweek({0}) - 1)", "getMilliseconds": None},
    ),
    "sqlite": (
        SQLiteDialect(),
        None,  # no time zone data
        {
            "getFullYear": "CAST(strftime('%Y', {0}) AS INTEGER)",
            "getMonth": "CAST(strftime('%m', {0}) AS INTEGER) - 1",
            "getDate": "CAST(strftime('%d', {0}) AS INTEGER)",
            "getDayOfMonth": "CAST(strftime('%d', {0}) AS INTEGER) - 1",
            "getDayOfWeek": "CAST(strftime('%w', {0}) AS INTEGER)",
            "getDayOfYear": "CAST(strftime('%j', {0}) AS INTEGER) - 1",
            "getHours": "CAST(strftime('%H', {0}) AS INTEGER)",
            "getMinutes": "CAST(strftime('%M', {0}) AS INTEGER)",
            "getSeconds": "CAST(strftime('%S', {0}) AS INTEGER)",
            "getMilliseconds": "CAST(substr(strftime('%f', {0}), 4) AS INTEGER)",
        },
    ),
}

CASES = [(name, accessor) for name in DIALECTS for accessor in ACCESSORS]


@pytest.mark.parametrize(("name", "accessor"), CASES)
def test_accessor_without_a_zone(name: str, accessor: str) -> None:
    dialect, _, forms = DIALECTS[name]
    cel = f"ts.{accessor}()"
    if forms[accessor] is None:
        with pytest.raises(UnsupportedDialectFeatureError):
            convert(cel, dialect=dialect)
        with pytest.raises(UnsupportedDialectFeatureError):
            convert_parameterized(cel, dialect=dialect)
        return
    want = forms[accessor].format("ts")
    assert convert(cel, dialect=dialect) == want
    assert convert_parameterized(cel, dialect=dialect).sql == want


@pytest.mark.parametrize(("name", "accessor"), CASES)
def test_accessor_with_a_zone(name: str, accessor: str) -> None:
    dialect, zone_form, forms = DIALECTS[name]
    cel = f'ts.{accessor}("Asia/Tokyo") == 1'
    if zone_form is None or forms[accessor] is None:
        with pytest.raises(UnsupportedDialectFeatureError):
            convert(cel, dialect=dialect)
        with pytest.raises(UnsupportedDialectFeatureError):
            convert_parameterized(cel, dialect=dialect)
        return
    want = forms[accessor].format(zone_form.format(tz="'Asia/Tokyo'")) + " = 1"
    assert convert(cel, dialect=dialect) == want

    # Parameterized: the zone is a bound parameter and comes before the value.
    result = convert_parameterized(cel, dialect=dialect)
    placeholders = {"postgresql": ("$1", "$2"), "duckdb": ("$1", "$2"), "bigquery": ("@p1", "@p2")}
    first, second = placeholders.get(name, ("?", "?"))
    assert result.sql == forms[accessor].format(zone_form.format(tz=first)) + f" = {second}"
    assert result.parameters == ["Asia/Tokyo", 1]


def test_spark_seconds_keep_the_documented_form() -> None:
    """Spark's EXTRACT(SECOND ...) is documented to keep the fraction, so this
    differs from CEL for a timestamp that has one. The shared conformance suite
    expects this text and nothing can be run on Spark to settle a better one."""
    assert convert("ts.getSeconds()", dialect=SparkDialect()) == "EXTRACT(SECOND FROM ts)"
