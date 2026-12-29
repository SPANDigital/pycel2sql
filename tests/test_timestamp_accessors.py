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
        # Spark has no AT TIME ZONE (SPEC.md, "Timestamp accessors").
        "from_utc_timestamp(ts, {tz})",
        {
            **_EXTRACT,
            "getDayOfWeek": "(dayofweek({0}) - 1)",
            # EXTRACT(SECOND ...) keeps the fraction on Spark; second() does not.
            "getSeconds": "second({0})",
            "getMilliseconds": None,
        },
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


def test_spark_seconds_are_whole() -> None:
    """Spark documents EXTRACT(SECOND ...) as "the seconds field, including
    fractional parts", and second() as the second component. CEL's getSeconds()
    is the whole second."""
    assert convert("ts.getSeconds()", dialect=SparkDialect()) == "second(ts)"
    assert convert('ts.getSeconds("Asia/Tokyo")', dialect=SparkDialect()) == (
        "second(from_utc_timestamp(ts, 'Asia/Tokyo'))"
    )
    result = convert_parameterized('ts.getSeconds("Asia/Tokyo") == 7', dialect=SparkDialect())
    assert result.sql == "second(from_utc_timestamp(ts, ?)) = ?"
    assert result.parameters == ["Asia/Tokyo", 7]


# ---- Accessors as operands of arithmetic ----
#
# An accessor whose SQL is more than one term is put in parentheses when it is
# an operand of + - * / or unary minus; one of one term, or one already in
# parentheses (BigQuery's and Spark's day of week), gets none.

_ZERO_BASED = {"getMonth", "getDayOfMonth", "getDayOfYear"}
COMPOUND = {
    "postgresql": _ZERO_BASED | {"getMilliseconds"},
    "duckdb": _ZERO_BASED | {"getMilliseconds"},
    "mysql": _ZERO_BASED | {"getDayOfWeek", "getMilliseconds"},
    "bigquery": _ZERO_BASED,
    "spark": _ZERO_BASED,
    "sqlite": _ZERO_BASED,
}

# An accessor is an int, so / is integer division (conformance SPEC.md,
# "Integer division").
_INT_DIVISION = {
    "postgresql": "/",
    "duckdb": "//",
    "mysql": "DIV",
    "bigquery": "DIV",
    "spark": "div",
    "sqlite": "/",
}

# CEL template, SQL template; {a} is the accessor call, {s} its SQL.
ARITHMETIC = [
    ("{a} * 2 == 4", "{s} * 2 = 4"),
    ("2 * {a} == 4", "2 * {s} = 4"),
    ("{a} / 2 == 1", "{s} {div} 2 = 1"),
    ("{a} + 1 == 3", "{s} + 1 = 3"),
    ("1 - {a} == 3", "1 - {s} = 3"),
    ("-{a} == -2", "-{s} = -2"),
]

ARITHMETIC_CASES = [
    (name, accessor, cel, sql)
    for name in DIALECTS
    for accessor in ACCESSORS
    for cel, sql in ARITHMETIC
    if DIALECTS[name][2][accessor] is not None
]


def _operand(name: str, accessor: str, operand_sql: str) -> str:
    form = DIALECTS[name][2][accessor]
    assert form is not None
    sql = form.format(operand_sql)
    return f"({sql})" if accessor in COMPOUND[name] else sql


@pytest.mark.parametrize(("name", "accessor", "cel", "sql"), ARITHMETIC_CASES)
def test_accessor_in_arithmetic(name: str, accessor: str, cel: str, sql: str) -> None:
    dialect = DIALECTS[name][0]
    # created_at is one of the names the converter treats as a timestamp in
    # timestamp arithmetic; an accessor of it is still an int.
    for column in ("ts", "created_at"):
        expr = cel.format(a=f"{column}.{accessor}()")
        operand = _operand(name, accessor, column)
        if name == "bigquery" and "{div}" in sql:
            # BigQuery's integer division is DIV(a, b), without parentheses.
            want = f"DIV({operand.removeprefix('(').removesuffix(')') if accessor in COMPOUND[name] else operand}, 2) = 1"
        elif name == "postgresql" and "{div}" in sql:
            # PostgreSQL's EXTRACT is numeric: the accessor is cast to BIGINT,
            # one term, so that the division truncates.
            form = DIALECTS[name][2][accessor]
            assert form is not None
            want = f"CAST({form.format(column)} AS BIGINT) / 2 = 1"
        else:
            want = sql.format(s=operand, div=_INT_DIVISION[name])
        assert convert(expr, dialect=dialect) == want, expr


@pytest.mark.parametrize(
    ("name", "accessor"),
    [
        (name, accessor)
        for name in DIALECTS
        for accessor in ACCESSORS
        if DIALECTS[name][1] is not None and DIALECTS[name][2][accessor] is not None
    ],
)
def test_accessor_with_a_zone_in_arithmetic(name: str, accessor: str) -> None:
    dialect, zone_form, _ = DIALECTS[name]
    assert zone_form is not None
    cel = f'ts.{accessor}("Asia/Tokyo") * 2 == 4'
    want = _operand(name, accessor, zone_form.format(tz="'Asia/Tokyo'")) + " * 2 = 4"
    assert convert(cel, dialect=dialect) == want

    first = {"postgresql": "$1", "duckdb": "$1", "bigquery": "@p1"}.get(name, "?")
    rest = {"postgresql": "$2 = $3", "duckdb": "$2 = $3", "bigquery": "@p2 = @p3"}.get(
        name, "? = ?"
    )
    result = convert_parameterized(cel, dialect=dialect)
    assert result.sql == _operand(name, accessor, zone_form.format(tz=first)) + f" * {rest}"
    assert result.parameters == ["Asia/Tokyo", 2, 4]


@pytest.mark.parametrize("name", list(DIALECTS))
def test_accessor_parentheses_are_not_doubled(name: str) -> None:
    """Parentheses written in the CEL source are kept, and none are added."""
    dialect = DIALECTS[name][0]
    month = DIALECTS[name][2]["getMonth"]
    assert month is not None
    assert convert("(ts.getMonth()) * 2 == 4", dialect=dialect) == (
        f"({month.format('ts')}) * 2 = 4"
    )


@pytest.mark.parametrize("name", list(DIALECTS))
def test_accessor_beside_a_comparison_has_no_parentheses(name: str) -> None:
    dialect = DIALECTS[name][0]
    month = DIALECTS[name][2]["getMonth"]
    assert month is not None
    assert convert("ts.getMonth() == 2", dialect=dialect) == f"{month.format('ts')} = 2"
