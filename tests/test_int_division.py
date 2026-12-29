"""Integer division and modulo (conformance SPEC.md, "Integer division"), and
a JSON int in integer division and in timestamp() ("JSON numbers")."""

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import InvalidArgumentsError, UnsupportedDialectFeatureError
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
            FieldSchema(name="age", type="int"),
            FieldSchema(name="height", type="double"),
            FieldSchema(name="created_at", type="timestamp"),
        ]
    )
}
_JSON = {"m": "int"}


@pytest.mark.parametrize(
    ("dialect", "div", "mod"),
    [
        (PostgresDialect(), "(age - 40) / NULLIF(age - 30, 0)", "MOD(age - 40, NULLIF(age, 0))"),
        (MySQLDialect(), "(age - 40) DIV NULLIF(age - 30, 0)", "MOD(age - 40, NULLIF(age, 0))"),
        # SQLite's MOD() is a REAL, wrong above 2^53: % keeps two INTEGERs.
        (SQLiteDialect(), "(age - 40) / NULLIF(age - 30, 0)", "(age - 40) % NULLIF(age, 0)"),
        (DuckDBDialect(), "(age - 40) // NULLIF(age - 30, 0)", "MOD(age - 40, NULLIF(age, 0))"),
        (
            BigQueryDialect(),
            "DIV(age - 40, NULLIF(age - 30, 0))",
            "MOD(age - 40, NULLIF(age, 0))",
        ),
        (SparkDialect(), "(age - 40) div NULLIF(age - 30, 0)", "MOD(age - 40, NULLIF(age, 0))"),
        (OpenSearchDialect(), "(age - 40) / NULLIF(age - 30, 0)", "(age - 40) % NULLIF(age, 0)"),
    ],
)
def test_forms(dialect: object, div: str, mod: str) -> None:
    kw = {"dialect": dialect, "schemas": _SCHEMAS}
    assert convert("(age - 40) / (age - 30) == 1", **kw) == f"{div} = 1"  # type: ignore[arg-type]
    assert convert("(age - 40) % age == 1", **kw) == f"{mod} = 1"  # type: ignore[arg-type]


@pytest.mark.parametrize("cel", ["age / 0 == 1", "age % 0 == 1", "age / -0 == 1"])
def test_literal_zero_divisor_fails(cel: str) -> None:
    with pytest.raises(InvalidArgumentsError):
        convert(cel, dialect=PostgresDialect(), schemas=_SCHEMAS)
    with pytest.raises(InvalidArgumentsError):
        convert_parameterized(cel, dialect=PostgresDialect(), schemas=_SCHEMAS)


def test_literal_divisor_is_bound_without_nullif() -> None:
    result = convert_parameterized("age / -7 == 1", dialect=MySQLDialect(), schemas=_SCHEMAS)
    assert "NULLIF" not in result.sql
    assert result.sql.startswith("age DIV ")


def test_double_division_unchanged() -> None:
    assert (
        convert("height / 2.0 == 1.0", dialect=DuckDBDialect(), schemas=_SCHEMAS)
        == "height / 2.0 = 1.0"
    )


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (PostgresDialect(), "(CAST(m->>'k' AS BIGINT) - 4) / 2 = 1"),
        (BigQueryDialect(), "DIV(CAST(JSON_VALUE(m, '$.k') AS INT64) - 4, 2) = 1"),
        (OpenSearchDialect(), "((m.k) - 4) / 2 = 1"),
    ],
)
def test_json_int_cast_in_division(dialect: object, want: str) -> None:
    assert convert("(m.k - 4) / 2 == 1", dialect=dialect, json_variables=_JSON) == want  # type: ignore[arg-type]


def test_json_int_keeps_numeric_form_elsewhere() -> None:
    assert (
        convert("m.k * 2 == 2", dialect=PostgresDialect(), json_variables=_JSON)
        == "((m->>'k')::numeric) * 2 = 2"
    )


def test_json_int_in_timestamp() -> None:
    assert (
        convert("timestamp(m.k)", dialect=SparkDialect(), json_variables=_JSON)
        == "CAST(CAST(get_json_object(m, '$.k') AS BIGINT) AS TIMESTAMP)"
    )


def test_deep_division_chain_is_linear() -> None:
    # A long chain of divisions asks for the type of every level; memoized,
    # it stays fast.
    cel = "age" + " / 2" * 60 + " == 0"
    assert convert(cel, dialect=DuckDBDialect(), schemas=_SCHEMAS).endswith("// 2 = 0")


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (MySQLDialect(), "CAST(u->>'$.k' AS UNSIGNED) DIV 2 = 1"),
        (DuckDBDialect(), "CAST(u->>'k' AS UBIGINT) // 2 = 1"),
        # No unsigned type: NUMERIC, divided by DIV, which truncates
        # (conformance SPEC.md, "JSON uints").
        (PostgresDialect(), "DIV(CAST(u->>'k' AS NUMERIC), 2) = 1"),
        (BigQueryDialect(), "DIV(CAST(JSON_VALUE(u, '$.k') AS NUMERIC), 2) = 1"),
    ],
)
def test_json_uint_cast_to_unsigned_type(dialect: object, want: str) -> None:
    assert convert("u.k / 2u == 1u", dialect=dialect, json_variables={"u": "uint"}) == want  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (PostgresDialect(), "CAST(u->>'k' AS NUMERIC) = 9223372036854775809"),
        (MySQLDialect(), "CAST(u->>'$.k' AS UNSIGNED) = 9223372036854775809"),
        (DuckDBDialect(), "CAST(u->>'k' AS UBIGINT) = 9223372036854775809"),
        (
            BigQueryDialect(),
            "CAST(JSON_VALUE(u, '$.k') AS NUMERIC) = NUMERIC '9223372036854775809'",
        ),
        (
            SparkDialect(),
            "CAST(get_json_object(u, '$.k') AS DECIMAL(20, 0)) = 9223372036854775809",
        ),
    ],
)
def test_json_uint_is_exact_wherever_it_is(dialect: object, want: str) -> None:
    cel = "u.k == 9223372036854775809u"
    assert convert(cel, dialect=dialect, json_variables={"u": "uint"}) == want  # type: ignore[arg-type]


@pytest.mark.parametrize("dialect", [SQLiteDialect(), OpenSearchDialect()])
def test_json_uint_fails_without_an_exact_type(dialect: object) -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert("u.k == 1u", dialect=dialect, json_variables={"u": "uint"})  # type: ignore[arg-type]


def test_json_uint_division_fails_on_spark() -> None:
    # div of a DECIMAL is a BIGINT, which wraps around above 2^63 - 1.
    with pytest.raises(UnsupportedDialectFeatureError):
        convert("u.k / 2u == 1u", dialect=SparkDialect(), json_variables={"u": "uint"})
    assert convert(
        "u.k % 10u == 5u", dialect=SparkDialect(), json_variables={"u": "uint"}
    ) == "MOD(CAST(get_json_object(u, '$.k') AS DECIMAL(20, 0)), 10) = 5"


def test_json_uint_unsigned_in_modulo_and_timestamp() -> None:
    kw = {"dialect": MySQLDialect(), "json_variables": {"u": "uint"}}
    assert convert("u.k % 3u == 2u", **kw) == "MOD(CAST(u->>'$.k' AS UNSIGNED), 3) = 2"  # type: ignore[arg-type]
    assert convert("timestamp(u.k)", **kw) == (  # type: ignore[arg-type]
        "TIMESTAMP '1970-01-01 00:00:00' + INTERVAL CAST(u->>'$.k' AS UNSIGNED) SECOND"
    )


def test_json_int_stays_signed() -> None:
    assert (
        convert("m.k / 2 == 1", dialect=MySQLDialect(), json_variables=_JSON)
        == "CAST(m->>'$.k' AS SIGNED) DIV 2 = 1"
    )


# An accessor of more than one term keeps its parentheses as an operand of
# integer / on every dialect: (m - 1) / 2, never m - 1 / 2 (which is m for
# m > 0, so June gives 5 where CEL gives 2).
@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (MySQLDialect(), "(EXTRACT(MONTH FROM created_at) - 1) DIV 2 = 2"),
        (SQLiteDialect(), "(CAST(strftime('%m', created_at) AS INTEGER) - 1) / 2 = 2"),
        (DuckDBDialect(), "(EXTRACT(MONTH FROM created_at) - 1) // 2 = 2"),
        (BigQueryDialect(), "DIV(EXTRACT(MONTH FROM created_at) - 1, 2) = 2"),
        (SparkDialect(), "(EXTRACT(MONTH FROM created_at) - 1) div 2 = 2"),
        (OpenSearchDialect(), "(EXTRACT(MONTH FROM created_at) - 1) / 2 = 2"),
        (PostgresDialect(), "CAST(EXTRACT(MONTH FROM created_at) - 1 AS BIGINT) / 2 = 2"),
    ],
)
def test_compound_accessor_grouped_in_division(dialect: object, want: str) -> None:
    assert convert("created_at.getMonth() / 2 == 2", dialect=dialect) == want  # type: ignore[arg-type]


# PostgreSQL's EXTRACT is numeric, so an accessor in an operand of integer /
# is cast to BIGINT at any depth of its arithmetic, and the division truncates.
@pytest.mark.parametrize(
    ("cel", "want"),
    [
        (
            "created_at.getFullYear() / 100 == 20",
            "CAST(EXTRACT(YEAR FROM created_at) AS BIGINT) / 100 = 20",
        ),
        (
            "(created_at.getFullYear() - 2000) / 7 == 3",
            "(CAST(EXTRACT(YEAR FROM created_at) AS BIGINT) - 2000) / 7 = 3",
        ),
        (
            "7 / created_at.getSeconds() == 1",
            "7 / NULLIF(CAST(FLOOR(EXTRACT(SECOND FROM created_at)) AS BIGINT), 0) = 1",
        ),
        (
            "created_at.getMilliseconds() / 100 == 1",
            "CAST(FLOOR(EXTRACT(MILLISECONDS FROM created_at)) % 1000 AS BIGINT) / 100 = 1",
        ),
        (
            '(age > 1 ? created_at.getMonth("UTC") : 1) / 2 == 1',
            "(CASE age > 1 WHEN TRUE THEN CAST(EXTRACT(MONTH FROM created_at AT TIME ZONE "
            "'UTC') - 1 AS BIGINT) WHEN FALSE THEN 1 END) / 2 = 1",
        ),
        (
            "-created_at.getFullYear() / 100 == -20",
            "-CAST(EXTRACT(YEAR FROM created_at) AS BIGINT) / 100 = -20",
        ),
    ],
)
def test_postgres_accessor_cast_in_division(cel: str, want: str) -> None:
    assert convert(cel, dialect=PostgresDialect(), schemas=_SCHEMAS) == want


def test_postgres_accessor_not_cast_outside_division() -> None:
    kw = {"dialect": PostgresDialect(), "schemas": _SCHEMAS}
    assert convert("created_at.getFullYear() * 2 == 4048", **kw) == (  # type: ignore[arg-type]
        "EXTRACT(YEAR FROM created_at) * 2 = 4048"
    )
    assert convert("created_at.getFullYear() % 100 == 24", **kw) == (  # type: ignore[arg-type]
        "MOD(EXTRACT(YEAR FROM created_at), 100) = 24"
    )


@pytest.mark.parametrize(
    "dialect", [MySQLDialect(), SQLiteDialect(), DuckDBDialect(), BigQueryDialect()]
)
def test_integer_accessor_not_cast(dialect: object) -> None:
    sql = convert("created_at.getFullYear() / 100 == 20", dialect=dialect)  # type: ignore[arg-type]
    assert "BIGINT" not in sql and "INT64" not in sql
