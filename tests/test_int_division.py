"""Integer division and modulo (conformance SPEC.md, "Integer division"), and
a JSON int in integer division and in timestamp() ("JSON numbers")."""

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import InvalidArgumentsError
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
        (SQLiteDialect(), "(age - 40) / NULLIF(age - 30, 0)", "MOD(age - 40, NULLIF(age, 0))"),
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
        # No unsigned type: the integer type, as before.
        (PostgresDialect(), "CAST(u->>'k' AS BIGINT) / 2 = 1"),
        (BigQueryDialect(), "DIV(CAST(JSON_VALUE(u, '$.k') AS INT64), 2) = 1"),
    ],
)
def test_json_uint_cast_to_unsigned_type(dialect: object, want: str) -> None:
    assert convert("u.k / 2u == 1u", dialect=dialect, json_variables={"u": "uint"}) == want  # type: ignore[arg-type]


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

