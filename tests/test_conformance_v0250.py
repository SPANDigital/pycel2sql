"""Conformance suite v0.25.0: JSON null with two values that can be null and
beside an operand that may fail, names compared without regard to case, the
variables option without names, and ``FieldSchema.type`` without a default
type."""

from __future__ import annotations

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import UnsupportedDialectFeatureError
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

_SCHEMAS = {
    "t": Schema(
        [
            FieldSchema(name="a", type="text"),
            FieldSchema(name="n", type="bigint"),
            FieldSchema(name="j", type="jsonb", is_json=True, is_jsonb=True),
            FieldSchema(name="tags", type="text", repeated=True),
        ]
    )
}

# ---- Two values that can be null ----

_PG_NULL_K = "jsonb_typeof(t.j->'k') = 'null'"
_PG_NULL_M = "jsonb_typeof(t.j->'m') = 'null'"


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        (
            "t.j.k == t.j.m",
            f"CASE WHEN {_PG_NULL_K} OR {_PG_NULL_M} THEN {_PG_NULL_K} AND {_PG_NULL_M}"
            " ELSE t.j->>'k' = t.j->>'m' END",
        ),
        (
            "t.j.k != t.j.m",
            f"CASE WHEN {_PG_NULL_K} OR {_PG_NULL_M} THEN NOT ({_PG_NULL_K} AND {_PG_NULL_M})"
            " ELSE t.j->>'k' != t.j->>'m' END",
        ),
        # A column: its NULL is CEL's null, and it is never missing.
        (
            "t.a == t.j.k",
            f"CASE WHEN t.a IS NULL OR {_PG_NULL_K} THEN t.a IS NULL AND {_PG_NULL_K}"
            " ELSE t.a = t.j->>'k' END",
        ),
        # Several keys deep, under a !.
        (
            "!(t.j.s.c == t.a)",
            "NOT (CASE WHEN jsonb_typeof(t.j->'s'->'c') = 'null' OR t.a IS NULL THEN"
            " jsonb_typeof(t.j->'s'->'c') = 'null' AND t.a IS NULL ELSE"
            " t.j->'s'->>'c' = t.a END)",
        ),
    ],
)
def test_two_values_postgresql(cel: str, want: str) -> None:
    assert convert(cel, dialect=PostgresDialect(), schemas=_SCHEMAS) == want


def test_two_values_spark_tests_missing_as_null() -> None:
    # schema_of_variant() is NULL for a missing key, where is_variant_null()
    # is false.
    null_k = "schema_of_variant(variant_get(parse_json(t.j), '$.k')) = 'VOID'"
    assert convert("t.j.k == t.a", dialect=SparkDialect(), schemas=_SCHEMAS) == (
        f"CASE WHEN {null_k} OR t.a IS NULL THEN {null_k} AND t.a IS NULL"
        " ELSE get_json_object(t.j, '$.k') = t.a END"
    )


def test_two_values_element_of_scalar_list_on_spark() -> None:
    # An element beside a dyn value takes the two-values form, not <=>.
    null_k = "schema_of_variant(variant_get(parse_json(t.j), '$.k')) = 'VOID'"
    assert convert(
        "!t.tags.exists(x, x == t.j.k)", dialect=SparkDialect(), schemas=_SCHEMAS
    ) == (
        f"NOT exists(t.tags, x -> CASE WHEN x IS NULL OR {null_k} THEN x IS NULL AND"
        f" {null_k} ELSE x = get_json_object(t.j, '$.k') END)"
    )


def test_two_values_index_on_spark() -> None:
    sql = convert(
        "slots[0] == slots[1]", dialect=SparkDialect(), json_variables={"slots": "dyn"}
    )
    assert "schema_of_variant(variant_get(parse_json(slots), '$[0]')) = 'VOID'" in sql
    assert "is_variant_null" not in sql


def test_two_values_parameterized_binds_nothing_new() -> None:
    result = convert_parameterized("t.j.k == t.a", dialect=SQLiteDialect(), schemas=_SCHEMAS)
    assert result.parameters == []
    assert result.sql.startswith("CASE WHEN json_type(t.j, '$.k') = 'null' OR t.a IS NULL")


def test_two_values_opensearch_refuses_at_the_top() -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert("t.j.k == t.j.m", dialect=OpenSearchDialect(), schemas=_SCHEMAS)


# ---- Beside an operand that may fail ----


def test_operand_that_may_fail_is_required_present() -> None:
    assert convert(
        "t.j.k != t.n + 1", dialect=PostgresDialect(), schemas=_SCHEMAS
    ) == (
        f"CASE WHEN {_PG_NULL_K} AND t.n + 1 IS NOT NULL THEN TRUE"
        " ELSE (t.j->>'k')::numeric != t.n + 1 END"
    )


def test_operand_that_may_fail_parenthesized_on_duckdb() -> None:
    sql = convert(
        "slots[0] != page.title",
        dialect=DuckDBDialect(),
        json_variables={"slots": "dyn", "page": "string"},
    )
    assert "AND (page->>'title') IS NOT NULL THEN TRUE" in sql


def test_constant_keeps_its_form() -> None:
    assert convert('t.j.k != "x"', dialect=PostgresDialect(), schemas=_SCHEMAS) == (
        f"CASE WHEN {_PG_NULL_K} THEN TRUE ELSE t.j->>'k' != 'x' END"
    )


# ---- Names compared without regard to case ----

_DYN = {"doc": "dyn", "labels": "dyn"}


def test_postgres_alias_outer_iteration_variable_in_other_case() -> None:
    assert "AS x(x)" in convert(
        '["o"].exists(X, labels.exists(x, x == "z"))',
        dialect=PostgresDialect(), json_variables=_DYN,
    )


def test_postgres_alias_variable_in_other_case() -> None:
    assert "AS AGE(AGE)" in convert(
        'labels.exists(AGE, AGE == "x")',
        dialect=PostgresDialect(), json_variables=_DYN, variables=["labels", "age"],
    )


def test_postgres_alias_not_hiding_anything() -> None:
    assert "AS y WHERE" in convert(
        'labels.exists(y, y == "x")',
        dialect=PostgresDialect(), json_variables=_DYN, variables=["labels", "age"],
    )


def test_spark_accumulator_iteration_variable_in_other_case() -> None:
    sql = convert(
        "size(tags.filter(__RESULT__, __RESULT__ != page.title)) == 1",
        dialect=SparkDialect(),
        schemas={"t": Schema([FieldSchema(name="tags", type="text", repeated=True)])},
        json_variables={"page": "string"},
    )
    assert "(__result_1__, __RESULT__) ->" in sql


def test_spark_accumulator_column_in_other_case() -> None:
    sql = convert(
        "size(tags.filter(t, t != __Result__[0])) == 1",
        dialect=SparkDialect(),
        schemas={
            "t": Schema(
                [
                    FieldSchema(name="tags", type="text", repeated=True),
                    FieldSchema(name="__Result__", type="text", repeated=True),
                ]
            )
        },
    )
    assert "(__result_1__, t) ->" in sql


def test_cel_scoping_stays_case_sensitive() -> None:
    # X and x are two variables in CEL. Both read inside the inner
    # comprehension, the inner one gets the first free generated name
    # (v0.26.0, "Two names that differ only in case, both read").
    sql = convert(
        '["o"].exists(X, labels.exists(x, x == X))',
        dialect=PostgresDialect(), json_variables=_DYN,
    )
    assert "AS x_1 WHERE x_1 IS NOT DISTINCT FROM X" in sql


# ---- The variables option without names (SPEC.md, "Variable names") ----


def test_without_variables_only_the_expressions_names_are_taken() -> None:
    schemas = {"people": Schema([FieldSchema(name="age", type="bigint")])}
    # age is a schema column the expression does not use: not taken.
    assert "AS age WHERE" in convert(
        'labels.exists(age, age == "x")',
        dialect=PostgresDialect(), json_variables=_DYN, schemas=schemas,
    )
    # Nor is an unused JSON variable.
    assert "AS doc WHERE" in convert(
        'labels.exists(doc, doc == "x")', dialect=PostgresDialect(), json_variables=_DYN,
    )
    # A variable the expression uses is, in any case.
    assert "AS AGE(AGE)" in convert(
        'labels.exists(AGE, AGE == "x") || age > 1',
        dialect=PostgresDialect(), json_variables=_DYN, schemas=schemas,
    )
    # So is a column of a table the expression reads.
    assert "AS AGE(AGE)" in convert(
        'labels.exists(AGE, AGE == "x") || people.age > 1',
        dialect=PostgresDialect(), json_variables=_DYN, schemas=schemas,
    )
    # And an enclosing iteration variable.
    assert "AS q(q)" in convert(
        '["o"].exists(q, labels.exists(q, q == "z"))',
        dialect=PostgresDialect(), json_variables=_DYN, schemas=schemas,
    )


def test_with_variables_every_name_is_taken() -> None:
    schemas = {"people": Schema([FieldSchema(name="age", type="bigint")])}
    assert "AS age(age)" in convert(
        'labels.exists(age, age == "x")',
        dialect=PostgresDialect(), json_variables=_DYN, schemas=schemas,
        variables=["labels"],
    )
    assert "AS Name(Name)" in convert(
        'labels.exists(Name, Name == "x")',
        dialect=PostgresDialect(), json_variables=_DYN, variables=["labels", "name"],
    )
