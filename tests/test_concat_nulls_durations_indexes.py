"""NULL lists in concatenations, lists of lists, duration accessors as totals,
JSON list indexes, NOT as a comparison operand, and Spark's filter() guard
(conformance suite v0.22.0)."""

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import UnsupportedDialectFeatureError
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
            FieldSchema(name="a", repeated=True, element_type="text"),
            FieldSchema(name="b", repeated=True, element_type="text"),
            FieldSchema(name="m", repeated=True, element_type="list<string>"),
            FieldSchema(name="flag", type="bool"),
            FieldSchema(name="active", type="bool"),
            FieldSchema(name="created_at", type="timestamp"),
            FieldSchema(name="updated_at", type="timestamp"),
        ]
    )
}


# ---- NULL lists in a concatenation ----


def test_postgres_concatenation_tests_each_list() -> None:
    assert convert('"x" in a + ["x"]', dialect=PostgresDialect(), schemas=_SCHEMAS) == (
        "'x' = ANY(CASE WHEN a IS NOT NULL THEN a || ARRAY['x'] END)"
    )


def test_postgres_nested_concatenation_is_guarded_once() -> None:
    assert convert('"x" in a + b + ["x"]', dialect=PostgresDialect(), schemas=_SCHEMAS) == (
        "'x' = ANY(CASE WHEN a IS NOT NULL AND b IS NOT NULL THEN a || b || ARRAY['x'] END)"
    )


def test_conditional_is_tested_per_branch() -> None:
    sql = convert(
        "size((flag ? a : b) + [\"x\"]) == 1", dialect=PostgresDialect(), schemas=_SCHEMAS
    )
    assert sql.startswith(
        "CARDINALITY(CASE WHEN CASE flag WHEN TRUE THEN a IS NOT NULL WHEN FALSE THEN "
        "b IS NOT NULL END THEN "
    )


def test_duckdb_guards_a_comprehension_operand_in_place() -> None:
    assert convert(
        'size(a.map(x, x + "!") + ["z"]) == 1', dialect=DuckDBDialect(), schemas=_SCHEMAS
    ) == (
        "array_length(CASE WHEN a IS NOT NULL THEN ARRAY(SELECT x || '!' FROM UNNEST(a) "
        "AS _t(x)) END || ['z']) = 1"
    )


def test_size_of_filter_over_concatenation_is_guarded() -> None:
    assert convert(
        'size((a + ["x"]).filter(x, x != "y")) == 1', dialect=MySQLDialect(), schemas=_SCHEMAS
    ).startswith("CASE WHEN a IS NOT NULL THEN COALESCE(JSON_LENGTH((SELECT ")


def test_bigquery_conditional_of_columns_tests_the_condition() -> None:
    assert convert(
        'size((flag ? a : b).filter(x, x != "y")) == 0',
        dialect=BigQueryDialect(),
        schemas=_SCHEMAS,
    ).startswith("CASE WHEN flag IS NOT NULL THEN ARRAY_LENGTH(ARRAY(SELECT x FROM UNNEST(CASE ")


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (PostgresDialect(), "CARDINALITY(a) = 0"),
        (MySQLDialect(), "JSON_LENGTH(a) = 0"),
        (SQLiteDialect(), "json_array_length(a) = 0"),
        (SparkDialect(), "array_size(a) = 0"),
    ],
)
def test_empty_literal_operand_is_left_out(dialect: object, want: str) -> None:
    assert convert("size(a + []) == 0", dialect=dialect, schemas=_SCHEMAS) == want  # type: ignore[arg-type]
    assert convert("size([] + a) == 0", dialect=dialect, schemas=_SCHEMAS) == want  # type: ignore[arg-type]


# ---- Lists of lists ----


def test_postgres_list_of_lists_by_element_type() -> None:
    assert convert("size(m) == 2", dialect=PostgresDialect(), schemas=_SCHEMAS) == (
        "COALESCE(ARRAY_LENGTH(m, 1), CARDINALITY(m)) = 2"
    )


@pytest.mark.parametrize(
    "cel", ["size(m) == 2", "size(a.map(x, [x, x])) == 2", "[[1], [2]].exists(l, l == [1])"]
)
def test_bigquery_has_no_list_of_lists(cel: str) -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert(cel, dialect=BigQueryDialect(), schemas=_SCHEMAS)


# ---- Duration accessors ----


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (PostgresDialect(), "TRUNC(EXTRACT(EPOCH FROM INTERVAL '90 MINUTE') / 60) = 90"),
        (DuckDBDialect(), "epoch_us(INTERVAL 90 MINUTE) // 60000000 = 90"),
        (
            BigQueryDialect(),
            "DIV(UNIX_MICROS(TIMESTAMP_MICROS(0) + INTERVAL 90 MINUTE), 60000000) = 90",
        ),
        (SparkDialect(), "unix_micros(timestamp_micros(0) + INTERVAL 90 MINUTE) div 60000000 = 90"),
    ],
)
def test_duration_accessor_is_a_total(dialect: object, want: str) -> None:
    assert convert('duration("90m").getMinutes() == 90', dialect=dialect) == want  # type: ignore[arg-type]


def test_timestamp_difference_accessor() -> None:
    cel = "(updated_at - created_at).getHours() == -747"
    assert convert(cel, dialect=SparkDialect(), schemas=_SCHEMAS) == (
        "unix_micros(timestamp_micros(0) + (updated_at - created_at)) div 3600000000 = -747"
    )
    assert convert(cel, dialect=PostgresDialect(), schemas=_SCHEMAS) == (
        "TRUNC(EXTRACT(EPOCH FROM updated_at - created_at) / 3600) = -747"
    )


def test_duration_accessor_in_arithmetic_is_one_term() -> None:
    assert convert(
        'duration("90m").getMinutes() * 2 == 180', dialect=SparkDialect()
    ) == "(unix_micros(timestamp_micros(0) + INTERVAL 90 MINUTE) div 60000000) * 2 = 180"


@pytest.mark.parametrize("dialect", [MySQLDialect(), SQLiteDialect(), OpenSearchDialect()])
def test_duration_accessor_needs_a_duration_value(dialect: object) -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert('duration("2h").getSeconds() == 7200', dialect=dialect)  # type: ignore[arg-type]


def test_timestamp_accessor_unchanged() -> None:
    assert convert("created_at.getHours() == 1", dialect=PostgresDialect(), schemas=_SCHEMAS) == (
        "EXTRACT(HOUR FROM created_at) = 1"
    )


# ---- JSON list index ----


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (PostgresDialect(), "CASE WHEN jsonb_typeof(doc->'labels') = 'array' THEN doc->'labels'->>0 END = 'x'"),
        (MySQLDialect(), "CASE WHEN JSON_TYPE(doc->'$.labels') = 'ARRAY' THEN doc->>'$.labels[0]' END = 'x'"),
        (SQLiteDialect(), "json_extract(doc, '$.labels[0]') = 'x'"),
        (DuckDBDialect(), "(doc->'labels'->>0) = 'x'"),
        (BigQueryDialect(), "JSON_VALUE(doc, '$.labels[0]') = 'x'"),
        (SparkDialect(), "get_json_object(doc, '$.labels[0]') = 'x'"),
    ],
)
def test_json_list_index_is_a_path_step(dialect: object, want: str) -> None:
    jv = {"doc": "list<string>"}
    assert convert('doc.labels[0] == "x"', dialect=dialect, json_variables=jv) == want  # type: ignore[arg-type]


def test_json_list_index_fails_on_opensearch() -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert(
            'doc.labels[0] == "x"', dialect=OpenSearchDialect(), json_variables={"doc": "list<string>"}
        )


# ---- NOT as a comparison operand ----


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (PostgresDialect(), "active = (NOT flag)"),
        (MySQLDialect(), "active = (NOT flag)"),
        (SparkDialect(), "active = (NOT flag)"),
        (OpenSearchDialect(), "active = (flag = false)"),
    ],
)
def test_negation_operand_is_parenthesized(dialect: object, want: str) -> None:
    assert convert("active == !flag", dialect=dialect, schemas=_SCHEMAS) == want  # type: ignore[arg-type]


# ---- Spark: filter() whose predicate can fail ----


def test_spark_filter_with_failure_test_is_guarded() -> None:
    jv = {"page": "string"}
    sql = convert(
        "size(a.filter(x, x != page.title)) == 0",
        dialect=SparkDialect(),
        schemas=_SCHEMAS,
        json_variables=jv,
    )
    test = "CASE WHEN get_json_object(page, '$.title') IS NOT NULL THEN NOT (x <=> " \
        "get_json_object(page, '$.title')) END"
    assert sql == (
        f"array_size(aggregate(a, CAST(array() AS ARRAY<STRING>), (__result__, x) -> CASE {test}"
        " WHEN TRUE THEN concat(__result__, array(x)) WHEN FALSE THEN __result__ END)) = 0"
    )


def test_spark_filter_guard_binds_parameters_in_order() -> None:
    result = convert_parameterized(
        'size(a.filter(x, x != b[0] + "!")) == 0', dialect=SparkDialect(), schemas=_SCHEMAS
    )
    assert result.sql.startswith(
        "array_size(aggregate(a, CAST(array() AS ARRAY<STRING>), (__result__, x) ->"
        " CASE CASE WHEN concat(get(b, 0), ?) IS NOT NULL"
    )
    # The test and the comparison, each written once.
    assert result.parameters == ["!", "!", 0]


def test_spark_filter_without_failure_test_is_unchanged() -> None:
    assert convert(
        'size(a.filter(x, x != "y")) == 0', dialect=SparkDialect(), schemas=_SCHEMAS
    ) == "array_size(filter(a, x -> NOT (x <=> 'y'))) = 0"
