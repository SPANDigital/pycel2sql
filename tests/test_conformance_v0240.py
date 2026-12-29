"""Conformance suite v0.24.0: shadowing and names, JSON nulls and lists,
string column types, and parentheses outside the depth limit."""

from __future__ import annotations

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import MaxDepthExceededError, UnsupportedDialectFeatureError
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

# ---- Columns of the text family ----


@pytest.mark.parametrize(
    "declared",
    [
        "string", "text", "TEXT", "varchar", "VARCHAR(255)", "char", "CHAR(1)",
        "character", "character varying", "Character  Varying(40)", "bpchar",
        "tinytext", "mediumtext", "longtext", "keyword",
    ],
)
def test_text_family_column_is_a_string_operand(declared: str) -> None:
    schemas = {
        "t": Schema([FieldSchema(name="a", type=declared), FieldSchema(name="b", type="text")])
    }
    assert convert('t.a + t.b == "x"', schemas=schemas) == "t.a || t.b = 'x'"


@pytest.mark.parametrize("declared", ["", "bigint", "integer"])
def test_other_column_is_not_a_string_operand(declared: str) -> None:
    schemas = {
        "t": Schema([FieldSchema(name="a", type=declared), FieldSchema(name="b", type=declared)])
    }
    assert "||" not in convert("t.a + t.b == 2", schemas=schemas)


def test_bigint_element_type_is_int() -> None:
    schemas = {
        "t": Schema(
            [
                FieldSchema(
                    name="codes", type="jsonb", is_json=True, is_jsonb=True, repeated=True,
                    element_type="BIGINT",
                )
            ]
        )
    }
    assert convert("size(t.codes + [1]) == 3", dialect=DuckDBDialect(), schemas=schemas) == (
        "array_length(CAST(t.codes AS BIGINT[]) || [1]) = 3"
    )


# ---- Parentheses do not count toward depth ----


@pytest.mark.parametrize("n", [101, 120, 150])
def test_redundant_parentheses_convert(n: int) -> None:
    assert convert("(" * n + "age" + ")" * n + " > 1") == "age > 1"


def test_parentheses_beyond_150_are_refused_before_parsing() -> None:
    with pytest.raises(MaxDepthExceededError):
        convert("(" * 151 + "age" + ")" * 151 + " > 1")


def test_parentheses_do_not_count_under_a_low_limit() -> None:
    assert convert("(" * 50 + "age" + ")" * 50 + " > 1", max_depth=5) == "age > 1"


# ---- PostgreSQL column names for a loop variable that hides a name ----

_JSON = {"doc": "list<string>", "labels": "dyn"}


def test_loop_variable_named_like_a_declared_unused_variable() -> None:
    cel = 'doc.labels.exists(age, age == "x")'
    want = (
        "EXISTS (SELECT 1 FROM jsonb_array_elements_text(doc->'labels') AS age(age)"
        " WHERE age = 'x')"
    )
    assert convert(cel, dialect=PostgresDialect(), json_variables=_JSON, variables=["age"]) == want
    assert convert_parameterized(
        cel, dialect=PostgresDialect(), json_variables=_JSON, variables=["age"]
    ).sql == want.replace("'x'", "$1")
    # Undeclared and unused: no column name.
    assert "AS age WHERE" in convert(cel, dialect=PostgresDialect(), json_variables=_JSON)


def test_loop_variable_named_like_a_schema_column() -> None:
    schemas = {"people": Schema([FieldSchema(name="age", type="bigint")])}
    assert "AS age(age)" in convert(
        'doc.labels.exists(age, age == "x")',
        dialect=PostgresDialect(), json_variables=_JSON, schemas=schemas,
    )


def test_loop_variable_named_like_a_variable_used_outside() -> None:
    assert "AS name(name)" in convert(
        'doc.labels.exists(name, name == "x") && name == "Alice"',
        dialect=PostgresDialect(), json_variables=_JSON,
    )


def test_loop_variable_named_like_an_outer_loop_variable() -> None:
    sql = convert(
        '["a"].exists(x, ["b"].exists(x, labels.exists(x, x == "z")))',
        dialect=PostgresDialect(), json_variables=_JSON,
    )
    assert "jsonb_array_elements_text(labels) AS x(x)" in sql
    assert convert(
        '["a"].exists(x, x == "a") && labels.exists(x, x == "z")',
        dialect=PostgresDialect(), json_variables=_JSON,
    ).endswith("jsonb_array_elements_text(labels) AS x WHERE x = 'z')")


# ---- The Spark filter() accumulator name ----

_ROWS = {
    "p": Schema(
        [
            FieldSchema(
                name="tags", type="jsonb", is_json=True, is_jsonb=True, repeated=True,
                element_type="text",
            ),
            FieldSchema(name="__result__", type="text", repeated=True, element_type="text"),
            FieldSchema(name="__result_1__", type="text", repeated=True, element_type="text"),
        ]
    )
}


def test_accumulator_skips_taken_names() -> None:
    sql = convert(
        "size(p.tags.filter(t, t != p.__result__[0] && t != p.__result_1__[0])) == 1",
        dialect=SparkDialect(), schemas=_ROWS,
    )
    assert "(__result_2__, t) ->" in sql
    assert "concat(__result_2__, array(t))" in sql


def test_accumulator_is_result_when_free() -> None:
    sql = convert(
        "size(p.tags.filter(t, t != p.tags[0])) == 1", dialect=SparkDialect(), schemas=_ROWS
    )
    assert "(__result__, t) ->" in sql


def test_accumulator_skips_a_column_alias() -> None:
    schemas = {
        **_ROWS,
        "q": Schema([FieldSchema(name="other", type="text", repeated=True, element_type="text")]),
    }
    sql = convert(
        "size(p.tags.filter(t, t != other[0])) == 1",
        dialect=SparkDialect(), schemas=schemas, column_aliases={"other": "__result__"},
    )
    assert "(__result_1__, t) ->" in sql, sql


def test_spark_filter_start_of_a_dyn_list() -> None:
    sql = convert(
        "size(labels.filter(x, x != page.title)) == 1",
        dialect=SparkDialect(), json_variables={"labels": "dyn", "page": "string"},
    )
    assert "slice(from_json(labels, 'ARRAY<STRING>'), 1, 0)" in sql


# ---- JSON lists ----

_UNTYPED = {
    "t": Schema(
        [FieldSchema(name="keywords", type="jsonb", is_json=True, is_jsonb=True, repeated=True)]
    )
}


@pytest.mark.parametrize(
    "dialect", [PostgresDialect(), DuckDBDialect(), BigQueryDialect(), SparkDialect()]
)
def test_untyped_repeated_json_column_concatenation_is_refused(dialect) -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert('size(t.keywords + ["x"]) == 1', dialect=dialect, schemas=_UNTYPED)


def test_mysql_joins_an_untyped_repeated_json_column() -> None:
    assert convert(
        'size(t.keywords + ["x"]) == 1', dialect=MySQLDialect(), schemas=_UNTYPED
    ) == "JSON_LENGTH(JSON_MERGE_PRESERVE(t.keywords, JSON_ARRAY('x'))) = 1"


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (
            PostgresDialect(),
            "CASE WHEN jsonb_typeof(slots->0) = 'null' THEN TRUE ELSE slots->>0 != 'x' END",
        ),
        (
            MySQLDialect(),
            "CASE WHEN JSON_TYPE(slots->'$[0]') = 'NULL' THEN TRUE"
            " ELSE slots->>'$[0]' != 'x' END",
        ),
        (
            SQLiteDialect(),
            "CASE WHEN json_type(slots, '$[0]') = 'null' THEN TRUE"
            " ELSE json_extract(slots, '$[0]') != 'x' END",
        ),
        (
            DuckDBDialect(),
            "CASE WHEN json_type(slots->0) = 'NULL' THEN TRUE ELSE (slots->>0) != 'x' END",
        ),
        (
            BigQueryDialect(),
            "CASE WHEN JSON_TYPE(JSON_QUERY(slots, '$[0]')) = 'null' THEN TRUE"
            " ELSE JSON_VALUE(slots, '$[0]') != 'x' END",
        ),
        (
            SparkDialect(),
            "CASE WHEN is_variant_null(variant_get(parse_json(slots), '$[0]')) THEN TRUE"
            " ELSE get_json_object(slots, '$[0]') != 'x' END",
        ),
    ],
)
def test_json_null_element_of_a_dyn_list(dialect, want: str) -> None:
    assert convert('slots[0] != "x"', dialect=dialect, json_variables={"slots": "dyn"}) == want


def test_all_over_map_of_a_null_list_is_guarded() -> None:
    assert convert(
        'labels.map(x, x).all(y, y == "x")',
        dialect=PostgresDialect(), json_variables={"labels": "dyn"},
    ) == (
        "CASE WHEN labels IS NOT NULL THEN NOT EXISTS (SELECT 1 FROM UNNEST(ARRAY(SELECT x FROM"
        " jsonb_array_elements_text(labels) AS x)) AS y WHERE NOT (y IS NOT DISTINCT FROM 'x'))"
        " END"
    )
