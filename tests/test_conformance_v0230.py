"""Conformance suite v0.23.0: limits, concatenations, MySQL text indexes, and
the addition-or-concatenation inference (with the review items deferred from
PR #73)."""

from __future__ import annotations

import threading

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import (
    MaxDepthExceededError,
    MaxOutputLengthExceededError,
    UnsupportedDialectFeatureError,
)
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

_DIALECTS = [
    PostgresDialect,
    MySQLDialect,
    SQLiteDialect,
    DuckDBDialect,
    BigQueryDialect,
    SparkDialect,
    OpenSearchDialect,
]

_SCHEMAS = {
    "people": Schema(
        [
            FieldSchema(name="name", type="string"),
            FieldSchema(name="age", type="int"),
            FieldSchema(name="adult", type="bool"),
            FieldSchema(
                name="string_list", type="list<string>", repeated=True, element_type="string"
            ),
            FieldSchema(name="tags", type="list<string>", repeated=True, element_type="string"),
        ]
    )
}


def _nested_sum(n: int) -> str:
    e = "age"
    for _ in range(n):
        e = f"({e} + 1)"
    return f"{e} > 0"


def _nested_conditional(n: int) -> str:
    e = "age"
    for i in range(n):
        e = f"(age > {i} ? {e} : 0)"
    return f"{e} > 0"


# ---- Limits: depth 100, 50,000 characters of SQL ----


@pytest.mark.parametrize("dialect", _DIALECTS)
def test_forty_deep_converts(dialect: type) -> None:
    assert convert(_nested_sum(40), dialect=dialect(), schemas=_SCHEMAS) == (
        "age" + " + 1" * 40 + " > 0"
    )
    sql = convert(_nested_conditional(40), dialect=dialect(), schemas=_SCHEMAS)
    # A branch that is a conditional is written as it stands.
    assert "THEN (CASE" not in sql


@pytest.mark.parametrize("dialect", _DIALECTS)
@pytest.mark.parametrize("build", [_nested_sum, _nested_conditional])
def test_two_hundred_deep_is_limit_exceeded(dialect: type, build) -> None:
    with pytest.raises(MaxDepthExceededError):
        convert(build(200), dialect=dialect(), schemas=_SCHEMAS)
    with pytest.raises(MaxDepthExceededError):
        convert_parameterized(build(200), dialect=dialect(), schemas=_SCHEMAS)


def test_depth_without_brackets_is_limit_exceeded() -> None:
    # A chain nests deep with no bracket to count before the parse.
    with pytest.raises(MaxDepthExceededError):
        convert("a" + ".b" * 300 + ' == "x"', json_variables={"a": "dyn"})
    with pytest.raises(MaxDepthExceededError):
        convert("!" * 300 + "adult")


def test_parentheses() -> None:
    assert convert("(" * 40 + "age" + ")" * 40 + " > 0") == "age > 0"
    with pytest.raises(MaxDepthExceededError):
        convert("(" * 500 + "age" + ")" * 500 + " > 0")
    # Brackets inside a string literal are not counted.
    assert convert('name == "' + "(" * 300 + '"').startswith("name = '((")


def test_max_depth_is_the_callers() -> None:
    assert convert(_nested_sum(150), max_depth=400).startswith("age + 1")
    with pytest.raises(MaxDepthExceededError):
        convert(_nested_sum(10), max_depth=10)


def test_output_length_counts_the_last_term() -> None:
    cel = 'name == "' + "a" * 70_000 + '"'
    with pytest.raises(MaxOutputLengthExceededError):
        convert(cel)
    with pytest.raises(MaxOutputLengthExceededError):
        convert_parameterized(cel)
    assert convert('name == "' + "a" * 100 + '"', max_output_length=200).endswith("'")


def test_deep_input_runs_on_a_small_stack() -> None:
    # Python frames take C stack in some calls: a thread of 2 MiB converts
    # the deepest allowed input, and refuses deeper input without a crash.
    results: list[str] = []

    def run() -> None:
        for cel in (
            _nested_sum(48),
            _nested_conditional(48),
            "age" + " + 1" * 97 + " > 0",
            _nested_sum(200),
            "(" * 500 + "age" + ")" * 500 + " > 0",
            "a" + ".b" * 3000 + ' == "x"',
        ):
            try:
                convert(cel, schemas=_SCHEMAS, json_variables={"a": "dyn"})
                results.append("ok")
            except MaxDepthExceededError:
                results.append("limit")

    old = threading.stack_size(2 * 1024 * 1024)
    try:
        thread = threading.Thread(target=run)
        thread.start()
        thread.join()
    finally:
        threading.stack_size(old)
    assert results == ["ok", "ok", "ok", "limit", "limit", "limit"]


def test_opensearch_refuses_membership_in_a_conditional_list() -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert('"a" in (adult ? string_list : tags)', dialect=OpenSearchDialect(),
                schemas=_SCHEMAS)


# ---- Concatenations ----


def test_postgresql_empty_branch_is_untyped_literal() -> None:
    assert convert(
        '"a" in (adult ? [] : tags)', dialect=PostgresDialect(), schemas=_SCHEMAS
    ) == "'a' = ANY((CASE adult WHEN TRUE THEN '{}' WHEN FALSE THEN tags END))"


def test_bigquery_guards_membership_in_a_concatenation() -> None:
    assert convert(
        '!("dev" in (adult ? string_list : tags) + ["x"])',
        dialect=BigQueryDialect(),
        schemas=_SCHEMAS,
    ) == (
        "NOT (CASE WHEN CASE adult WHEN TRUE THEN string_list IS NOT NULL WHEN FALSE THEN"
        " tags IS NOT NULL END THEN 'dev' IN UNNEST((CASE adult WHEN TRUE THEN string_list"
        " WHEN FALSE THEN tags END) || ['x']) END)"
    )


# ---- MySQL: an element of a list of strings is text ----


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        ('string_list[0] == "a"', "string_list->>'$[0]' = 'a'"),
        (
            '["a", "b"][size(tags)] + name == "b"',
            "CONCAT(JSON_UNQUOTE(JSON_EXTRACT(JSON_ARRAY('a', 'b'),"
            " CONCAT('$[', JSON_LENGTH(tags), ']'))), name) = 'b'",
        ),
        # Only the last index of a list of lists is unquoted.
        (
            '[["a"]][0][0] + name == "a"',
            "CONCAT(JSON_UNQUOTE(JSON_EXTRACT(JSON_EXTRACT(JSON_ARRAY(JSON_ARRAY('a')),"
            " '$[0]'), '$[0]')), name) = 'a'",
        ),
        # A list of ints keeps JSON_EXTRACT.
        ("[1, 2][0] + age == 1", "JSON_EXTRACT(JSON_ARRAY(1, 2), '$[0]') + age = 1"),
    ],
)
def test_mysql_text_index(cel: str, want: str) -> None:
    assert convert(cel, dialect=MySQLDialect(), schemas=_SCHEMAS) == want


# ---- Addition or concatenation, from CEL types (bare identifiers) ----


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (PostgresDialect, "(ARRAY[ARRAY['a']])[1][1] || y = 'a'"),
        (DuckDBDialect, "[['a']][1][1] || y = 'a'"),
        (SparkDialect, "concat(get(get(array(array('a')), 0), 0), y) = 'a'"),
    ],
)
def test_index_of_index_of_strings_is_concatenation(dialect: type, want: str) -> None:
    # The element type follows the nested indexes.
    assert convert('[["a"]][0][0] + y == "a"', dialect=dialect()) == want


def test_iteration_variable_shadows_json_variable_in_map_body() -> None:
    # x is a JSON variable of strings, but inside map() it is the element:
    # x.score is not a string, so + is addition.
    jv = {"x": "string"}
    assert convert("items.map(x, x.score)[0] + y == 1", json_variables=jv) == (
        "(ARRAY(SELECT x.score FROM UNNEST(items) AS x))[1] + y = 1"
    )
    # Outside the comprehension x is the JSON variable again.
    assert convert('x.score + y == "a"', json_variables=jv) == "x->>'score' || y = 'a'"


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        (
            'doc.labels.filter(x, x != "")[0] + y == "a"',
            "(ARRAY(SELECT x FROM jsonb_array_elements_text(doc->'labels') AS x"
            " WHERE x IS DISTINCT FROM ''))[1] || y = 'a'",
        ),
        (
            'doc.labels.map(x, x)[0] + y == "a"',
            "(ARRAY(SELECT x FROM jsonb_array_elements_text(doc->'labels') AS x))[1]"
            " || y = 'a'",
        ),
    ],
)
def test_json_list_of_strings_keeps_its_element_type(cel: str, want: str) -> None:
    assert convert(cel, json_variables={"doc": "list<string>"}) == want


def test_string_column_is_a_string_operand() -> None:
    assert convert("name + name == \"aa\"", schemas=_SCHEMAS) == "name || name = 'aa'"
    assert convert("age + age == 2", schemas=_SCHEMAS) == "age + age = 2"


def test_inference_is_linear() -> None:
    # Each node is read once by the inference however many sums it is in:
    # the memo holds one entry per node, not one per level and node.
    from celpy.celparser import CELParser

    from pycel2sql._converter import Converter

    for n in (20, 80):
        cel = "age" + " + 1" * n + " > 0"
        converter = Converter(PostgresDialect(), schemas=_SCHEMAS)
        converter.convert(CELParser().parse(cel))
        nodes = sum(1 for _ in CELParser().parse(cel).iter_subtrees())
        assert len(converter._string_memo) <= nodes
