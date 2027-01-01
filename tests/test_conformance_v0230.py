"""Conformance suite v0.23.0: limits, concatenations, MySQL text indexes, and
the addition-or-concatenation inference (with the review items deferred from
PR #73)."""

from __future__ import annotations

import threading
from collections.abc import Callable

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
def test_two_hundred_deep_is_limit_exceeded(dialect: type, build: Callable[[int], str]) -> None:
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
    # Guarded below a NOT by the conditions only: a BigQuery list column is
    # never NULL, and gets no NULL test (v0.23.1).
    assert convert(
        '!("dev" in (adult ? string_list : tags) + ["x"])',
        dialect=BigQueryDialect(),
        schemas=_SCHEMAS,
    ) == (
        "NOT (CASE WHEN adult IS NOT NULL THEN 'dev' IN UNNEST((CASE adult WHEN TRUE"
        " THEN string_list WHEN FALSE THEN tags END) || ['x']) END)"
    )
    # A list read from a JSON key is tested.
    assert convert(
        '!("y" in doc.labels + ["z"])',
        dialect=BigQueryDialect(),
        json_variables={"doc": "list<string>"},
    ).startswith("NOT (CASE WHEN JSON_QUERY(doc, '$.labels') IS NOT NULL THEN")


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


# ---- JSON lists (conformance SPEC.md, "JSON lists") ----

_JSON_VARS = {
    "labels": "dyn",
    "ranks": "dyn",
    "doc": "list<string>",
    "page": "string",
    "nums_doc": "list<int>",
    "reals_doc": "list<double>",
}


def _json(cel: str, dialect: object) -> str:
    return convert(cel, dialect=dialect, schemas=_SCHEMAS, json_variables=_JSON_VARS)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("dialect", "cel", "want"),
    [
        # An untyped JSON element is taken as the value it is compared with.
        (PostgresDialect(), "ranks[0] == 5", "(CASE WHEN jsonb_typeof(ranks) = 'array' THEN ranks->>0 END)::numeric = 5"),
        (MySQLDialect(), "ranks[0] > 2", "(CASE WHEN JSON_TYPE(ranks) = 'ARRAY' THEN ranks->>'$[0]' END) + 0 > 2"),
        (SQLiteDialect(), "ranks[0] > 2", "(json_extract(ranks, '$[0]')) + 0 > 2"),
        (DuckDBDialect(), "ranks[0] == 5", "(ranks->>0)::DOUBLE = 5"),
        (BigQueryDialect(), "ranks[0] == 5", "CAST(JSON_VALUE(ranks, '$[0]') AS FLOAT64) = 5"),
        (SparkDialect(), "ranks[0] == 5", "(get_json_object(ranks, '$[0]')) + 0 = 5"),
        (PostgresDialect(), 'labels[0] == "x"', "CASE WHEN jsonb_typeof(labels) = 'array' THEN labels->>0 END = 'x'"),
        (MySQLDialect(), 'labels[0] == "x"', "CASE WHEN JSON_TYPE(labels) = 'ARRAY' THEN labels->>'$[0]' END = 'x'"),
        (BigQueryDialect(), 'labels[0] == "x"', "JSON_VALUE(labels, '$[0]') = 'x'"),
        # A declared element type: a chain in parentheses serves the cast.
        (DuckDBDialect(), "nums_doc.nums[0] == 1", "(nums_doc->'nums'->>0)::DOUBLE = 1"),
    ],
)
def test_json_list_index_compared_with_a_value(dialect: object, cel: str, want: str) -> None:
    assert _json(cel, dialect) == want


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        # A dyn variable may hold a list or an object (v0.34.0).
        (
            PostgresDialect(),
            "CASE jsonb_typeof(labels) WHEN 'array' THEN 'z' = ANY(ARRAY(SELECT"
            " jsonb_array_elements_text(labels))) WHEN 'object' THEN labels->'z' IS NOT NULL END",
        ),
        (
            MySQLDialect(),
            "CASE JSON_TYPE(labels) WHEN 'ARRAY' THEN JSON_OVERLAPS(JSON_ARRAY('z'), labels)"
            " WHEN 'OBJECT' THEN 'z' MEMBER OF(JSON_KEYS(labels)) END",
        ),
        (
            SQLiteDialect(),
            "CASE json_type(labels) WHEN 'array' THEN EXISTS (SELECT 1 FROM json_each(labels)"
            " WHERE value = 'z') WHEN 'object' THEN EXISTS (SELECT 1 FROM json_each(labels)"
            " WHERE key = 'z') END",
        ),
        (
            BigQueryDialect(),
            "CASE JSON_TYPE(labels) WHEN 'array' THEN 'z' IN UNNEST(JSON_VALUE_ARRAY(labels))"
            " WHEN 'object' THEN labels['z'] IS NOT NULL END",
        ),
        (
            SparkDialect(),
            "CASE WHEN from_json(labels, 'ARRAY<STRING>') IS NOT NULL THEN"
            " array_contains(from_json(labels, 'ARRAY<STRING>'), 'z') ELSE"
            " map_contains_key(from_json(labels, 'MAP<STRING, STRING>'), 'z') END",
        ),
    ],
)
def test_dyn_variable_is_a_json_list(dialect: object, want: str) -> None:
    assert _json('"z" in labels', dialect) == want


def test_dyn_variable_membership_is_guarded_below_not() -> None:
    assert _json('!("z" in labels)', PostgresDialect()) == (
        "NOT (CASE jsonb_typeof(labels) WHEN 'array' THEN COALESCE("
        "'z' = ANY(ARRAY(SELECT jsonb_array_elements_text(labels))), FALSE)"
        " WHEN 'object' THEN labels->'z' IS NOT NULL END)"
    )


@pytest.mark.parametrize(
    ("dialect", "cel", "want"),
    [
        (
            PostgresDialect(),
            "1 in nums_doc.nums",
            "1 = ANY(CAST(ARRAY(SELECT jsonb_array_elements_text(nums_doc->'nums')) AS BIGINT[]))",
        ),
        (DuckDBDialect(), "1 in nums_doc.nums", "1 = ANY(CAST(nums_doc->'nums' AS BIGINT[]))"),
        (
            BigQueryDialect(),
            "1 in nums_doc.nums",
            "1 IN UNNEST(ARRAY(SELECT CAST(e AS INT64) FROM"
            " UNNEST(JSON_VALUE_ARRAY(JSON_QUERY(nums_doc, '$.nums'))) AS e))",
        ),
        (
            SparkDialect(),
            "1 in nums_doc.nums",
            "array_contains(from_json(get_json_object(nums_doc, '$.nums'), 'ARRAY<BIGINT>'), 1)",
        ),
        (
            PostgresDialect(),
            "2.5 in reals_doc.vals + [1.0]",
            "2.5 = ANY(CASE WHEN reals_doc->'vals' IS NOT NULL THEN CAST(ARRAY(SELECT"
            " jsonb_array_elements_text(reals_doc->'vals')) AS DOUBLE PRECISION[])"
            " || ARRAY[1.0] END)",
        ),
        (
            DuckDBDialect(),
            "size(nums_doc.nums + [4]) == 4",
            "array_length((CAST(nums_doc->'nums' AS BIGINT[])) || [4]) = 4",
        ),
        (
            SparkDialect(),
            "2.5 in reals_doc.vals + [1.0]",
            "array_contains(from_json(get_json_object(reals_doc, '$.vals'),"
            " 'ARRAY<DOUBLE>') || array(1.0), 2.5)",
        ),
        # MySQL keeps JSON arrays.
        (MySQLDialect(), "1 in nums_doc.nums", "JSON_OVERLAPS(JSON_ARRAY(1), nums_doc->'$.nums')"),
    ],
)
def test_json_list_of_numbers_is_a_typed_array(dialect: object, cel: str, want: str) -> None:
    assert _json(cel, dialect) == want


@pytest.mark.parametrize(
    "dialect", [PostgresDialect(), DuckDBDialect(), BigQueryDialect(), SparkDialect()]
)
def test_untyped_json_list_concatenation_is_refused(dialect: object) -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        _json("size(ranks + [1]) == 3", dialect)


def test_untyped_json_list_concatenation_on_mysql() -> None:
    assert _json("size(ranks + [1]) == 3", MySQLDialect()) == (
        "JSON_LENGTH(JSON_MERGE_PRESERVE(ranks, JSON_ARRAY(1))) = 3"
    )


def test_index_of_filter_of_dyn_list_is_text_on_mysql() -> None:
    assert _json('labels.filter(x, x != "")[0] + name == "xA"', MySQLDialect()) == (
        "CONCAT(JSON_UNQUOTE(JSON_EXTRACT((SELECT JSON_ARRAYAGG(x.value) FROM"
        " JSON_TABLE(labels, '$[*]' COLUMNS(value TEXT PATH '$')) AS x"
        " WHERE NOT (x.value <=> '')), '$[0]')), name) = 'xA'"
    )


def test_alias_names_column_where_it_hides_a_variable() -> None:
    assert convert(
        'doc.labels.exists(page, page == "x")', dialect=PostgresDialect(),
        schemas=_SCHEMAS, json_variables=_JSON_VARS, variables=["doc", "page"],
    ) == (
        "EXISTS (SELECT 1 FROM jsonb_array_elements_text(doc->'labels') AS page(page)"
        " WHERE page = 'x')"
    )
    # Without the variables option only the expression's own names are
    # taken (v0.25.0, SPEC.md "Variable names"): page is not one.
    assert _json('doc.labels.exists(page, page == "x")', PostgresDialect()) == (
        "EXISTS (SELECT 1 FROM jsonb_array_elements_text(doc->'labels') AS page"
        " WHERE page = 'x')"
    )
    # Not hiding a variable: unchanged.
    assert _json('doc.labels.exists(y, y == "x")', PostgresDialect()) == (
        "EXISTS (SELECT 1 FROM jsonb_array_elements_text(doc->'labels') AS y WHERE y = 'x')"
    )


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (
            MySQLDialect(),
            "(SELECT COUNT(*) FROM JSON_TABLE(JSON_ARRAY('x', 'q'), '$[*]' COLUMNS(value TEXT"
            " PATH '$')) AS page WHERE (SELECT COUNT(*) FROM JSON_TABLE(doc->>'$.labels',"
            " '$[*]' COLUMNS(value TEXT PATH '$')) AS doc WHERE doc.value <=> page.value) > 0) > 0",
        ),
        (
            DuckDBDialect(),
            "EXISTS (SELECT 1 FROM UNNEST(['x', 'q']) AS _t(page) WHERE EXISTS (SELECT 1 FROM"
            " UNNEST(CAST(doc->'labels' AS VARCHAR[])) AS _t(doc) WHERE doc IS NOT DISTINCT FROM page))",
        ),
    ],
)
def test_list_of_comprehension_is_read_in_the_scope_around_it(dialect: object, want: str) -> None:
    cel = '["x", "q"].exists(page, doc.labels.exists(doc, doc == page))'
    assert _json(cel, dialect) == want


def test_outer_iteration_variable_is_restored_after_inner_one() -> None:
    # The inner labels hides the outer one only inside the inner
    # comprehension; after it, labels is the outer element again, not the
    # dyn JSON variable.
    cel = '[["a"]].exists(labels, ["b"].exists(labels, labels == "b") || "z" in labels)'
    assert _json(cel, PostgresDialect()).endswith("OR 'z' = ANY(labels))")


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (PostgresDialect(), "DIV(CAST(string_uint_map->>'big' AS NUMERIC) - 1, 2) = 4"),
        (MySQLDialect(), "(CAST(string_uint_map->>'$.big' AS UNSIGNED) - 1) DIV 2 = 4"),
    ],
)
def test_json_uint_through_arithmetic_before_division(dialect: object, want: str) -> None:
    sql = convert(
        "(string_uint_map.big - 1u) / 2u == 4u",
        dialect=dialect,  # type: ignore[arg-type]
        json_variables={"string_uint_map": "uint"},
    )
    assert sql == want


def test_json_uint_division_through_arithmetic_fails_on_spark() -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert(
            "(string_uint_map.big - 1u) / 2u == 4u",
            dialect=SparkDialect(),
            json_variables={"string_uint_map": "uint"},
        )
