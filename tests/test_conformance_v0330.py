"""Regression tests for conformance suite v0.33.0 beyond its cases: chains on
loop elements, a chain after a list index, and has() where CEL fails."""

from __future__ import annotations

import time

import pytest

from pycel2sql import convert
from pycel2sql._errors import MaxDepthExceededError, UnsupportedDialectFeatureError
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect

DYN = {"tree": "dyn"}
PG = PostgresDialect()


def test_loop_element_index_in_nested_comprehension() -> None:
    # The element of a list under an element is JSON too.
    assert convert(
        'tree.rows.exists(r, r.items.exists(x, x["k"] == "v"))', dialect=PG, json_variables=DYN
    ) == (
        "EXISTS (SELECT 1 FROM jsonb_array_elements(tree->'rows') AS r WHERE"
        " EXISTS (SELECT 1 FROM jsonb_array_elements(r->'items') AS x WHERE x->>'k' = 'v'))"
    )


def test_iteration_variable_over_strings_stays_text() -> None:
    assert convert(
        'tree.a.labels.exists(tree, tree == "p")', dialect=PG, json_variables=DYN
    ) == (
        "EXISTS (SELECT 1 FROM jsonb_array_elements_text(tree->'a'->'labels')"
        " AS tree(tree) WHERE tree = 'p')"
    )


@pytest.mark.parametrize("prefix", ["tree.rows[0]", 'tree["rows"][0]'])
def test_chain_after_index_fails_fast_past_depth(prefix: str) -> None:
    assert convert(prefix + ".a" * 96 + ' == "x"', dialect=PG, json_variables=DYN)
    for n in (97, 200, 10_000):
        start = time.perf_counter()
        with pytest.raises(MaxDepthExceededError):
            convert(prefix + ".a" * n + ' == "x"', dialect=PG, json_variables=DYN)
        assert time.perf_counter() - start < 5


def test_second_index_after_keys() -> None:
    cel = 'tree.rows[0].a.labels[0] == "q"'
    assert convert(cel, dialect=PG, json_variables=DYN) == "tree->'rows'->0->'a'->'labels'->>0 = 'q'"
    assert convert(cel, dialect=BigQueryDialect(), json_variables=DYN) == (
        "JSON_VALUE(tree, '$.rows[0].a.labels[0]') = 'q'"
    )


def test_opensearch_refuses_chain_after_index() -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert('tree.rows[0].a.b == "r"', dialect=OpenSearchDialect(), json_variables=DYN)


def test_has_guarded_away_from_top_only() -> None:
    # At the top has() keeps its form; inside a comparison it is guarded.
    assert convert("has(tree.a.b)", dialect=PG, json_variables=DYN) == (
        "jsonb_extract_path(tree, 'a', 'b') IS NOT NULL"
    )
    assert convert("has(tree.a.b) == false", dialect=PG, json_variables=DYN) == (
        "CASE WHEN jsonb_typeof(tree->'a') = 'object' THEN"
        " jsonb_extract_path(tree, 'a', 'b') IS NOT NULL END IS FALSE"
    )


def test_spark_has_after_index() -> None:
    # The element at the index is parsed by itself, under a test that
    # get_json_object finds the parent.
    assert convert("has(tree.rows[0].a.b)", dialect=SparkDialect(), json_variables=DYN) == (
        "CASE WHEN get_json_object(tree, '$.rows[0].a') IS NOT NULL THEN"
        " map_contains_key(from_json(get_json_object(tree, '$.rows[0]'),"
        " 'STRUCT<`a`: MAP<STRING, STRING>>').`a`, 'b') END"
    )
    # A parent that is the element itself.
    assert convert("has(tree.rows[0].b)", dialect=SparkDialect(), json_variables=DYN) == (
        "CASE WHEN get_json_object(tree, '$.rows[0]') IS NOT NULL THEN"
        " map_contains_key(from_json(get_json_object(tree, '$.rows[0]'),"
        " 'MAP<STRING, STRING>'), 'b') END"
    )


def test_mysql_second_index_guards_first_list_only() -> None:
    from pycel2sql.dialect.mysql import MySQLDialect

    assert convert(
        'tree.rows[0].a.labels[0] == "q"', dialect=MySQLDialect(), json_variables=DYN
    ) == "CASE WHEN JSON_TYPE(tree->'$.rows') = 'ARRAY' THEN tree->>'$.rows[0].a.labels[0]' END = 'q'"
    # Two indexes with steps after each: both lists are tested.
    assert convert(
        'tree.rows[0].cells[1].b == "q"', dialect=MySQLDialect(), json_variables=DYN
    ) == (
        "CASE WHEN JSON_TYPE(tree->'$.rows') = 'ARRAY' AND"
        " JSON_TYPE(tree->'$.rows[0].cells') = 'ARRAY'"
        " THEN tree->>'$.rows[0].cells[1].b' END = 'q'"
    )


def test_postgres_has_one_key_is_arrow_on_jsonb() -> None:
    assert convert("has(tree.a)", dialect=PG, json_variables=DYN) == "tree->'a' IS NOT NULL"
    assert convert("has(tree.rows[0].a.b)", dialect=PG, json_variables=DYN) == (
        "tree->'rows'->0->'a'->'b' IS NOT NULL"
    )
