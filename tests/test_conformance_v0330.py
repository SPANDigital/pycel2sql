"""Regression tests for conformance suite v0.33.0 beyond its cases: chains on
loop elements, a chain after a list index, and has() where CEL fails."""

from __future__ import annotations

import time

import pytest

from pycel2sql import convert
from pycel2sql._errors import (
    InvalidArgumentsError,
    MaxDepthExceededError,
    UnsupportedDialectFeatureError,
)
from pycel2sql.dialect.mysql import MySQLDialect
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
    # The last index is guarded: jsonb reads a scalar as a list of one (v0.34.0).
    assert convert(cel, dialect=PG, json_variables=DYN) == (
        "CASE WHEN jsonb_typeof(tree->'rows'->0->'a'->'labels') = 'array'"
        " THEN tree->'rows'->0->'a'->'labels'->>0 END = 'q'"
    )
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
    # A key read directly off the element: Spark has no exact test (a string
    # element holding object text would read as an object), so it refuses.
    for cel in ("has(tree.rows[0].b)", "!has(tree.rows[0].b)", 'has(tree["rows"][0]["b"])'):
        with pytest.raises(UnsupportedDialectFeatureError):
            convert(cel, dialect=SparkDialect(), json_variables=DYN)


@pytest.mark.parametrize("dialect", [PG, MySQLDialect(), SparkDialect()], ids=["pg", "my", "spark"])
@pytest.mark.parametrize("index", [2**31 + 1, 2**63 - 1, 9999999999])
def test_index_bounds_checked_in_a_path(dialect: object, index: int) -> None:
    # From v0.34.0 a literal index of 2^31 or more reads nothing: the read is
    # NULL, and so is has() through it ("List indexes that read nothing").
    for cel in (f'tree.rows[{index}] == "x"', f'tree.rows[{index}].a == "x"'):
        assert convert(cel, dialect=dialect, json_variables=DYN) == "NULL = 'x'"  # type: ignore[arg-type]
    assert convert(f"has(tree.rows[{index}].a.b)", dialect=dialect, json_variables=DYN) == "NULL"  # type: ignore[arg-type]


@pytest.mark.parametrize("cel", ['tree.rows[-1] == "x"', 'tree.rows[-1].a == "x"'])
def test_negative_index_reads_nothing_in_a_path(cel: str) -> None:
    assert convert(cel, dialect=PG, json_variables=DYN) == "NULL = 'x'"


def test_index_at_int32_edge() -> None:
    # PostgreSQL's JSON index operators take int4: 2^31 - 1 converts, 2^31
    # reads nothing.
    assert convert('tree.rows[2147483647].a == "x"', dialect=PG, json_variables=DYN) == (
        "tree->'rows'->2147483647->>'a' = 'x'"
    )
    for cel in ('tree.rows[2147483648].a == "x"', 'tree.rows[2147483648] == "x"'):
        assert convert(cel, dialect=PG, json_variables=DYN) == "NULL = 'x'"
    # Where no form says what NULL read gives, the index is refused, as
    # before v0.34.0.
    with pytest.raises(InvalidArgumentsError):
        convert('"x" in tree.rows[-1]', dialect=PG, json_variables=DYN)


def test_mysql_guards_every_indexed_list() -> None:
    # From v0.34.0 a trailing index's list is tested too.
    assert convert(
        'tree.rows[0].a.labels[0] == "q"', dialect=MySQLDialect(), json_variables=DYN
    ) == (
        "CASE WHEN JSON_TYPE(tree->'$.rows') = 'ARRAY' AND"
        " JSON_TYPE(tree->'$.rows[0].a.labels') = 'ARRAY'"
        " THEN tree->>'$.rows[0].a.labels[0]' END = 'q'"
    )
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


_PATH_SHAPED_KEYS = ["[0]", "0abc", "1'--", "a[0]", "[1'--]", "a'b", 'a"b', "a\\b", "a`b", "a.b"]


@pytest.mark.parametrize("key", _PATH_SHAPED_KEYS)
@pytest.mark.parametrize("parameterized", [False, True], ids=["inline", "params"])
def test_path_shaped_keys_refused_everywhere(key: str, parameterized: bool) -> None:
    from pycel2sql import convert_parameterized
    from pycel2sql._errors import InvalidFieldNameError
    from pycel2sql.dialect import get_dialect

    lit = '"' + key.replace("\\", "\\\\").replace('"', '\\"') + '"'
    for name in ("postgresql", "mysql", "sqlite", "duckdb", "bigquery", "spark", "opensearch"):
        for cel in (f'tree[{lit}] == "x"', f'tree.rows[0][{lit}].b == "x"', f"!has(tree[{lit}].b)"):
            with pytest.raises(InvalidFieldNameError):
                (convert_parameterized if parameterized else convert)(
                    cel, dialect=get_dialect(name), json_variables=DYN
                )


@pytest.mark.parametrize("key", [k for k in _PATH_SHAPED_KEYS if k != "[0]"])
def test_dialect_path_writers_refuse_non_plain_keys(key: str) -> None:
    from io import StringIO

    from pycel2sql._errors import InvalidFieldNameError
    from pycel2sql.dialect import get_dialect
    from pycel2sql.dialect._base import json_path

    with pytest.raises(InvalidFieldNameError):
        json_path(["a", key])
    for name in ("postgresql", "mysql", "sqlite", "duckdb", "bigquery", "spark", "opensearch"):
        dialect = get_dialect(name)
        w = StringIO()
        for write in (dialect.write_json_path, dialect.write_json_path_as_json):
            with pytest.raises(InvalidFieldNameError):
                write(w, lambda: w.write("x"), ["a", key])
        with pytest.raises(InvalidFieldNameError):
            dialect.write_json_existence(w, True, key, lambda: w.write("x"))
