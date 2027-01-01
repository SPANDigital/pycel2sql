"""Conformance suite v0.34.0: membership in a dyn value, list indexes that
read nothing, computed indexes into a JSON list, and list steps told from
keys by type."""

from __future__ import annotations

from io import StringIO

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import (
    InvalidArgumentsError,
    InvalidFieldNameError,
    UnsupportedDialectFeatureError,
)
from pycel2sql.dialect._base import (
    Dialect,
    json_computed_step,
    json_list_step,
    json_path,
)
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

DYN = {"tree": "dyn"}
AGE = {"people": Schema([FieldSchema("age", "bigint")])}
ALL: list[Dialect] = [
    PostgresDialect(),
    MySQLDialect(),
    SQLiteDialect(),
    DuckDBDialect(),
    BigQueryDialect(),
    SparkDialect(),
]


def _base(w: StringIO) -> None:
    w.write("tree")


@pytest.mark.parametrize("dialect", ALL, ids=lambda d: type(d).__name__)
def test_key_shaped_like_a_step_is_a_key(dialect: Dialect) -> None:
    # A step is told from a key by its type: the text "[0]" as a key is
    # refused as a key, in every public helper that writes one.
    w = StringIO()
    with pytest.raises(InvalidFieldNameError):
        dialect.write_json_field_access(w, lambda: _base(w), "[0]", True)
    with pytest.raises(InvalidFieldNameError):
        dialect.write_json_path_existence(w, True, lambda: _base(w), ["rows", "[0]", "a"])
    with pytest.raises(InvalidFieldNameError):
        json_path(["rows", "[0]"])


def test_a_typed_step_is_an_index() -> None:
    assert json_path(["rows", json_list_step(0), "a"]) == "$.rows[0].a"
    with pytest.raises(ValueError):
        json_list_step(-1)
    with pytest.raises(ValueError):
        json_list_step(2**31)
    # A computed step has no literal path.
    with pytest.raises(ValueError):
        json_path(["rows", json_computed_step(lambda: None)])


@pytest.mark.parametrize("dialect", ALL, ids=lambda d: type(d).__name__)
def test_key_in_brackets_refused_in_cel(dialect: Dialect) -> None:
    with pytest.raises(InvalidFieldNameError):
        convert('tree["[0]"] == "x"', dialect=dialect, json_variables=DYN)


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        ('tree.rows[1u].a.b == "r"', "tree->'rows'->1->'a'->>'b' = 'r'"),
        ('tree.rows[1.0].a.b == "r"', "tree->'rows'->1->'a'->>'b' = 'r'"),
        ('tree.rows[-1].a.b == "s"', "NULL = 's'"),
        ('tree.rows[1.5].a.b == "s"', "NULL = 's'"),
        ('tree.rows[18446744073709551615u].a.b == "s"', "NULL = 's'"),
        (
            '!(tree.rows[-1].a.b == "s")',
            "NOT (CASE WHEN jsonb_typeof(NULL) = 'null' THEN FALSE ELSE NULL = 's' END)",
        ),
        ("has(tree.rows[-1].a.b)", "NULL"),
    ],
)
def test_literal_indexes(cel: str, want: str) -> None:
    assert convert(cel, json_variables=DYN) == want


def test_opensearch_refuses_an_index_that_reads_nothing() -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert('tree.rows[-1].a == "s"', dialect=OpenSearchDialect(), json_variables=DYN)


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (
            PostgresDialect(),
            "CASE WHEN jsonb_typeof(tree->'labels') = 'array' THEN tree->'labels'->>"
            "(CASE WHEN age - 29 BETWEEN 0 AND 2147483647 THEN CAST(age - 29 AS INTEGER) END)"
            " END = 'y'",
        ),
        (
            SQLiteDialect(),
            "json_extract(tree, '$.labels[' || (CASE WHEN age - 29 BETWEEN 0 AND 2147483647"
            " THEN age - 29 END) || ']') = 'y'",
        ),
        (
            BigQueryDialect(),
            "JSON_VALUE(JSON_QUERY_ARRAY(tree, '$.labels')[SAFE_OFFSET(CASE WHEN age - 29"
            " BETWEEN 0 AND 2147483647 THEN age - 29 END)]) = 'y'",
        ),
    ],
)
def test_computed_int_index(dialect: Dialect, want: str) -> None:
    assert (
        convert(
            'tree.labels[age - 29] == "y"', dialect=dialect, json_variables=DYN, schemas=AGE
        )
        == want
    )


def test_computed_json_index_mysql() -> None:
    assert convert('tree.labels[tree.n] == "y"', dialect=MySQLDialect(), json_variables=DYN) == (
        "CASE WHEN JSON_TYPE(tree->'$.labels') = 'ARRAY' THEN JSON_UNQUOTE(JSON_EXTRACT(tree,"
        " CONCAT('$.labels[', CASE WHEN JSON_TYPE(tree->'$.n') IN ('INTEGER', 'UNSIGNED INTEGER',"
        " 'DOUBLE', 'DECIMAL') THEN CASE WHEN (tree->>'$.n') + 0 BETWEEN 0 AND 2147483647 AND"
        " (tree->>'$.n') + 0 = FLOOR((tree->>'$.n') + 0) THEN CAST((tree->>'$.n') + 0 AS SIGNED)"
        " END END, ']'))) END = 'y'"
    )


def test_string_index_stays_a_key() -> None:
    # An index of CEL type string is a key of a map, no list step.
    out = convert('tree.rows[name] == "y"', json_variables=DYN)
    assert "BETWEEN" not in out


def test_computed_index_parameterized() -> None:
    result = convert_parameterized(
        'tree.labels[age - 29] == "y"', json_variables=DYN, schemas=AGE
    )
    assert result.sql.count("BETWEEN 0 AND 2147483647") == 1
    assert "y" in result.parameters


def test_nested_computed_indexes_stop_at_the_output_limit() -> None:
    # Each level writes its index more than once; the output limit stops the
    # growth.
    cel = "tree.n"
    for _ in range(30):
        cel = f"tree.rows[{cel}]"
    with pytest.raises(Exception) as info:
        convert(f'{cel} == "x"', json_variables=DYN)
    assert type(info.value).__name__ in ("MaxOutputLengthExceededError", "MaxDepthExceededError")


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (
            PostgresDialect(),
            "CASE jsonb_typeof(tree->'q') WHEN 'array' THEN 'a' = ANY(ARRAY(SELECT"
            " jsonb_array_elements_text(tree->'q'))) WHEN 'object' THEN tree->'q'->'a'"
            " IS NOT NULL END",
        ),
        (
            DuckDBDialect(),
            "CASE json_type(tree->'q') WHEN 'ARRAY' THEN EXISTS (SELECT 1 FROM"
            " json_each(tree->'q') WHERE json_extract_string(value, '$') = 'a') WHEN 'OBJECT'"
            " THEN list_contains(json_keys(tree->'q'), 'a') END",
        ),
    ],
)
def test_in_over_a_dyn_value(dialect: Dialect, want: str) -> None:
    assert convert('"a" in tree.q', dialect=dialect, json_variables=DYN) == want


def test_bad_index_elsewhere_is_refused() -> None:
    with pytest.raises(InvalidArgumentsError):
        convert('"x" in tree.rows[-1]', json_variables=DYN)


def test_spark_refuses_in_over_a_trailing_index() -> None:
    # A string element holding JSON text reads as that text (key_chains/index_in).
    with pytest.raises(UnsupportedDialectFeatureError):
        convert('"c" in tree.grid[1]', dialect=SparkDialect(), json_variables=DYN)


def test_size_of_an_element() -> None:
    assert convert("size(tree.grid[0]) == 2", json_variables=DYN) == (
        "jsonb_array_length(CASE WHEN jsonb_typeof(tree->'grid') = 'array' THEN"
        " tree->'grid'->0 END) = 2"
    )


def test_json_index_wins_over_a_table_of_the_same_name() -> None:
    # A JSON variable named as a table whose column n is an int: tree.n is
    # still read from JSON.
    schemas = {"tree": Schema([FieldSchema("n", "bigint")])}
    out = convert('tree.rows[tree.n] == "x"', schemas=schemas, json_variables=DYN)
    assert "jsonb_typeof(tree->'n') = 'number'" in out
