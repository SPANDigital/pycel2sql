"""The defects the conformance suite v0.4.0 exposed, as text.

- DuckDB: a one-step JSON access is parenthesized as an operand of a
  comparison (and of LIKE, ``||`` and arithmetic), except as the left operand
  of a comparison that nothing precedes (SPEC.md, "JSON access on DuckDB").
- A list held in a JSON value is extracted as JSON, not as text, for ``in``.
- List concatenation is a list operation: ``||`` (MySQL ``JSON_MERGE_PRESERVE``),
  for literals and for list columns; MySQL list membership is ``JSON_OVERLAPS``.
- MySQL keeps a leading ``(?i)`` as ``REGEXP_LIKE(x, p, 'i')``.
- ``matches()`` takes a pattern that is not a literal, passed through unchecked.
- MySQL refuses ``split()``.

tests/integration/test_json_precedence_lists_regex.py executes them.
"""

from __future__ import annotations

from io import StringIO

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import (
    InvalidArgumentsError,
    InvalidRegexPatternError,
    UnsupportedDialectFeatureError,
)
from pycel2sql.dialect._base import WriteFunc
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

DIALECTS = {
    "postgresql": PostgresDialect,
    "mysql": MySQLDialect,
    "sqlite": SQLiteDialect,
    "duckdb": DuckDBDialect,
    "bigquery": BigQueryDialect,
    "spark": SparkDialect,
}

JSON_VARS = {"page", "doc"}
LISTS = {
    "people": Schema(
        [
            FieldSchema("tags", repeated=True, element_type="text"),
            FieldSchema("string_list", repeated=True, element_type="text"),
        ]
    )
}
PRODUCT = {
    "product": Schema(
        [
            FieldSchema("price", type="double precision"),
            FieldSchema("metadata", type="jsonb", is_json=True, is_jsonb=True),
        ]
    )
}


def duck(cel: str, **kwargs: object) -> str:
    return convert(cel, dialect=DuckDBDialect(), json_variables=JSON_VARS, **kwargs)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# DuckDB JSON precedence
# ---------------------------------------------------------------------------


class TestDuckDBJsonPrecedence:
    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            # Nothing precedes the access: bare, as before.
            ('page.title == "t"', "page->>'title' = 't'"),
            ('!(page.title == "t")', "NOT (page->>'title' = 't')"),
            ('age > 1 && (page.title == "t")', "age > 1 AND (page->>'title' = 't')"),
            ('page.title == null', "page->>'title' IS NULL"),
            ('page.title in ["a", "b"]', "page->>'title' = ANY(['a', 'b'])"),
            ('page.title.startsWith("a")', "page->>'title' LIKE 'a%' ESCAPE '\\'"),
            # Something precedes it, or it is the right operand.
            ('age > 1 && page.title == "t"', "age > 1 AND (page->>'title') = 't'"),
            ('"t" == page.title', "'t' = (page->>'title')"),
            (
                'page.title == "a" || page.title == "b"',
                "(page->>'title') = 'a' OR (page->>'title') = 'b'",
            ),
            ('page["title"] == "t" || age > 1', "(page->>'title') = 't' OR age > 1"),
            ('!(age > 1 && page.title == "t")', "NOT (age > 1 AND (page->>'title') = 't')"),
            ('age > 1 && page.title == null', "age > 1 AND (page->>'title') IS NULL"),
            ('age > 1 && null == page.title', "age > 1 AND (page->>'title') IS NULL"),
            ('age > 1 && page.flag == true', "age > 1 AND (page->>'flag') IS TRUE"),
            ('age > 1 && page.title in ["a"]', "age > 1 AND (page->>'title') = ANY(['a'])"),
            (
                'age > 1 && page.title.startsWith("a")',
                "age > 1 AND (page->>'title') LIKE 'a%' ESCAPE '\\'",
            ),
            (
                'age > 1 && page.title.endsWith("a")',
                "age > 1 AND (page->>'title') LIKE '%a' ESCAPE '\\'",
            ),
            ('"x" + page.title == "xy"', "'x' || (page->>'title') = 'xy'"),
            ('page.title == "a" ? 1 : 2', "CASE WHEN (page->>'title') = 'a' THEN 1 ELSE 2 END"),
            (
                "page.title in doc.labels",
                "EXISTS (SELECT 1 FROM json_each(doc->'labels')"
                " WHERE json_extract_string(value, '$') = (page->>'title'))",
            ),
            # A function argument begins its own expression.
            ("age > 1 && size(page.title) == 3", "age > 1 AND LENGTH(page->>'title') = 3"),
            (
                'age > 1 && page.title.matches("^a")',
                "age > 1 AND regexp_matches(page->>'title', '^a')",
            ),
            # A chain of two steps is parenthesized by write_json_path, once.
            ('age > 1 && page.a.b == "t"', "age > 1 AND (page->'a'->>'b') = 't'"),
        ],
    )
    def test_json_variable(self, cel, expected):
        assert duck(cel) == expected

    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            ('product.metadata.brand == "Acme"', "product.metadata->>'brand' = 'Acme'"),
            (
                'product.price > 1.5 && product.metadata.brand == "Acme"',
                "product.price > 1.5 AND (product.metadata->>'brand') = 'Acme'",
            ),
            ('"Acme" == product.metadata.brand', "'Acme' = (product.metadata->>'brand')"),
            # The plain column of a JSON field is not an access.
            ("product.price > 1.5 && product.metadata == null",
             "product.price > 1.5 AND product.metadata IS NULL"),
        ],
    )
    def test_schema_json_field(self, cel, expected):
        assert convert(cel, dialect=DuckDBDialect(), schemas=PRODUCT) == expected

    def test_parameterized(self):
        result = convert_parameterized(
            'age > 30 && page.title == "t"', dialect=DuckDBDialect(), json_variables=JSON_VARS
        )
        assert result.sql == "age > $1 AND (page->>'title') = $2"
        assert result.parameters == [30, "t"]

    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            # PostgreSQL, MySQL and SQLite read every form correctly; BigQuery
            # and Spark access JSON through functions.
            ("postgresql", "age > 1 AND 't' = page->>'title'"),
            ("mysql", "age > 1 AND 't' = page->>'$.title'"),
            ("sqlite", "age > 1 AND 't' = json_extract(page, '$.title')"),
            ("bigquery", "age > 1 AND 't' = JSON_VALUE(page, '$.title')"),
            ("spark", "age > 1 AND 't' = get_json_object(page, '$.title')"),
        ],
    )
    def test_other_dialects_unparenthesized(self, name, expected):
        sql = convert(
            'age > 1 && "t" == page.title', dialect=DIALECTS[name](), json_variables=JSON_VARS
        )
        assert sql == expected


# ---------------------------------------------------------------------------
# A list inside a JSON value is read as JSON
# ---------------------------------------------------------------------------


class TestJsonListMembership:
    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("postgresql", "'x' = ANY(ARRAY(SELECT jsonb_array_elements_text(doc->'labels')))"),
            ("mysql", "JSON_OVERLAPS(JSON_ARRAY('x'), doc->'$.labels')"),
            ("sqlite", "EXISTS (SELECT 1 FROM json_each(json_extract(doc, '$.labels')) WHERE value = 'x')"),
            (
                "duckdb",
                "EXISTS (SELECT 1 FROM json_each(doc->'labels')"
                " WHERE json_extract_string(value, '$') = 'x')",
            ),
            ("bigquery", "'x' IN UNNEST(JSON_VALUE_ARRAY(JSON_QUERY(doc, '$.labels')))"),
            ("spark", "array_contains(from_json(get_json_object(doc, '$.labels'), 'ARRAY<STRING>'), 'x')"),
        ],
    )
    def test_json_variable(self, name, expected):
        assert convert('"x" in doc.labels', dialect=DIALECTS[name](), json_variables=JSON_VARS) == expected

    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("postgresql", "'x' = ANY(ARRAY(SELECT jsonb_array_elements_text(doc->'a'->'labels')))"),
            ("mysql", "JSON_OVERLAPS(JSON_ARRAY('x'), doc->'$.a.labels')"),
            (
                "duckdb",
                "EXISTS (SELECT 1 FROM json_each((doc->'a'->'labels'))"
                " WHERE json_extract_string(value, '$') = 'x')",
            ),
            ("bigquery", "'x' IN UNNEST(JSON_VALUE_ARRAY(JSON_QUERY(JSON_QUERY(doc, '$.a'), '$.labels')))"),
        ],
    )
    def test_two_steps(self, name, expected):
        assert convert('"x" in doc.a.labels', dialect=DIALECTS[name](), json_variables=JSON_VARS) == expected

    def test_parameterized(self):
        result = convert_parameterized(
            '"x" in doc.labels', dialect=PostgresDialect(), json_variables=JSON_VARS
        )
        assert result.sql == "$1 = ANY(ARRAY(SELECT jsonb_array_elements_text(doc->'labels')))"
        assert result.parameters == ["x"]

    def test_text_access_is_unchanged(self):
        # Outside a membership test the last step is still text.
        assert convert('doc.title == "x"', dialect=PostgresDialect(), json_variables=JSON_VARS) == (
            "doc->>'title' = 'x'"
        )


# ---------------------------------------------------------------------------
# List concatenation
# ---------------------------------------------------------------------------


class TestListConcatenation:
    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("postgresql", "1 = ANY(ARRAY[1] || ARRAY[2, 3])"),
            ("mysql", "JSON_OVERLAPS(JSON_ARRAY(1), JSON_MERGE_PRESERVE(JSON_ARRAY(1), JSON_ARRAY(2, 3)))"),
            ("duckdb", "1 = ANY([1] || [2, 3])"),
            ("bigquery", "1 IN UNNEST([1] || [2, 3])"),
            ("spark", "array_contains(array(1) || array(2, 3), 1)"),
        ],
    )
    def test_literals(self, name, expected):
        assert convert("1 in [1] + [2, 3]", dialect=DIALECTS[name]()) == expected

    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("postgresql", "'u' = ANY(tags || string_list)"),
            ("mysql", "JSON_OVERLAPS(JSON_ARRAY('u'), JSON_MERGE_PRESERVE(tags, string_list))"),
            ("duckdb", "'u' = ANY(tags || string_list)"),
            ("bigquery", "'u' IN UNNEST(tags || string_list)"),
            ("spark", "array_contains(tags || string_list, 'u')"),
        ],
    )
    def test_list_columns(self, name, expected):
        assert convert('"u" in tags + string_list', dialect=DIALECTS[name](), schemas=LISTS) == expected

    def test_string_literal_list(self):
        # A list of string literals is a list, not a string.
        assert convert('name in ["a"] + ["b"]', dialect=MySQLDialect()) == (
            "JSON_OVERLAPS(JSON_ARRAY(name), JSON_MERGE_PRESERVE(JSON_ARRAY('a'), JSON_ARRAY('b')))"
        )

    def test_three_lists(self):
        assert convert("size([1] + [2] + [3]) == 3", dialect=MySQLDialect()) == (
            "COALESCE(JSON_LENGTH(JSON_MERGE_PRESERVE(JSON_MERGE_PRESERVE("
            "JSON_ARRAY(1), JSON_ARRAY(2)), JSON_ARRAY(3))), 0) = 3"
        )
        assert convert("size(tags + string_list) > 1", dialect=PostgresDialect(), schemas=LISTS) == (
            "COALESCE(ARRAY_LENGTH(tags || string_list, 1), 0) > 1"
        )

    def test_numbers_and_strings_are_unchanged(self):
        assert convert("age + 1 > 2", dialect=PostgresDialect()) == "age + 1 > 2"
        assert convert('name + "x" == "ax"', dialect=MySQLDialect()) == "CONCAT(name, 'x') = 'ax'"

    def test_mysql_parameter_order(self):
        # The element is written first, and its parameter comes first.
        result = convert_parameterized("age in [17] + [45]", dialect=MySQLDialect())
        assert result.sql == "JSON_OVERLAPS(JSON_ARRAY(age), JSON_MERGE_PRESERVE(JSON_ARRAY(?), JSON_ARRAY(?)))"
        assert result.parameters == [17, 45]
        result = convert_parameterized("1 in [1] + [2]", dialect=MySQLDialect())
        assert result.parameters == [1, 1, 2]

    def test_mysql_membership(self):
        assert convert('name in ["a", "b"]', dialect=MySQLDialect()) == (
            "JSON_OVERLAPS(JSON_ARRAY(name), JSON_ARRAY('a', 'b'))"
        )


# ---------------------------------------------------------------------------
# Regular expressions
# ---------------------------------------------------------------------------


class TestRegexCaseInsensitive:
    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("postgresql", "name ~* '^alice$'"),
            ("mysql", "REGEXP_LIKE(name, '^alice$', 'i')"),
            ("duckdb", "regexp_matches(name, '^alice$', 'i')"),
            ("bigquery", "REGEXP_CONTAINS(name, '(?i)^alice$')"),
            ("spark", "name RLIKE '(?i)^alice$'"),
        ],
    )
    def test_flag(self, name, expected):
        assert convert('name.matches("(?i)^alice$")', dialect=DIALECTS[name]()) == expected

    def test_mysql_without_flag_is_unchanged(self):
        assert convert('name.matches("^a")', dialect=MySQLDialect()) == "name REGEXP '^a'"


class TestRegexPatternExpression:
    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("postgresql", "name ~ pattern"),
            ("mysql", "name REGEXP pattern"),
            ("duckdb", "regexp_matches(name, pattern)"),
            ("bigquery", "REGEXP_CONTAINS(name, pattern)"),
            ("spark", "name RLIKE pattern"),
        ],
    )
    @pytest.mark.parametrize("cel", ["name.matches(pattern)", "matches(name, pattern)"])
    def test_column(self, name, expected, cel):
        assert convert(cel, dialect=DIALECTS[name]()) == expected
        result = convert_parameterized(cel, dialect=DIALECTS[name]())
        assert result.sql == expected
        assert result.parameters == []

    def test_expression_pattern(self):
        # Anything but a column reference is parenthesized, as the right
        # operand of ~, REGEXP or RLIKE binds no tighter than ||.
        assert convert('name.matches("^" + prefix)', dialect=PostgresDialect()) == (
            "name ~ ('^' || prefix)"
        )
        assert convert("name.matches(page.re)", dialect=PostgresDialect(), json_variables={"page"}) == (
            "name ~ (page->>'re')"
        )
        assert convert("name.matches(t.re)", dialect=MySQLDialect()) == "name REGEXP t.re"
        assert convert("name.matches(page.re)", dialect=DuckDBDialect(), json_variables={"page"}) == (
            "regexp_matches(name, (page->>'re'))"
        )

    def test_sqlite_unsupported(self):
        with pytest.raises(UnsupportedDialectFeatureError):
            convert("name.matches(pattern)", dialect=SQLiteDialect())

    def test_non_string_literal_rejected(self):
        with pytest.raises(InvalidArgumentsError):
            convert("name.matches(1)", dialect=PostgresDialect())

    def test_literal_checks_still_apply(self):
        # The checks of convert_regex apply to a literal only: a column's
        # pattern is not known until the query runs.
        with pytest.raises(InvalidRegexPatternError):
            convert('name.matches("(a+)+")', dialect=PostgresDialect())
        assert convert("name.matches(nested)", dialect=PostgresDialect()) == "name ~ nested"

    def test_custom_dialect_without_hook_refuses(self):
        class Legacy(PostgresDialect):
            # A dialect written before write_regex_match_expr existed.
            def write_regex_match_expr(
                self, w: StringIO, write_target: WriteFunc, write_pattern: WriteFunc
            ) -> None:
                super(PostgresDialect, self).write_regex_match_expr(w, write_target, write_pattern)

        with pytest.raises(UnsupportedDialectFeatureError):
            convert("name.matches(pattern)", dialect=Legacy())
        assert convert('name.matches("^a")', dialect=Legacy()) == "name ~ '^a'"


# ---------------------------------------------------------------------------
# MySQL split()
# ---------------------------------------------------------------------------


class TestMySQLSplit:
    @pytest.mark.parametrize(
        "cel",
        [
            'name.split(" ").size() == 3',
            '"a,b,c".split(",").size() == 3',
            'name.split(",", 2).size() == 2',
            'name.split(",", -1).size() == 2',
        ],
    )
    def test_refused(self, cel):
        with pytest.raises(UnsupportedDialectFeatureError):
            convert(cel, dialect=MySQLDialect())
        with pytest.raises(UnsupportedDialectFeatureError):
            convert_parameterized(cel, dialect=MySQLDialect())

    def test_limits_without_split_still_convert(self):
        # split(d, 0) is [] and split(d, 1) is [s]: no splitting happens.
        assert convert('size(name.split(",", 1)) == 1', dialect=MySQLDialect()) == (
            "COALESCE(JSON_LENGTH(JSON_ARRAY(name)), 0) = 1"
        )
