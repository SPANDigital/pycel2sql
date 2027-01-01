"""The rules of conformance SPEC.md "Missing keys and JSON null" (suite v0.13.0;
the MySQL any-of rule as of v0.14.0) in forms the suite has no case for.
tests/integration/test_missing_keys_json_null.py executes them.

- A condition at the top (nothing but AND and OR above it) keeps its plain
  form; elsewhere it must be NULL exactly where CEL fails.
- A list read from a JSON key is guarded away from the top, ``all()`` over it
  everywhere; ``exists()`` over a list of objects away from the top is
  ``TRUE IN (SELECT ...)``, ``all()`` everywhere ``FALSE NOT IN (SELECT ...)``.
- ``==`` and ``in`` of a dyn JSON value away from the top, and its ``!=``
  everywhere, test for JSON null first.
- ``map()`` and ``filter()`` of ``[]`` are ``[]``.
"""

from __future__ import annotations

import pytest

from pycel2sql import convert
from pycel2sql._errors import UnsupportedDialectFeatureError
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

PG, MY, SQ, DU, BQ, SP, OS = (
    PostgresDialect(),
    MySQLDialect(),
    SQLiteDialect(),
    DuckDBDialect(),
    BigQueryDialect(),
    SparkDialect(),
    OpenSearchDialect(),
)

SCHEMAS = {
    "p": Schema(
        [
            FieldSchema("name"),
            FieldSchema("meta", is_json=True, is_jsonb=True),
            FieldSchema("items", repeated=True, is_json=True, is_jsonb=True, element_type="jsonb"),
        ]
    )
}


def _convert(cel: str, dialect) -> str:
    return convert(cel, dialect=dialect, schemas=SCHEMAS)


class TestJsonNullNestedPath:
    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (
                PG,
                "CASE WHEN jsonb_typeof(p.meta->'specs'->'color') = 'null' THEN TRUE"
                " ELSE p.meta->'specs'->>'color' != 'red' END",
            ),
            (
                MY,
                "CASE WHEN JSON_TYPE(p.meta->'$.specs.color') = 'NULL' THEN TRUE"
                " ELSE p.meta->>'$.specs.color' != 'red' END",
            ),
            # One path, for the null test and the read (v0.26.0).
            (
                SQ,
                "CASE WHEN json_type(p.meta, '$.specs.color') = 'null'"
                " THEN TRUE ELSE json_extract(p.meta, '$.specs.color')"
                " != 'red' END",
            ),
            (
                DU,
                "CASE WHEN json_type((p.meta->'specs'->'color')) = 'NULL' THEN TRUE"
                " ELSE (p.meta->'specs'->>'color') != 'red' END",
            ),
            (
                BQ,
                "CASE WHEN JSON_TYPE(JSON_QUERY(JSON_QUERY(p.meta, '$.specs'), '$.color'))"
                " = 'null' THEN TRUE ELSE JSON_VALUE(JSON_QUERY(p.meta, '$.specs'), '$.color')"
                " != 'red' END",
            ),
            (
                SP,
                "CASE WHEN is_variant_null(variant_get(parse_json(p.meta), '$.specs.color'))"
                " THEN TRUE ELSE get_json_object(p.meta, '$.specs.color')"
                " != 'red' END",
            ),
        ],
    )
    def test_not_equals(self, dialect, expected):
        assert _convert('p.meta.specs.color != "red"', dialect) == expected

    def test_json_number(self):
        assert _convert("p.meta.delta != 5", PG) == (
            "CASE WHEN jsonb_typeof(p.meta->'delta') = 'null' THEN TRUE"
            " ELSE (p.meta->>'delta')::numeric != 5 END"
        )

    def test_ternary_condition_is_not_at_the_top(self):
        assert _convert('p.meta.brand == "Acme" ? 1 : 0', PG) == (
            "CASE CASE WHEN jsonb_typeof(p.meta->'brand') = 'null' THEN FALSE"
            " ELSE p.meta->>'brand' = 'Acme' END WHEN TRUE THEN 1 WHEN FALSE THEN 0 END"
        )

    def test_operands_of_and_or_at_the_top_keep_the_plain_form(self):
        assert _convert('(p.meta.brand == "a" || p.name == "b") && p.meta.brand == "c"', PG) == (
            "(p.meta->>'brand' = 'a' OR p.name = 'b') AND p.meta->>'brand' = 'c'"
        )

    def test_in_a_json_list_below_not(self):
        assert _convert("!(p.meta.brand in p.meta.labels)", PG) == (
            # A key of a JSON column is dyn: a CASE on its type (v0.34.0),
            # NULL for a missing value.
            "NOT (CASE WHEN jsonb_typeof(p.meta->'brand') = 'null' THEN FALSE ELSE CASE WHEN"
            " p.meta->>'brand' IS NOT NULL THEN CASE jsonb_typeof(p.meta->'labels') WHEN"
            " 'array' THEN COALESCE(p.meta->>'brand' = ANY(ARRAY(SELECT"
            " jsonb_array_elements_text(p.meta->'labels'))), FALSE) WHEN 'object' THEN"
            " p.meta->'labels'->(p.meta->>'brand') IS NOT NULL END END END)"
        )

    def test_in_an_empty_list_below_not(self):
        assert _convert("!(p.meta.brand in [])", PG) == (
            "NOT (CASE WHEN jsonb_typeof(p.meta->'brand') = 'null' THEN FALSE ELSE CASE WHEN"
            " p.meta->>'brand' IS NOT NULL THEN FALSE END END)"
        )

    def test_map_variable_value_is_not_tested(self):
        # A value of a map<K,V> variable has the type V, not dyn.
        assert convert('ctx.k != "a"', dialect=PG, json_variables={"ctx": "string"}) == (
            "ctx->>'k' != 'a'"
        )


class TestOpenSearch:
    @pytest.mark.parametrize(
        "cel",
        [
            'p.meta.specs.color != "red"',
            'p.meta.brand == "Acme" ? 1 : 0',
            "!(p.meta.brand in [])",
            '!p.meta.labels.exists(l, l == "a")',
        ],
    )
    def test_unsupported(self, cel):
        with pytest.raises(UnsupportedDialectFeatureError):
            _convert(cel, OS)

    def test_exists_over_a_literal_list_at_the_top(self):
        # Each element's predicate is an operand of OR at the top.
        assert _convert('["a", "b"].exists(x, x == p.meta.brand)', OS) == (
            "('a' = p.meta.brand OR 'b' = p.meta.brand)"
        )

    def test_map_variable_value_in_empty_list_negated(self):
        assert convert("!(ctx.k in [])", dialect=OS, json_variables={"ctx": "string"}) == (
            "ctx.k IS NOT NULL"
        )


class TestComprehensions:
    def test_exists_over_a_json_key_list_in_a_value_position(self):
        assert _convert('p.meta.labels.exists(l, l == "a") == false', PG) == (
            "CASE WHEN p.meta->'labels' IS NOT NULL THEN EXISTS (SELECT 1 FROM"
            " jsonb_array_elements_text(p.meta->'labels') AS l WHERE l = 'a') END IS FALSE"
        )

    def test_all_over_objects_negated(self):
        assert _convert("!p.items.all(i, i.qty < 10)", PG) == (
            "NOT (CASE WHEN p.items IS NOT NULL THEN FALSE NOT IN (SELECT"
            " (i->>'qty')::numeric < 10 FROM jsonb_array_elements(p.items) AS i) END)"
        )

    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            # Over a JSON column the schema does not declare repeated, which
            # takes no NULL-list guard (a repeated one is guarded, below).
            # Bare, as in the suite (v0.14.0): FALSE NOT IN at the top, TRUE
            # IN as the operand of a NOT at the top.
            (
                "p.meta.all(i, i.qty < 10)",
                "FALSE NOT IN (SELECT (i.value->>'$.qty') + 0 < 10 FROM {src})",
            ),
            (
                "!p.meta.exists(i, i.qty > 5)",
                "NOT (TRUE IN (SELECT (i.value->>'$.qty') + 0 > 5 FROM {src}))",
            ),
            (
                'p.name == "x" && p.meta.all(i, i.qty < 10)',
                "p.name = 'x' AND FALSE NOT IN (SELECT (i.value->>'$.qty') + 0 < 10 FROM {src})",
            ),
            (
                'p.name == "x" || !p.meta.exists(i, i.qty > 5)',
                "p.name = 'x' OR NOT (TRUE IN (SELECT (i.value->>'$.qty') + 0 > 5 FROM {src}))",
            ),
            # Anywhere else (Dialect.any_of_subquery_needs_truth_test), also
            # where an even number of NOTs folds away: NOT NOT (TRUE IN ...)
            # selects nothing on 8.0 and 8.4.
            (
                "!p.meta.all(i, i.qty < 10)",
                "NOT ((FALSE NOT IN (SELECT (i.value->>'$.qty') + 0 < 10 FROM {src})) = TRUE)",
            ),
            (
                "!!p.meta.exists(i, i.qty > 5)",
                "NOT NOT ((TRUE IN (SELECT (i.value->>'$.qty') + 0 > 5 FROM {src})) = TRUE)",
            ),
            (
                '!(p.name == "x" || !p.meta.exists(i, i.qty > 5))',
                "NOT (p.name <=> 'x' OR NOT ((TRUE IN (SELECT (i.value->>'$.qty') + 0 > 5"
                " FROM {src})) = TRUE))",
            ),
            (
                "!(!p.meta.exists(i, i.qty > 5))",
                "NOT (NOT ((TRUE IN (SELECT (i.value->>'$.qty') + 0 > 5 FROM {src})) = TRUE))",
            ),
            (
                "!p.meta.exists(i, i.qty > 5) ? 1 : 0",
                "CASE NOT ((TRUE IN (SELECT (i.value->>'$.qty') + 0 > 5 FROM {src})) = TRUE)"
                " WHEN TRUE THEN 1 WHEN FALSE THEN 0 END",
            ),
            (
                'p.name == "x" ? p.meta.all(i, i.qty < 10) : false',
                "CASE p.name <=> 'x' WHEN TRUE THEN (FALSE NOT IN (SELECT (i.value->>'$.qty') + 0"
                " < 10 FROM {src})) = TRUE WHEN FALSE THEN FALSE END",
            ),
            (
                "p.meta.all(i, i.qty < 10) == false",
                "(FALSE NOT IN (SELECT (i.value->>'$.qty') + 0 < 10 FROM {src})) = TRUE IS FALSE",
            ),
        ],
    )
    def test_mysql_semijoin(self, cel, expected):
        src = "JSON_TABLE(p.meta, '$[*]' COLUMNS(value JSON PATH '$')) AS i"
        assert _convert(cel, MY) == expected.format(src=src)

    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            # A repeated JSON column is guarded (SPEC.md, "NULL list columns",
            # suite v0.22.1); the subquery inside the guard is bare.
            (
                "p.items.all(i, i.qty < 10)",
                "CASE WHEN p.items IS NOT NULL THEN FALSE NOT IN (SELECT (i.value->>'$.qty')"
                " + 0 < 10 FROM {src}) END",
            ),
            (
                "!p.items.all(i, i.qty < 10)",
                "NOT (CASE WHEN p.items IS NOT NULL THEN FALSE NOT IN (SELECT"
                " (i.value->>'$.qty') + 0 < 10 FROM {src}) END)",
            ),
            (
                "!p.items.exists(i, i.qty > 5)",
                "NOT (CASE WHEN p.items IS NOT NULL THEN TRUE IN (SELECT (i.value->>'$.qty')"
                " + 0 > 5 FROM {src}) END)",
            ),
            (
                "p.items.all(i, i.qty < 10) == false",
                "CASE WHEN p.items IS NOT NULL THEN FALSE NOT IN (SELECT (i.value->>'$.qty')"
                " + 0 < 10 FROM {src}) END IS FALSE",
            ),
        ],
    )
    def test_mysql_repeated_json_column_guarded(self, cel, expected):
        src = "JSON_TABLE(p.items, '$[*]' COLUMNS(value JSON PATH '$')) AS i"
        assert _convert(cel, MY) == expected.format(src=src)

    @pytest.mark.parametrize(
        "cel",
        [
            '"a" in [].filter(x, x != "b").map(y, y + "!")',
            '[].map(x, x).filter(y, y == p.name).exists(z, z == "a")',
        ],
    )
    def test_map_and_filter_of_the_empty_list(self, cel):
        assert _convert(cel, PG) == "FALSE"
        assert _convert(f"{cel} || p.name == 'c'", OS) == "1 = 0 OR p.name = 'c'"
