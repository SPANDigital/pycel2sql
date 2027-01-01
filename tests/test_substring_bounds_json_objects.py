"""Text of the fixes for the defects the conformance suite v0.6.0 exposed, where
the suite does not assert it (see tests/integration/
test_substring_bounds_json_objects.py for execution, and
tests/test_string_functions.py for substring(), charAt(), indexOf() and
lastIndexOf() with bounds that are not literals):

- A comprehension over a JSON array whose schema says its elements are
  objects (``element_type`` json or jsonb) binds each element as a JSON value:
  has() on one key, a field compared with a value, all(); on a json column the
  PostgreSQL functions are the json_ ones.
- An array with elements of text, or of no stated type, still gives text.
- Membership in a list two keys into a json (not jsonb) PostgreSQL column.
"""

from __future__ import annotations

import pytest

from pycel2sql import convert
from pycel2sql._errors import UnsupportedDialectFeatureError
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

PG, MY, SQ, DU, BQ, SP = (
    PostgresDialect(),
    MySQLDialect(),
    SQLiteDialect(),
    DuckDBDialect(),
    BigQueryDialect(),
    SparkDialect(),
)

SCHEMAS = {
    "t": Schema(
        [
            FieldSchema("items", repeated=True, is_json=True, is_jsonb=True, element_type="jsonb"),
            FieldSchema("parts", repeated=True, is_json=True, element_type="json"),
            FieldSchema("tags", repeated=True, is_json=True, is_jsonb=True, element_type="text"),
            FieldSchema("keywords", repeated=True, is_json=True, is_jsonb=True),
            FieldSchema("attrs", is_json=True),
            FieldSchema("name"),
        ]
    )
}


def _convert(cel: str, dialect) -> str:
    return convert(cel, dialect=dialect, schemas=SCHEMAS)


class TestJsonObjectElements:
    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (PG, "EXISTS (SELECT 1 FROM jsonb_array_elements(t.items) AS i WHERE i->'sku' IS NOT NULL)"),
            (
                MY,
                "(SELECT COUNT(*) FROM JSON_TABLE(t.items, '$[*]' COLUMNS(value JSON PATH '$'))"
                " AS i WHERE JSON_CONTAINS_PATH(i.value, 'one', '$.sku')) > 0",
            ),
            (
                SQ,
                "EXISTS (SELECT 1 FROM json_each(t.items) AS i"
                " WHERE CASE WHEN i.type = 'object' THEN json_type(i.value, '$.sku') IS NOT NULL END)",
            ),
            (
                DU,
                "EXISTS (SELECT 1 FROM UNNEST(CAST(t.items AS JSON[])) AS _t(i)"
                " WHERE json_exists(i, '$.sku'))",
            ),
        ],
    )
    def test_has_one_key(self, dialect, expected):
        assert _convert("t.items.exists(i, has(i.sku))", dialect) == expected

    def test_has_one_key_json_column(self):
        assert _convert("t.parts.exists(p, has(p.sku))", PG) == (
            "EXISTS (SELECT 1 FROM json_array_elements(t.parts) AS p WHERE p->'sku' IS NOT NULL)"
        )

    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (
                PG,
                "EXISTS (SELECT 1 FROM jsonb_array_elements(t.items) AS i"
                " WHERE i->'sku'->>'code' = 'A1')",
            ),
            (
                MY,
                "(SELECT COUNT(*) FROM JSON_TABLE(t.items, '$[*]' COLUMNS(value JSON PATH '$'))"
                " AS i WHERE i.value->>'$.sku.code' = 'A1') > 0",
            ),
            (
                DU,
                "EXISTS (SELECT 1 FROM UNNEST(CAST(t.items AS JSON[])) AS _t(i)"
                " WHERE (i->'sku'->>'code') = 'A1')",
            ),
            (
                BQ,
                "EXISTS (SELECT 1 FROM UNNEST(JSON_QUERY_ARRAY(t.items)) AS i"
                " WHERE JSON_VALUE(JSON_QUERY(i, '$.sku'), '$.code') = 'A1')",
            ),
        ],
    )
    def test_field_compared(self, dialect, expected):
        assert _convert('t.items.exists(i, i.sku.code == "A1")', dialect) == expected

    def test_all_json_column(self):
        # all() over a list of objects reading a field of the element
        # (conformance SPEC.md, "Missing keys and JSON null"), guarded as a
        # repeated JSON column ("NULL list columns"). has() away from the top
        # is NULL where the parent is not an object ("has() where CEL fails").
        assert _convert("t.parts.all(p, has(p.sku.code))", PG) == (
            "CASE WHEN t.parts IS NOT NULL THEN FALSE NOT IN (SELECT"
            " CASE WHEN json_typeof(p->'sku') = 'object' THEN p->'sku'->'code' IS NOT NULL END"
            " FROM json_array_elements(t.parts) AS p) END"
        )

    def test_spark_refuses_has_on_elements(self):
        # An object and a string holding JSON text both come out of
        # ARRAY<STRING> as text, so has() of an element's key is refused
        # (conformance v0.34.0, "has() on a loop element").
        with pytest.raises(UnsupportedDialectFeatureError):
            _convert("t.items.exists(i, has(i.sku.code))", SP)

    def test_iteration_variable_scope_ends(self):
        # Outside the comprehension a name is no longer a JSON element.
        sql = _convert('t.items.exists(i, has(i.sku)) && t.tags.exists(i, i == "x")', PG)
        assert sql == (
            "EXISTS (SELECT 1 FROM jsonb_array_elements(t.items) AS i WHERE i->'sku' IS NOT NULL)"
            " AND EXISTS (SELECT 1 FROM jsonb_array_elements_text(t.tags) AS i WHERE i = 'x')"
        )


class TestTextElementsUnchanged:
    @pytest.mark.parametrize("column", ["tags", "keywords"])
    def test_text_or_untyped(self, column):
        assert _convert(f't.{column}.exists(k, k == "x")', PG) == (
            f"EXISTS (SELECT 1 FROM jsonb_array_elements_text(t.{column}) AS k WHERE k = 'x')"
        )
        assert _convert(f't.{column}.exists(k, k == "x")', DU) == (
            f"EXISTS (SELECT 1 FROM UNNEST(CAST(t.{column} AS VARCHAR[])) AS _t(k) WHERE k = 'x')"
        )


class TestNestedMembershipJsonColumn:
    def test_json_column_uses_json_functions(self):
        assert _convert('"m" in t.attrs.specs.finishes', PG) == (
            "CASE json_typeof(t.attrs->'specs'->'finishes') WHEN 'array' THEN"
            " 'm' = ANY(ARRAY(SELECT json_array_elements_text(t.attrs->'specs'->'finishes')))"
            " WHEN 'object' THEN t.attrs->'specs'->'finishes'->'m' IS NOT NULL END"
        )

    def test_json_variable_stays_jsonb(self):
        assert convert('"m" in doc.specs.finishes', json_variables={"doc"}) == (
            "'m' = ANY(ARRAY(SELECT jsonb_array_elements_text(doc->'specs'->'finishes')))"
        )
