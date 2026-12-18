"""Text of the fixes for the defects the conformance suite v0.7.0 exposed, where
the suite does not assert it (see tests/integration/
test_dyn_json_lists_index_of.py for execution):

- A comprehension over a list held in JSON whose type says nothing of its
  elements (a ``dyn`` list under a JSON column, a list under a JSON variable)
  binds each element as a JSON value as soon as the body reads a field of the
  iteration variable: all(), exists_one(), map(), filter(), a bracketed key,
  a path of two keys. Without a field read the elements stay text.
- On DuckDB the condition of a comprehension's subquery (after ``WHERE``, or
  inside ``NOT (...)`` for all()) is a whole condition: a single-step JSON
  access on the left of a comparison or LIKE is not parenthesised.
- indexOf() with a negative literal offset is an error.
"""

from __future__ import annotations

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import InvalidArgumentsError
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
            FieldSchema("meta", is_json=True, is_jsonb=True),
            FieldSchema("attrs", is_json=True),
            FieldSchema("items", repeated=True, is_json=True, is_jsonb=True, element_type="jsonb"),
            FieldSchema("name"),
        ]
    )
}


def _convert(cel: str, dialect) -> str:
    return convert(cel, dialect=dialect, schemas=SCHEMAS)


class TestDynListOfObjects:
    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (
                PG,
                "NOT EXISTS (SELECT 1 FROM jsonb_array_elements(t.meta->'variants') AS v"
                " WHERE NOT (v->>'color' = 'red'))",
            ),
            (
                MY,
                "(SELECT COUNT(*) FROM JSON_TABLE(t.meta->>'$.variants', '$[*]'"
                " COLUMNS(value JSON PATH '$')) AS v WHERE NOT (v.value->>'$.color' = 'red')) = 0",
            ),
            (
                SQ,
                "NOT EXISTS (SELECT 1 FROM json_each(json_extract(t.meta, '$.variants')) AS v"
                " WHERE NOT (json_extract(v.value, '$.color') = 'red'))",
            ),
            (
                DU,
                "NOT EXISTS (SELECT 1 FROM UNNEST(CAST(t.meta->'variants' AS JSON[])) AS _t(v)"
                " WHERE NOT (v->>'color' = 'red'))",
            ),
            (
                BQ,
                "NOT EXISTS (SELECT 1 FROM UNNEST(JSON_QUERY_ARRAY(JSON_QUERY(t.meta,"
                " '$.variants'))) AS v WHERE NOT (JSON_VALUE(v, '$.color') = 'red'))",
            ),
            (
                SP,
                "NOT EXISTS (SELECT 1 FROM EXPLODE(from_json(get_json_object(t.meta,"
                " '$.variants'), 'ARRAY<STRING>')) AS v"
                " WHERE NOT (get_json_object(v, '$.color') = 'red'))",
            ),
        ],
    )
    def test_all(self, dialect, expected):
        assert _convert('t.meta.variants.all(v, v.color == "red")', dialect) == expected

    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (PG, "ARRAY(SELECT v->>'color' FROM jsonb_array_elements(t.meta->'variants') AS v)"),
            (
                MY,
                "(SELECT JSON_ARRAYAGG(v.value->>'$.color') FROM JSON_TABLE(t.meta->>'$.variants',"
                " '$[*]' COLUMNS(value JSON PATH '$')) AS v)",
            ),
            (
                SQ,
                "(SELECT json_group_array(json_extract(v.value, '$.color'))"
                " FROM json_each(json_extract(t.meta, '$.variants')) AS v)",
            ),
            (DU, "ARRAY(SELECT v->>'color' FROM UNNEST(CAST(t.meta->'variants' AS JSON[])) AS _t(v))"),
        ],
    )
    def test_map(self, dialect, expected):
        assert _convert("t.meta.variants.map(v, v.color)", dialect) == expected

    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (
                PG,
                "(SELECT COUNT(*) FROM jsonb_array_elements(t.meta->'variants') AS v"
                " WHERE v ? 'sku') = 1",
            ),
            (
                MY,
                "(SELECT COUNT(*) FROM JSON_TABLE(t.meta->>'$.variants', '$[*]'"
                " COLUMNS(value JSON PATH '$')) AS v"
                " WHERE JSON_CONTAINS_PATH(v.value, 'one', '$.sku')) = 1",
            ),
            (
                DU,
                "(SELECT COUNT(*) FROM UNNEST(CAST(t.meta->'variants' AS JSON[])) AS _t(v)"
                " WHERE json_exists(v, '$.sku')) = 1",
            ),
        ],
    )
    def test_exists_one_has(self, dialect, expected):
        assert _convert("t.meta.variants.exists_one(v, has(v.sku))", dialect) == expected

    def test_filter_gives_json_elements(self):
        assert _convert("t.meta.variants.filter(v, has(v.sku))", PG) == (
            "ARRAY(SELECT v FROM jsonb_array_elements(t.meta->'variants') AS v WHERE v ? 'sku')"
        )

    def test_bracketed_key(self):
        assert _convert('t.meta.variants.exists(v, v["color"] == "red")', PG) == (
            "EXISTS (SELECT 1 FROM jsonb_array_elements(t.meta->'variants') AS v"
            " WHERE v->>'color' = 'red')"
        )

    def test_path_on_json_column(self):
        assert _convert('t.attrs.variants.exists(v, v.sku.code == "A1")', PG) == (
            "EXISTS (SELECT 1 FROM json_array_elements(t.attrs->'variants') AS v"
            " WHERE v->'sku'->>'code' = 'A1')"
        )

    def test_list_under_json_variable(self):
        assert convert('doc.variants.exists(v, v.color == "red")', json_variables={"doc"}) == (
            "EXISTS (SELECT 1 FROM jsonb_array_elements(doc->'variants') AS v"
            " WHERE v->>'color' = 'red')"
        )

    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (
                PG,
                "EXISTS (SELECT 1 FROM jsonb_array_elements_text(t.meta->'labels') AS l"
                " WHERE l = 'new')",
            ),
            (
                MY,
                "(SELECT COUNT(*) FROM JSON_TABLE(t.meta->>'$.labels', '$[*]'"
                " COLUMNS(value TEXT PATH '$')) AS l WHERE l.value = 'new') > 0",
            ),
            (
                DU,
                "EXISTS (SELECT 1 FROM UNNEST(CAST(t.meta->'labels' AS VARCHAR[])) AS _t(l)"
                " WHERE l = 'new')",
            ),
        ],
    )
    def test_no_field_read_stays_text(self, dialect, expected):
        assert _convert('t.meta.labels.exists(l, l == "new")', dialect) == expected

    def test_iteration_variable_scope_ends(self):
        # The outer variable reads no field, so its list stays text; the inner
        # one does.
        assert _convert(
            't.meta.labels.exists(l, l == "a") && t.meta.variants.exists(v, v.color == l)', PG
        ) == (
            "EXISTS (SELECT 1 FROM jsonb_array_elements_text(t.meta->'labels') AS l"
            " WHERE l = 'a') AND EXISTS (SELECT 1 FROM jsonb_array_elements(t.meta->'variants')"
            " AS v WHERE v->>'color' = l)"
        )


class TestDuckDBComprehensionConditionIsWhole:
    def test_typed_object_array(self):
        assert _convert('t.items.exists(i, i.color == "red")', DU) == (
            "EXISTS (SELECT 1 FROM UNNEST(CAST(t.items AS JSON[])) AS _t(i)"
            " WHERE i->>'color' = 'red')"
        )

    def test_all_like(self):
        assert _convert('t.items.all(i, i.name.startsWith("a"))', DU) == (
            "NOT EXISTS (SELECT 1 FROM UNNEST(CAST(t.items AS JSON[])) AS _t(i)"
            " WHERE NOT (i->>'name' LIKE 'a%' ESCAPE '\\'))"
        )

    def test_compound_condition_keeps_parentheses(self):
        # Only a comparison that is the whole condition goes bare.
        assert _convert('t.items.exists(i, i.color == "red" || i.color == "blue")', DU) == (
            "EXISTS (SELECT 1 FROM UNNEST(CAST(t.items AS JSON[])) AS _t(i)"
            " WHERE (i->>'color') = 'red' OR (i->>'color') = 'blue')"
        )

    def test_value_on_the_left_keeps_parentheses(self):
        assert _convert('t.items.exists(i, "red" == i.color)', DU) == (
            "EXISTS (SELECT 1 FROM UNNEST(CAST(t.items AS JSON[])) AS _t(i)"
            " WHERE 'red' = (i->>'color'))"
        )


class TestIndexOfNegativeOffset:
    @pytest.mark.parametrize("dialect", [PG, MY, SQ, DU, BQ, SP])
    def test_literal_rejected(self, dialect):
        with pytest.raises(InvalidArgumentsError, match="must not be negative"):
            _convert('t.name.indexOf("a", -1) == 0', dialect)
        with pytest.raises(InvalidArgumentsError, match="must not be negative"):
            convert_parameterized('t.name.indexOf("a", -2) == 0', dialect=dialect, schemas=SCHEMAS)

    def test_zero_accepted(self):
        assert "SUBSTRING(t.name, 1)" in _convert('t.name.indexOf("a", 0) == 0', PG)
