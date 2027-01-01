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
            # all() over a list read from a JSON key is guarded, over a list of
            # objects is FALSE NOT IN (SELECT pred ...), and == of a field
            # there tests for JSON null (conformance SPEC.md, "Missing keys and
            # JSON null").
            (
                PG,
                "CASE WHEN t.meta->'variants' IS NOT NULL THEN FALSE NOT IN (SELECT CASE WHEN"
                " jsonb_typeof(v->'color') = 'null' THEN FALSE ELSE v->>'color' = 'red' END"
                " FROM jsonb_array_elements(t.meta->'variants') AS v) END",
            ),
            (
                MY,
                "CASE WHEN t.meta->'$.variants' IS NOT NULL THEN FALSE NOT IN (SELECT CASE WHEN"
                " JSON_TYPE(v.value->'$.color') = 'NULL' THEN FALSE ELSE v.value->>'$.color'"
                " = 'red' END FROM JSON_TABLE(t.meta->>'$.variants', '$[*]'"
                " COLUMNS(value JSON PATH '$')) AS v) END",
            ),
            (
                SQ,
                "CASE WHEN json_extract(t.meta, '$.variants') IS NOT NULL THEN FALSE NOT IN"
                " (SELECT CASE WHEN json_type(v.value, '$.color') = 'null' THEN FALSE ELSE"
                " json_extract(v.value, '$.color') = 'red' END FROM"
                " json_each(json_extract(t.meta, '$.variants')) AS v) END",
            ),
            (
                DU,
                "CASE WHEN (t.meta->'variants') IS NOT NULL THEN FALSE NOT IN (SELECT CASE WHEN"
                " json_type(v->'color') = 'NULL' THEN FALSE ELSE (v->>'color') = 'red' END"
                " FROM UNNEST(CAST(t.meta->'variants' AS JSON[])) AS _t(v)) END",
            ),
            (
                BQ,
                "CASE WHEN JSON_QUERY(t.meta, '$.variants') IS NOT NULL THEN FALSE NOT IN"
                " (SELECT CASE WHEN JSON_TYPE(JSON_QUERY(v, '$.color')) = 'null' THEN FALSE"
                " ELSE JSON_VALUE(v, '$.color') = 'red' END FROM"
                " UNNEST(JSON_QUERY_ARRAY(JSON_QUERY(t.meta, '$.variants'))) AS v) END",
            ),
            (
                SP,
                # forall() is NULL for a NULL array: no list guard.
                "forall(from_json(get_json_object(t.meta, '$.variants'), 'ARRAY<STRING>'),"
                " v -> CASE WHEN is_variant_null(variant_get(parse_json(v), '$.color'))"
                " THEN FALSE ELSE get_json_object(v, '$.color') = 'red' END)",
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
                # has() away from the top is NULL where v is not an object
                # (conformance SPEC.md, "has() where CEL fails").
                "(SELECT CASE WHEN COUNT(*) = COUNT(CASE WHEN jsonb_typeof(v) = 'object'"
                " THEN v->'sku' IS NOT NULL END) THEN COUNT(CASE WHEN CASE WHEN jsonb_typeof(v) ="
                " 'object' THEN v->'sku' IS NOT NULL END THEN 1 END) = 1 END"
                " FROM jsonb_array_elements(t.meta->'variants') AS v)",
            ),
            (
                MY,
                "(SELECT CASE WHEN COUNT(*) = COUNT(CASE WHEN JSON_TYPE(v.value) = 'OBJECT'"
                " THEN JSON_CONTAINS_PATH(v.value, 'one', '$.sku') END) THEN COUNT(CASE WHEN"
                " CASE WHEN JSON_TYPE(v.value) = 'OBJECT' THEN JSON_CONTAINS_PATH(v.value,"
                " 'one', '$.sku') END THEN 1 END) = 1 END FROM JSON_TABLE(t.meta->>'$.variants', '$[*]'"
                " COLUMNS(value JSON PATH '$')) AS v)",
            ),
            (
                DU,
                "(SELECT CASE WHEN COUNT(*) = COUNT(CASE WHEN json_type(v) = 'OBJECT' THEN"
                " json_exists(v, '$.sku') END) THEN COUNT(CASE WHEN CASE WHEN json_type(v) ="
                " 'OBJECT' THEN json_exists(v, '$.sku') END THEN 1 END) = 1 END"
                " FROM UNNEST(CAST(t.meta->'variants' AS JSON[])) AS _t(v))",
            ),
        ],
    )
    def test_exists_one_has(self, dialect, expected):
        assert _convert("t.meta.variants.exists_one(v, has(v.sku))", dialect) == expected

    def test_filter_gives_json_elements(self):
        assert _convert("t.meta.variants.filter(v, has(v.sku))", PG) == (
            "ARRAY(SELECT v FROM jsonb_array_elements(t.meta->'variants') AS v WHERE v->'sku' IS NOT NULL)"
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
        # one does. The l the second exists() reads is a variable, so on
        # PostgreSQL the first names its column: AS l(l). A column beside a
        # field of a JSON element takes the two-values JSON-null form
        # (v0.25.0).
        assert _convert(
            't.meta.labels.exists(l, l == "a") && t.meta.variants.exists(v, v.color == l)', PG
        ) == (
            "EXISTS (SELECT 1 FROM jsonb_array_elements_text(t.meta->'labels') AS l(l)"
            " WHERE l = 'a') AND EXISTS (SELECT 1 FROM jsonb_array_elements(t.meta->'variants')"
            " AS v WHERE CASE WHEN jsonb_typeof(v->'color') = 'null' OR l IS NULL THEN"
            " jsonb_typeof(v->'color') = 'null' AND l IS NULL ELSE v->>'color' = l END)"
        )


class TestDuckDBComprehensionConditionIsWhole:
    def test_typed_object_array(self):
        assert _convert('t.items.exists(i, i.color == "red")', DU) == (
            "EXISTS (SELECT 1 FROM UNNEST(CAST(t.items AS JSON[])) AS _t(i)"
            " WHERE i->>'color' = 'red')"
        )

    def test_all_like(self):
        # all() over a list of objects selects its predicate, which is then a
        # value, not a whole condition: the access is parenthesized. The
        # repeated JSON column is guarded (SPEC.md, "NULL list columns").
        assert _convert('t.items.all(i, i.name.startsWith("a"))', DU) == (
            "CASE WHEN t.items IS NOT NULL THEN FALSE NOT IN (SELECT (i->>'name') LIKE 'a%'"
            " ESCAPE '\\' FROM UNNEST(CAST(t.items AS JSON[])) AS _t(i)) END"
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
