"""Text of the fixes for the defects the conformance suite v0.5.0 exposed,
where the suite does not assert it (see tests/integration/
test_json_values_comprehensions.py for execution):

- JSON numbers: ``json_variables`` given as a mapping to the value type; a
  double or uint value; a JSON number under ``* /`` and unary minus, which is
  parenthesized on every dialect (since the v0.8.0 sync; MySQL, SQLite and
  Spark need it for their ``(x) + 0`` form).
- has() on a path of two or more keys of a JSON variable, and on a json (not
  jsonb) PostgreSQL column.
- size() and comprehensions over a JSON array column.
- MySQL: map() with a filter, and map() over map(), as a comprehension source.
- PostgreSQL: a two-step JSON access on the right of ``||``.
- startsWith() / endsWith() with an argument that is not a literal.
- indexOf() with an offset and lastIndexOf() on SQLite and BigQuery.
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
            FieldSchema("jtags", repeated=True, is_json=True, is_jsonb=True, element_type="text"),
            FieldSchema("meta", is_json=True),
            FieldSchema("name"),
        ]
    )
}


class TestJsonNumbers:
    def test_names_only_stay_text(self):
        # Without value types nothing is known about the values.
        assert convert("m.k > 1", json_variables={"m"}) == "m->>'k' > 1"

    @pytest.mark.parametrize("value_type", ["int", "double"])
    def test_number_types(self, value_type):
        assert (
            convert("m.k == 1", json_variables={"m": value_type}) == "(m->>'k')::numeric = 1"
        )

    def test_uint_is_an_exact_numeric(self):
        # A JSON uint may exceed 2^63 - 1 (SPEC.md, "JSON uints").
        assert (
            convert("m.k == 1u", json_variables={"m": "uint"}) == "CAST(m->>'k' AS NUMERIC) = 1"
        )

    def test_string_and_list_values_are_not_numbers(self):
        jv = {"m": "string", "d": "list<string>"}
        assert convert('m.k == "1"', json_variables=jv) == "m->>'k' = '1'"
        assert convert('d.k == "1"', json_variables=jv) == "d->>'k' = '1'"

    def test_bracket_access(self):
        assert convert('m["k"] > 1', json_variables={"m": "int"}) == "(m->>'k')::numeric > 1"

    def test_nested_path_is_not_typed(self):
        # The type is that of the variable's values, one key deep.
        assert convert("m.a.b > 1", json_variables={"m": "int"}) == "m->'a'->>'b' > 1"

    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (PG, "((m->>'k')::numeric) * 2 > -((m->>'k')::numeric)"),
            (MY, "((m->>'$.k') + 0) * 2 > -((m->>'$.k') + 0)"),
            (SQ, "((json_extract(m, '$.k')) + 0) * 2 > -((json_extract(m, '$.k')) + 0)"),
            (DU, "((m->>'k')::DOUBLE) * 2 > -((m->>'k')::DOUBLE)"),
            (
                BQ,
                "(CAST(JSON_VALUE(m, '$.k') AS FLOAT64)) * 2 > -(CAST(JSON_VALUE(m, '$.k') AS FLOAT64))",
            ),
            (SP, "((get_json_object(m, '$.k')) + 0) * 2 > -((get_json_object(m, '$.k')) + 0)"),
        ],
    )
    def test_product_and_negation(self, dialect, expected):
        assert convert("m.k * 2 > -m.k", dialect=dialect, json_variables={"m": "int"}) == expected

    def test_division(self):
        assert (
            convert("m.k / 2 == 1", dialect=MY, json_variables={"m": "int"})
            == "CAST(m->>'$.k' AS SIGNED) DIV 2 = 1"
        )


class TestJsonPathExistence:
    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (PG, "jsonb_extract_path(obj, 'a', 'b') IS NOT NULL"),
            (MY, "JSON_CONTAINS_PATH(obj, 'one', '$.a.b')"),
            (SQ, "json_type(obj, '$.a.b') IS NOT NULL"),
            (DU, "json_exists(obj, '$.a.b')"),
        ],
    )
    def test_json_variable(self, dialect, expected):
        assert convert("has(obj.a.b)", dialect=dialect, json_variables={"obj"}) == expected

    def test_three_keys_on_json_column(self):
        # A json (not jsonb) PostgreSQL column: the path as JSON, with ->.
        assert (
            convert("has(t.meta.a.b.c)", schemas=SCHEMAS)
            == "t.meta->'a'->'b'->'c' IS NOT NULL"
        )

    def test_single_key_unchanged(self):
        assert convert("has(obj.a)", json_variables={"obj"}) == "obj->'a' IS NOT NULL"


class TestJsonArrayColumn:
    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            # No COALESCE: an empty JSON array has length 0 (conformance
            # SPEC.md, "Missing keys and JSON null").
            (PG, "jsonb_array_length(t.jtags) = 2"),
            (MY, "JSON_LENGTH(t.jtags) = 2"),
            (SQ, "json_array_length(t.jtags) = 2"),
            (DU, "json_array_length(t.jtags) = 2"),
            (BQ, "ARRAY_LENGTH(JSON_QUERY_ARRAY(t.jtags)) = 2"),
            (SP, "array_size(from_json(t.jtags, 'ARRAY<STRING>')) = 2"),
        ],
    )
    def test_size(self, dialect, expected):
        assert convert("size(t.jtags) == 2", dialect=dialect, schemas=SCHEMAS) == expected

    def test_exists_one_over_json_list(self):
        assert convert(
            'doc.labels.exists_one(l, l == "x")', dialect=DU, json_variables={"doc": "list<string>"}
        ) == (
            "(SELECT COUNT(*) FROM UNNEST(CAST(doc->'labels' AS VARCHAR[])) AS _t(l)"
            " WHERE l = 'x') = 1"
        )

    def test_filter_over_json_array_column(self):
        assert convert('t.jtags.filter(x, x != "a")', schemas=SCHEMAS) == (
            "ARRAY(SELECT x FROM jsonb_array_elements_text(t.jtags) AS x WHERE x IS DISTINCT FROM 'a')"
        )


class TestMySQLComprehensionOverResult:
    def test_map_with_filter(self):
        cel = 'string_list.map(x, x != "z", x + "!").exists(y, y == "a!")'
        assert convert(cel, dialect=MY) == (
            "(SELECT COUNT(*) FROM (SELECT CONCAT(x.value, '!') AS value FROM"
            " JSON_TABLE(string_list, '$[*]' COLUMNS(value TEXT PATH '$')) AS x"
            " WHERE NOT (x.value <=> 'z')) AS y WHERE y.value = 'a!') > 0"
        )

    def test_map_over_map(self):
        cel = 'string_list.map(x, x + "!").map(y, y + "?").all(z, z != "")'
        assert convert(cel, dialect=MY) == (
            "(SELECT COUNT(*) FROM (SELECT CONCAT(y.value, '?') AS value FROM"
            " (SELECT CONCAT(x.value, '!') AS value FROM JSON_TABLE(string_list, '$[*]'"
            " COLUMNS(value TEXT PATH '$')) AS x) AS y) AS z WHERE NOT (NOT (z.value <=> ''))) = 0"
        )

    def test_nesting_limit_counts_the_derived_table(self):
        cel = (
            "a.exists(x, b.exists(y, c.map(z, z).exists(w, w == x)))"
        )
        with pytest.raises(Exception, match="comprehension nesting depth exceeded"):
            convert(cel, dialect=MY)


class TestConcatRightOperand:
    def test_two_step_json_access(self):
        assert (
            convert('"x" + page.a.b == "xy"', json_variables={"page"})
            == "'x' || (page->'a'->>'b') = 'xy'"
        )


class TestLikeWithExpression:
    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (PG, "name LIKE '%' || REPLACE(REPLACE(REPLACE(t.name, '\\', '\\\\'), '%', '\\%'),"
                 " '_', '\\_') ESCAPE E'\\\\'"),
            (MY, "name LIKE CONCAT('%', REPLACE(REPLACE(REPLACE(t.name, '\\\\', '\\\\\\\\'),"
                 " '%', '\\\\%'), '_', '\\\\_')) ESCAPE '\\\\'"),
            (BQ, "name LIKE '%' || REPLACE(REPLACE(REPLACE(t.name, '\\\\', '\\\\\\\\'),"
                 " '%', '\\\\%'), '_', '\\\\_')"),
        ],
    )
    def test_ends_with_column(self, dialect, expected):
        assert convert("name.endsWith(t.name)", dialect=dialect, schemas=SCHEMAS) == expected

    def test_non_string_literal_rejected(self):
        with pytest.raises(Exception, match="requires a string argument"):
            convert("name.startsWith(1)")


class TestStringPosition:
    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (SQ, "CASE WHEN INSTR(SUBSTRING(name, 2), 'o') > 0"
                 " THEN INSTR(SUBSTRING(name, 2), 'o') + 1 - 1 ELSE -1 END = 2"),
            (BQ, "CASE WHEN STRPOS(SUBSTRING(name, 2), 'o') > 0"
                 " THEN STRPOS(SUBSTRING(name, 2), 'o') + 1 - 1 ELSE -1 END = 2"),
        ],
    )
    def test_index_of_offset(self, dialect, expected):
        assert convert('name.indexOf("o", 1) == 2', dialect=dialect) == expected

    def test_last_index_of_bigquery(self):
        assert convert('name.lastIndexOf("o") == 1', dialect=BQ) == (
            "CASE WHEN STRPOS(REVERSE(name), REVERSE('o')) > 0 THEN LENGTH(name)"
            " - STRPOS(REVERSE(name), REVERSE('o')) - LENGTH('o') + 1 ELSE -1 END = 1"
        )

    def test_last_index_of_sqlite_unsupported(self):
        # SQLite has no REVERSE.
        with pytest.raises(UnsupportedDialectFeatureError):
            convert('name.lastIndexOf("o") == 1', dialect=SQ)
