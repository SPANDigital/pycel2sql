"""The rules conformance suite v0.14.0 added, in forms the suite has no case
for. tests/integration/test_conditionals_dyn_size.py executes them.

- SPEC.md "Conditionals": ``c ? a : b`` is ``CASE c WHEN TRUE THEN a WHEN
  FALSE THEN b END``, NULL where ``c`` is; on OpenSearch an ``exists()`` over
  a list held in a field has no value, and fails wherever it is one.
- SPEC.md "JSON lists", ``size()``: ``size()`` of a dyn JSON value is the
  length of the JSON array.

The MySQL any-of rule (SPEC.md "Missing keys and JSON null") is in
tests/test_missing_keys_json_null.py.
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

SCHEMAS = {
    "t": Schema(
        [
            FieldSchema("name"),
            FieldSchema("age", type="int"),
            FieldSchema("adult", type="bool"),
            FieldSchema("tags", type="list<string>", repeated=True),
            FieldSchema("meta", is_json=True, is_jsonb=True),
        ]
    )
}


def _convert(cel: str, dialect, **kwargs) -> str:  # type: ignore[no-untyped-def]
    return convert(cel, dialect=dialect, schemas=SCHEMAS, **kwargs)


class TestConditionals:
    @pytest.mark.parametrize(
        ("cel", "want"),
        [
            # The condition is written once, below the top; a nested
            # conditional is a CASE in a CASE.
            (
                't.adult ? (t.age > 30 ? "a" : "b") : "c"',
                "CASE t.adult WHEN TRUE THEN (CASE t.age > 30 WHEN TRUE THEN 'a'"
                " WHEN FALSE THEN 'b' END) WHEN FALSE THEN 'c' END",
            ),
            (
                '!t.adult || t.name == "x" ? 1 : 2',
                "CASE NOT t.adult OR t.name IS NOT DISTINCT FROM 'x' WHEN TRUE THEN 1 WHEN FALSE THEN 2 END",
            ),
        ],
    )
    def test_case_on_the_condition(self, cel, want):
        assert _convert(cel, PostgresDialect()) == want

    @pytest.mark.parametrize(
        "dialect",
        [
            PostgresDialect(),
            MySQLDialect(),
            SQLiteDialect(),
            DuckDBDialect(),
            BigQueryDialect(),
            SparkDialect(),
            OpenSearchDialect(),
        ],
    )
    def test_true_and_false_on_every_dialect(self, dialect):
        assert _convert("t.age > 1 ? 1 : 2", dialect) == (
            "CASE t.age > 1 WHEN TRUE THEN 1 WHEN FALSE THEN 2 END"
        )


class TestOpenSearchExistsAsAValue:
    @pytest.mark.parametrize(
        "cel",
        [
            # The condition of a conditional, also under ! or &&.
            't.tags.exists(x, x == "a") ? 1 : 0',
            '!t.tags.exists(x, x == "a") ? 1 : 0',
            't.tags.exists(x, x == "a") && t.age > 1 ? 1 : 0',
            # A branch of a conditional: the CASE runs as a script.
            't.age > 1 ? t.tags.exists(x, x == "a") : false',
            # An operand of a comparison, also inside a group.
            't.tags.exists(x, x == "a") == false',
            '(t.tags.exists(x, x == "a") || t.adult) == true',
        ],
    )
    def test_fails(self, cel):
        with pytest.raises(UnsupportedDialectFeatureError):
            _convert(cel, OpenSearchDialect())

    @pytest.mark.parametrize(
        ("cel", "want"),
        [
            # A condition, run as a query.
            ('t.tags.exists(x, x == "a")', "t.tags = 'a'"),
            ('t.tags.exists(x, x == "a") || t.age > 1', "t.tags = 'a' OR t.age > 1"),
            # Over a list literal it is an OR of comparisons, a value.
            (
                "[1, 2].exists(x, x == t.age) ? 1 : 0",
                "CASE (1 = t.age OR 2 = t.age) WHEN TRUE THEN 1 WHEN FALSE THEN 0 END",
            ),
        ],
    )
    def test_keeps_its_form(self, cel, want):
        assert _convert(cel, OpenSearchDialect()) == want


class TestSizeOfDynJsonList:
    @pytest.mark.parametrize(
        ("dialect", "want"),
        [
            (PostgresDialect(), "jsonb_array_length(t.meta->'a'->'b') = 2"),
            (MySQLDialect(), "JSON_LENGTH(t.meta->'$.a.b') = 2"),
            (
                SQLiteDialect(),
                "json_array_length(json_extract(json_extract(t.meta, '$.a'), '$.b')) = 2",
            ),
            (DuckDBDialect(), "json_array_length((t.meta->'a'->'b')) = 2"),
            (
                BigQueryDialect(),
                "ARRAY_LENGTH(JSON_QUERY_ARRAY(JSON_QUERY(JSON_QUERY(t.meta, '$.a'), '$.b')))"
                " = 2",
            ),
            (
                SparkDialect(),
                "array_size(from_json(get_json_object(get_json_object(t.meta, '$.a'), '$.b'),"
                " 'ARRAY<STRING>')) = 2",
            ),
        ],
    )
    def test_method_form_on_a_chain(self, dialect, want):
        assert _convert("t.meta.a.b.size() == 2", dialect) == want

    def test_opensearch_fails(self):
        with pytest.raises(UnsupportedDialectFeatureError):
            _convert("size(t.meta.labels) == 0", OpenSearchDialect())

    def test_json_variable_of_dyn_values(self):
        assert convert(
            "size(doc.labels) == 0", json_variables={"doc": "dyn"}
        ) == "jsonb_array_length(doc->'labels') = 0"

    def test_json_variable_of_string_values_keeps_the_string_length(self):
        assert convert(
            "size(doc.title) == 4", json_variables={"doc": "string"}
        ) == "LENGTH(doc->>'title') = 4"
