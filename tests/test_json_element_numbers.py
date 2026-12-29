"""Text of the fix for the defect the conformance suite v0.8.0 exposed, where
the suite does not assert it (see tests/integration/test_json_element_numbers.py
for execution):

A JSON value of CEL type ``dyn`` read as text (a field of a JSON column, or of
the iteration variable of a comprehension over a JSON list of objects) is a
JSON number (``Dialect.write_json_number``) when it is compared with a number,
is an operand of ``+``/``-`` with one, or is an operand of ``*``, ``/`` or unary
minus, which CEL defines only for numbers. Under ``*``, ``/`` and unary minus a
JSON number is parenthesized on every dialect (SPEC.md, "JSON numbers").
"""

from __future__ import annotations

import pytest

from pycel2sql import convert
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
            FieldSchema(
                "items", repeated=True, is_json=True, is_jsonb=True, element_type="jsonb"
            ),
        ]
    )
}


def _sql(cel: str, dialect=PG) -> str:
    return convert(cel, dialect=dialect, schemas=SCHEMAS)


class TestJsonColumnField:
    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (PG, "((t.meta->>'qty')::numeric) * 1.5 > 5"),
            (MY, "((t.meta->>'$.qty') + 0) * 1.5 > 5"),
            (SQ, "((json_extract(t.meta, '$.qty')) + 0) * 1.5 > 5"),
            (DU, "((t.meta->>'qty')::DOUBLE) * 1.5 > 5"),
            (BQ, "(CAST(JSON_VALUE(t.meta, '$.qty') AS FLOAT64)) * 1.5 > 5"),
            (SP, "((get_json_object(t.meta, '$.qty')) + 0) * 1.5 > 5"),
        ],
    )
    def test_product(self, dialect, expected):
        assert _sql("t.meta.qty * 1.5 > 5", dialect) == expected

    def test_division_and_negation(self):
        assert _sql("t.meta.qty / 2.0 > -t.meta.min") == (
            "((t.meta->>'qty')::numeric) / 2.0 > -((t.meta->>'min')::numeric)"
        )

    def test_comparison_bigquery(self):
        # write_json_number, as for a JSON variable's number: no inner parentheses.
        assert _sql("t.meta.qty > 5", BQ) == "CAST(JSON_VALUE(t.meta, '$.qty') AS FLOAT64) > 5"

    def test_string_comparison_stays_text(self):
        assert _sql('t.meta.brand == "Acme"') == "t.meta->>'brand' = 'Acme'"


class TestElementField:
    @pytest.mark.parametrize(
        ("cel", "condition"),
        [
            ("5 < i.qty", "5 < (i->>'qty')::numeric"),
            ("i.qty > -1", "(i->>'qty')::numeric > -1"),
            ("i.qty + 1.0 > 5.0", "(i->>'qty')::numeric + 1.0 > 5.0"),
            ("10.0 - i.qty > 5.0", "10.0 - (i->>'qty')::numeric > 5.0"),
            ("-i.qty < -5.0", "-((i->>'qty')::numeric) < -5.0"),
            ("i.qty > 2.0 * 3.0", "(i->>'qty')::numeric > 2.0 * 3.0"),
            ("i.qty * 2.0 > i.min", "((i->>'qty')::numeric) * 2.0 > (i->>'min')::numeric"),
        ],
    )
    def test_number(self, cel, condition):
        assert _sql(f"t.items.exists(i, {cel})") == (
            f"EXISTS (SELECT 1 FROM jsonb_array_elements(t.items) AS i WHERE {condition})"
        )

    @pytest.mark.parametrize(
        ("cel", "condition"),
        [
            # Nothing says either is a number. Both may be JSON null: the
            # two-values form (v0.25.0).
            (
                "i.qty == i.min",
                "CASE WHEN jsonb_typeof(i->'qty') = 'null' OR jsonb_typeof(i->'min') = 'null'"
                " THEN jsonb_typeof(i->'qty') = 'null' AND jsonb_typeof(i->'min') = 'null'"
                " ELSE i->>'qty' = i->>'min' END",
            ),
            ('i.color == "red"', "i->>'color' = 'red'"),
        ],
    )
    def test_not_a_number(self, cel, condition):
        assert _sql(f"t.items.exists(i, {cel})") == (
            f"EXISTS (SELECT 1 FROM jsonb_array_elements(t.items) AS i WHERE {condition})"
        )

    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (MY, "-((i.value->>'$.qty') + 0) < -5.0"),
            (DU, "-((i->>'qty')::DOUBLE) < -5.0"),
            (BQ, "-(CAST(JSON_VALUE(i, '$.qty') AS FLOAT64)) < -5.0"),
        ],
    )
    def test_negation(self, dialect, expected):
        assert expected in _sql("t.items.exists(i, -i.qty < -5.0)", dialect)

