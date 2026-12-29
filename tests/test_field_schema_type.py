"""``FieldSchema.type`` is None by default: no declared type. Since v0.24.0
a text-family type makes ``+`` a string concatenation, so the old default,
``"text"``, made every column declared without a type a string."""

from __future__ import annotations

from pycel2sql import convert
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

def test_field_schema_type_defaults_to_none() -> None:
    assert FieldSchema(name="a").type is None


def test_untyped_columns_are_not_strings() -> None:
    schemas = {"t": Schema([FieldSchema(name="a"), FieldSchema(name="b")])}
    assert convert("t.a + t.b == 3", schemas=schemas) == "t.a + t.b = 3"
    # A string operand still makes + a concatenation.
    assert convert('t.a + "x" == "yx"', schemas=schemas) == "t.a || 'x' = 'yx'"
    # A declared text column is a string, as before.
    text = {"t": Schema([FieldSchema(name="a", type="text"), FieldSchema(name="b", type="text")])}
    assert convert("t.a + t.b == 'x'", schemas=text) == "t.a || t.b = 'x'"


def test_untyped_column_named_like_a_timestamp() -> None:
    # No declared type: the name says it is a timestamp, as for a column no
    # schema declares.
    schemas = {"t": Schema([FieldSchema(name="created_at"), FieldSchema(name="updated_at")])}
    assert convert(
        "t.created_at < t.updated_at", dialect=SQLiteDialect(), schemas=schemas
    ) == "julianday(t.created_at) < julianday(t.updated_at)"
    # Declared text, neither is one.
    text = {
        "t": Schema(
            [FieldSchema(name="created_at", type="text"), FieldSchema(name="updated_at", type="text")]
        )
    }
    assert convert(
        "t.created_at < t.updated_at", dialect=SQLiteDialect(), schemas=text
    ) == "t.created_at < t.updated_at"


def test_untyped_list_column_says_nothing_of_its_elements() -> None:
    schemas = {"t": Schema([FieldSchema(name="tags", repeated=True)])}
    assert convert('"a" in t.tags', schemas=schemas) == "'a' = ANY(t.tags)"


def test_untyped_list_element_on_mysql() -> None:
    schemas = {"t": Schema([FieldSchema(name="arr", repeated=True)])}
    assert convert("t.arr[0]", dialect=MySQLDialect(), schemas=schemas) == (
        "JSON_EXTRACT(t.arr, '$[0]')"
    )
