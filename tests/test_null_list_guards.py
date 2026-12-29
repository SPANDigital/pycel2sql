"""size() of map()/filter() over any list that may be NULL, and size(a + b)
(conformance SPEC.md, "NULL list columns")."""

from pycel2sql import convert
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.schema import FieldSchema, Schema

_SCHEMAS = {
    "product": Schema(
        [
            FieldSchema(name="notes", type="jsonb", repeated=True, is_json=True, is_jsonb=True),
            FieldSchema(name="tags", type="text", repeated=True),
            FieldSchema(name="name", type="text"),
        ]
    )
}


def test_repeated_json_column_guarded_on_bigquery_too() -> None:
    got = convert(
        'size(product.notes.filter(n, n != "x")) == 0',
        dialect=BigQueryDialect(),
        schemas=_SCHEMAS,
    )
    assert got.startswith("CASE WHEN product.notes IS NOT NULL THEN ARRAY_LENGTH(")


def test_split_guarded() -> None:
    got = convert(
        'size(product.name.split(" ").filter(w, w != "a")) == 0',
        dialect=DuckDBDialect(),
        schemas=_SCHEMAS,
    )
    assert got.startswith("CASE WHEN STRING_SPLIT(product.name, ' ') IS NOT NULL THEN ")


def test_list_column_not_guarded_on_bigquery() -> None:
    got = convert(
        'size(product.tags.filter(t, t != "x")) == 0',
        dialect=BigQueryDialect(),
        schemas=_SCHEMAS,
    )
    assert not got.startswith("CASE")


def test_repeated_json_column_guarded_under_all() -> None:
    # all() over a repeated JSON column is guarded everywhere (suite v0.22.1).
    got = convert(
        'product.notes.all(n, n != "x")', dialect=PostgresDialect(), schemas=_SCHEMAS
    )
    assert got.startswith("CASE WHEN product.notes IS NOT NULL THEN ")


def test_repeated_json_column_exists_guarded_only_away_from_top() -> None:
    top = convert(
        'product.notes.exists(n, n == "x")', dialect=PostgresDialect(), schemas=_SCHEMAS
    )
    assert "IS NOT NULL" not in top
    negated = convert(
        '!product.notes.exists(n, n == "x")', dialect=PostgresDialect(), schemas=_SCHEMAS
    )
    assert negated.startswith("NOT (CASE WHEN product.notes IS NOT NULL THEN ")


def test_size_of_concatenation_has_no_coalesce() -> None:
    assert (
        convert("size(product.tags + product.tags) == 0", dialect=PostgresDialect(), schemas=_SCHEMAS)
        == "CARDINALITY(CASE WHEN product.tags IS NOT NULL AND product.tags IS NOT NULL THEN "
        "product.tags || product.tags END) = 0"
    )
