"""Conformance suite v0.26.0: loop variables that differ only in case and are
both read, BigQuery ``SAFE_OFFSET``, one JSON path on SQLite and Spark, a
scalar element compared with a ``dyn`` value away from the top, Spark
``filter()`` over the JSON-null forms, and OpenSearch refusing two columns."""

from __future__ import annotations

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import UnsupportedDialectFeatureError
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

_DYN = {"doc": "dyn", "labels": "list<string>"}

_SCHEMAS = {
    "t": Schema(
        [
            FieldSchema(name="a", type="text"),
            FieldSchema(name="j", type="jsonb", is_json=True, is_jsonb=True),
            FieldSchema(name="tags", type="jsonb", is_json=True, is_jsonb=True, repeated=True),
        ]
    )
}

# ---- Names that differ only in case, both read ----


def test_inner_variable_renamed_when_outer_read() -> None:
    sql = convert(
        '["x"].exists(Y, doc.labels.exists(y, y == Y))',
        dialect=PostgresDialect(), json_variables=_DYN,
    )
    assert "AS y_1 WHERE y_1 IS NOT DISTINCT FROM Y" in sql
    assert "AS Y WHERE" in sql


@pytest.mark.parametrize(
    "dialect",
    [MySQLDialect(), SQLiteDialect(), DuckDBDialect(), BigQueryDialect(), SparkDialect()],
)
def test_rename_on_every_dialect(dialect: object) -> None:
    sql = convert(
        '["x"].exists(Y, doc.labels.exists(y, y == Y))', dialect=dialect, json_variables=_DYN
    )
    assert "y_1" in sql


def test_generated_name_skips_iteration_variables() -> None:
    sql = convert(
        '["x"].exists(Y, ["q"].exists(y_1, doc.labels.exists(y, y == Y)))',
        dialect=PostgresDialect(), json_variables=_DYN,
    )
    assert "AS y_1 WHERE" in sql
    assert "AS y_2 WHERE y_2 IS NOT DISTINCT FROM Y" in sql


def test_generated_name_skips_iteration_variables_in_other_case() -> None:
    sql = convert(
        '["x"].exists(Y, doc.labels.exists(y, y == Y)) && ["q"].exists(Y_1, Y_1 == "q")',
        dialect=PostgresDialect(), json_variables=_DYN,
    )
    assert "AS y_2 WHERE y_2 IS NOT DISTINCT FROM Y" in sql


def test_environment_variable_read_inside() -> None:
    sql = convert(
        'labels.exists(AGE, AGE == "x" || age > 40)',
        dialect=PostgresDialect(), json_variables=_DYN,
    )
    assert sql == (
        "EXISTS (SELECT 1 FROM UNNEST(labels) AS AGE_1 WHERE AGE_1 = 'x' OR age > 40)"
    )


def test_generated_name_skips_declared_variables() -> None:
    sql = convert(
        'labels.exists(AGE, AGE == "x" || age > 40)',
        dialect=PostgresDialect(), json_variables=_DYN, variables=["age", "age_1", "labels"],
    )
    assert "AS AGE_2 WHERE AGE_2 = 'x'" in sql


def test_names_not_both_read_keep_their_forms() -> None:
    # The environment variable is read outside the comprehension only.
    assert "AS AGE(AGE)" in convert(
        'labels.exists(AGE, AGE == "x") || age > 1',
        dialect=PostgresDialect(), json_variables={"labels": "dyn"},
    )
    # An exact name is hidden by the inner one, as in CEL.
    sql = convert(
        '["o"].exists(x, doc.labels.exists(x, x == "z"))',
        dialect=PostgresDialect(), json_variables=_DYN,
    )
    assert "_1" not in sql


def test_exact_inner_rebinding_keeps_its_name() -> None:
    sql = convert(
        '["x"].exists(Y, labels.exists(y, y == Y && labels.exists(y, y == "a")))',
        dialect=PostgresDialect(), json_variables=_DYN,
    )
    assert "AS y_1 WHERE y_1 IS NOT DISTINCT FROM Y AND EXISTS (SELECT 1 FROM UNNEST(labels) AS y WHERE y = 'a')" in sql


def test_transform_reading_outer_name_renames() -> None:
    sql = convert(
        '["x"].exists(Y, labels.map(y, y + Y).exists(z, z == "a"))',
        dialect=SparkDialect(), json_variables=_DYN,
    )
    assert "transform(labels, y_1 -> y_1 + Y)" in sql


# ---- BigQuery SAFE_OFFSET ----


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        ("[1, 2, 3][0] == 1", "[1, 2, 3][SAFE_OFFSET(0)] = 1"),
        ("labels[i] == 'a'", "labels[SAFE_OFFSET(i)] = 'a'"),
    ],
)
def test_bigquery_list_index_is_safe_offset(cel: str, want: str) -> None:
    assert convert(cel, dialect=BigQueryDialect()) == want


# ---- One JSON path on SQLite and Spark ----


def test_one_path_sqlite() -> None:
    assert convert("t.j.a.b == 'x'", dialect=SQLiteDialect(), schemas=_SCHEMAS) == (
        "json_extract(t.j, '$.a.b') = 'x'"
    )
    assert convert("t.j.a.b != 'x'", dialect=SQLiteDialect(), schemas=_SCHEMAS) == (
        "CASE WHEN json_type(t.j, '$.a.b') = 'null' THEN TRUE"
        " ELSE json_extract(t.j, '$.a.b') != 'x' END"
    )


def test_one_path_spark() -> None:
    assert convert("t.j.a.b == 'x'", dialect=SparkDialect(), schemas=_SCHEMAS) == (
        "get_json_object(t.j, '$.a.b') = 'x'"
    )


def test_one_path_sqlite_membership() -> None:
    sql = convert("'m' in t.j.a.b", dialect=SQLiteDialect(), schemas=_SCHEMAS)
    assert "json_each(json_extract(t.j, '$.a.b'))" in sql


# ---- A scalar element compared with a dyn value, away from the top ----


def test_element_vs_dyn_exists_negated() -> None:
    sql = convert(
        "!t.tags.exists(x, x == t.j.k)", dialect=PostgresDialect(), schemas=_SCHEMAS
    )
    assert sql.startswith("NOT (CASE WHEN t.tags IS NOT NULL THEN TRUE IN (SELECT CASE WHEN")


def test_element_vs_dyn_exists_at_top_keeps_exists() -> None:
    sql = convert("t.tags.exists(x, x == t.j.k)", dialect=PostgresDialect(), schemas=_SCHEMAS)
    assert sql.startswith("EXISTS (SELECT 1 FROM")


def test_element_vs_dyn_all() -> None:
    sql = convert("t.tags.all(x, x != t.j.k)", dialect=SQLiteDialect(), schemas=_SCHEMAS)
    assert sql.startswith("CASE WHEN t.tags IS NOT NULL THEN FALSE NOT IN (SELECT CASE WHEN")


def test_element_vs_dyn_exists_one() -> None:
    sql = convert(
        "t.tags.exists_one(x, x == t.j.k)", dialect=PostgresDialect(), schemas=_SCHEMAS
    )
    assert sql.startswith("(SELECT CASE WHEN COUNT(*) = COUNT(CASE WHEN")


def test_element_vs_constant_keeps_exists() -> None:
    sql = convert("!t.tags.exists(x, x == 'a')", dialect=PostgresDialect(), schemas=_SCHEMAS)
    assert "TRUE IN" not in sql


def test_element_vs_dyn_spark_is_three_valued_already() -> None:
    sql = convert("!t.tags.exists(x, x == t.j.k)", dialect=SparkDialect(), schemas=_SCHEMAS)
    assert sql.startswith("NOT exists(")


# ---- Spark filter() over the JSON-null forms ----


def test_spark_filter_two_values_form_is_aggregate() -> None:
    sql = convert(
        "size(t.tags.filter(x, x != t.j.k)) == 0", dialect=SparkDialect(), schemas=_SCHEMAS
    )
    assert sql.startswith("array_size(aggregate(")


def test_spark_filter_constant_form_is_aggregate() -> None:
    # Since v0.27.0: the JSON-null test beside a constant is NULL for a
    # missing key, where CEL fails, so it takes aggregate() too.
    sql = convert(
        "size(t.tags.filter(x, t.j.k != 'a')) == 0", dialect=SparkDialect(), schemas=_SCHEMAS
    )
    assert sql.startswith("array_size(aggregate(")


# ---- OpenSearch refuses two columns ----


@pytest.mark.parametrize("cel", ["name != mark", "!(name == mark)", "name == mark"])
def test_opensearch_refuses_two_columns(cel: str) -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert(cel, dialect=OpenSearchDialect())
    with pytest.raises(UnsupportedDialectFeatureError):
        convert_parameterized(cel, dialect=OpenSearchDialect())


def test_opensearch_column_and_literal_still_converts() -> None:
    assert convert("name != 'a'", dialect=OpenSearchDialect()) == "NOT name = 'a'"


def test_two_columns_elsewhere_still_convert() -> None:
    assert convert("name != mark", dialect=PostgresDialect()) == "name IS DISTINCT FROM mark"
