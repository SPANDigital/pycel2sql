"""Conformance suite v0.27.0: ``==`` of two columns or elements null-safe at
the top, Spark's strict ``filter()`` and ``exists_one()`` guard whenever the
predicate can be NULL where CEL fails, generated loop names truncated to the
dialect's identifier limit, and column aliases counted as taken names."""

from __future__ import annotations

import pytest

from pycel2sql import convert
from pycel2sql._converter import _generated_name
from pycel2sql._errors import UnsupportedDialectFeatureError
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect

_DYN = {"doc": "dyn", "labels": "list<string>"}

# ---- == of two columns or elements ----


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (PostgresDialect(), "name IS NOT DISTINCT FROM mark"),
        (DuckDBDialect(), "name IS NOT DISTINCT FROM mark"),
        (BigQueryDialect(), "name IS NOT DISTINCT FROM mark"),
        (MySQLDialect(), "name <=> mark"),
        (SQLiteDialect(), "name IS mark"),
        (SparkDialect(), "name <=> mark"),
    ],
)
def test_two_columns_null_safe_at_top(dialect: object, want: str) -> None:
    assert convert("name == mark", dialect=dialect) == want  # type: ignore[arg-type]


def test_column_and_literal_keep_plain_eq_at_top() -> None:
    assert convert('name == "a"', dialect=PostgresDialect()) == "name = 'a'"


def test_two_columns_refused_on_opensearch() -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert("name == mark", dialect=OpenSearchDialect())


def test_element_and_column_null_safe_at_top_of_exists() -> None:
    assert convert("[17, 45].exists(a, a == age)", dialect=PostgresDialect()) == (
        "EXISTS (SELECT 1 FROM UNNEST(ARRAY[17, 45]) AS a WHERE a IS NOT DISTINCT FROM age)"
    )
    assert convert("[17, 45].exists(a, a == age)", dialect=SparkDialect()) == (
        "exists(array(17, 45), a -> a <=> age)"
    )


# ---- Spark filter() and exists_one() ----


@pytest.mark.parametrize(
    "predicate",
    ['x == "a"', 'x != "a"', "x == name", 'x == null', 'true', '!(x == "a") && (x != "b" || name == x)',
     "adult == true"],
)
def test_spark_plain_filter_for_predicate_that_cannot_fail(predicate: str) -> None:
    sql = convert(f"size(string_list.filter(x, {predicate})) == 0", dialect=SparkDialect())
    assert sql.startswith("array_size(filter(string_list, x -> ")


@pytest.mark.parametrize(
    "predicate",
    ["adult", 'x > "s"', 'x == name + "a"', "size(x) == 1", 'x.startsWith("a")', 'x in ["a"]'],
)
def test_spark_aggregate_for_predicate_that_can_fail(predicate: str) -> None:
    sql = convert(f"size(string_list.filter(x, {predicate})) == 0", dialect=SparkDialect())
    assert sql.startswith("array_size(aggregate(string_list, ")


def test_spark_exists_one_guard_follows_filter_rule() -> None:
    assert convert("[10, 20, 30].exists_one(x, x > age)", dialect=SparkDialect()) == (
        "CASE WHEN forall(array(10, 20, 30), x -> (x > age) IS NOT NULL) THEN "
        "array_size(filter(array(10, 20, 30), x -> x > age)) = 1 END"
    )
    assert convert("[10, 20, 30].exists_one(x, x == age)", dialect=SparkDialect()) == (
        "array_size(filter(array(10, 20, 30), x -> x <=> age)) = 1"
    )


# ---- Generated names and the identifier limit ----


def test_generated_name_truncated_to_limit() -> None:
    base = "a" * 62
    assert _generated_name(base, 1, 63) == "a" * 61 + "_1"
    assert _generated_name(base, 10, 63) == "a" * 60 + "_10"
    assert _generated_name(base, 1, None) == base + "_1"
    assert _generated_name("y", 1, 63) == "y_1"


_LONG = "label_whose_name_is_sixty_two_characters_long_beside_its_upper"
_CEL = f'["x"].exists({_LONG.upper()}, doc.labels.exists({_LONG}, {_LONG} == {_LONG.upper()}))'


@pytest.mark.parametrize(
    ("dialect", "name"),
    [
        (PostgresDialect(), _LONG[:61] + "_1"),
        (MySQLDialect(), _LONG + "_1"),
        (BigQueryDialect(), _LONG + "_1"),
        (DuckDBDialect(), _LONG + "_1"),
        (SparkDialect(), _LONG + "_1"),
    ],
)
def test_long_loop_name_per_dialect(dialect: object, name: str) -> None:
    sql = convert(_CEL, dialect=dialect, json_variables=_DYN)  # type: ignore[arg-type]
    assert name in sql
    assert f"{name}x" not in sql


def test_truncated_name_must_still_be_free() -> None:
    # The shortened y..._1 is taken by another iteration variable, so _2 is
    # tried on the base shortened for it.
    long = "y" * 62
    taken = "y" * 61 + "_1"
    cel = f'["x"].exists({long.upper()}, ["q"].exists({taken}, doc.labels.exists({long}, {long} == {long.upper()})))'
    sql = convert(cel, dialect=PostgresDialect(), json_variables=_DYN)
    assert f"AS {'y' * 61}_2 " in sql


# ---- Column aliases count as taken names ----


def test_column_alias_equal_to_loop_variable_renames_it() -> None:
    sql = convert(
        "doc.labels.exists(usr_name, usr_name == name)",
        dialect=PostgresDialect(), json_variables=_DYN, column_aliases={"name": "usr_name"},
    )
    assert sql == (
        "EXISTS (SELECT 1 FROM jsonb_array_elements_text(doc->'labels') AS usr_name_1 "
        "WHERE usr_name_1 IS NOT DISTINCT FROM usr_name)"
    )


def test_column_alias_compared_ignoring_case() -> None:
    sql = convert(
        "doc.labels.exists(USR_NAME, USR_NAME == name)",
        dialect=SparkDialect(), json_variables=_DYN, column_aliases={"name": "usr_name"},
    )
    assert "USR_NAME_1 -> USR_NAME_1 <=> usr_name" in sql


def test_generated_name_skips_column_alias() -> None:
    sql = convert(
        "doc.labels.exists(x, x == name || other == 'a')",
        dialect=PostgresDialect(), json_variables=_DYN,
        column_aliases={"name": "x", "other": "X_1"},
    )
    assert "AS x_2 " in sql


def test_alias_hiding_unread_column_names_the_column() -> None:
    sql = convert(
        "doc.labels.exists(usr_name, usr_name == 'a') && name == 'b'",
        dialect=PostgresDialect(), json_variables=_DYN, column_aliases={"name": "usr_name"},
    )
    assert "AS usr_name(usr_name)" in sql
