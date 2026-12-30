"""Conformance suite v0.28.0: an iteration variable meets the dialect's limit
for an alias, not for a column (SPEC.md, "Limits", "Identifier length"), and
column aliases in the ``aliased`` environment (SPEC.md, "JSON lists",
"Column names")."""

from __future__ import annotations

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import InvalidFieldNameError
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect

# ---- Identifier length ----


def _exists(name: str) -> str:
    return f'string_list.exists({name}, {name} == "b")'


@pytest.mark.parametrize(
    ("dialect", "limit"),
    [(PostgresDialect(), 63), (MySQLDialect(), 256), (BigQueryDialect(), 300)],
)
def test_loop_variable_at_alias_limit_converts(dialect: object, limit: int) -> None:
    name = "x" * limit
    assert name in convert(_exists(name), dialect=dialect)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("dialect", "limit"),
    [(PostgresDialect(), 63), (MySQLDialect(), 256), (BigQueryDialect(), 300)],
)
def test_loop_variable_past_alias_limit_refused(dialect: object, limit: int) -> None:
    cel = _exists("x" * (limit + 1))
    with pytest.raises(InvalidFieldNameError):
        convert(cel, dialect=dialect)  # type: ignore[arg-type]
    with pytest.raises(InvalidFieldNameError):
        convert_parameterized(cel, dialect=dialect)  # type: ignore[arg-type]


def test_loop_variable_past_mysql_column_limit_converts() -> None:
    name = "x" * 100
    sql = convert(_exists(name), dialect=MySQLDialect())
    assert f"AS {name} " in sql


@pytest.mark.parametrize("dialect", [SQLiteDialect(), DuckDBDialect(), SparkDialect()])
def test_loop_variable_without_limit(dialect: object) -> None:
    name = "x" * 1000
    assert name in convert(_exists(name), dialect=dialect)  # type: ignore[arg-type]


def test_loop_variable_refused_over_a_literal_list_too() -> None:
    with pytest.raises(InvalidFieldNameError):
        convert(f'["a"].exists({"x" * 64}, {"x" * 64} == "a")', dialect=PostgresDialect())


def test_renamed_loop_variable_past_spark_128_kept_whole() -> None:
    long = "l" * 150
    cel = f'["x"].exists({long.upper()}, doc.labels.exists({long}, {long} == {long.upper()}))'
    sql = convert(cel, dialect=SparkDialect(), json_variables={"doc": "dyn"})
    assert f"{long}_1 -> " in sql


def test_field_name_keeps_mysql_column_limit() -> None:
    with pytest.raises(InvalidFieldNameError):
        convert(f'{"k" * 65} == "a"', dialect=MySQLDialect())


# ---- Column aliases ----

_ALIASED = {
    "json_variables": {"labels": "dyn"},
    "variables": ["alt", "labels", "nick"],
    "column_aliases": {"nick": "name", "alt": "name_1"},
}


def test_aliased_variables_written_with_their_columns() -> None:
    sql = convert('nick == "Alice" || alt == "q"', dialect=PostgresDialect(), **_ALIASED)  # type: ignore[arg-type]
    assert sql == "name = 'Alice' OR name_1 = 'q'"


def test_unread_alias_column_is_taken_for_a_generated_name() -> None:
    sql = convert(
        'labels.exists(name, name == "x" && nick == "Alice")',
        dialect=PostgresDialect(), **_ALIASED,  # type: ignore[arg-type]
    )
    assert "AS name_2 " in sql and "name = 'Alice'" in sql


def test_loop_variable_shadowing_unread_alias_names_its_column() -> None:
    sql = convert('labels.exists(name, name == "x")', dialect=PostgresDialect(), **_ALIASED)  # type: ignore[arg-type]
    assert "AS name(name) WHERE name = 'x'" in sql
