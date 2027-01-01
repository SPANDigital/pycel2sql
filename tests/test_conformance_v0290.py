"""Conformance suite v0.29.0: an iteration variable meets the dialect's
field-name rules (characters, reserved words) and its alias limit where the
comprehension binds it, whether or not the body reads it and whether or not
the SQL writes it (SPEC.md, "Limits", "Identifier length")."""

from __future__ import annotations

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import InvalidFieldNameError
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect


def _refused(cel: str, dialect: object) -> None:
    with pytest.raises(InvalidFieldNameError):
        convert(cel, dialect=dialect)  # type: ignore[arg-type]
    with pytest.raises(InvalidFieldNameError):
        convert_parameterized(cel, dialect=dialect)  # type: ignore[arg-type]


@pytest.mark.parametrize("dialect", [PostgresDialect(), SparkDialect()])
@pytest.mark.parametrize("cel", ["[1, 2].exists(user, true)", "string_list.all(user, true)"])
def test_unread_reserved_loop_variable_refused(cel: str, dialect: object) -> None:
    _refused(cel, dialect)


def test_unread_reserved_loop_variable_refused_where_no_name_is_written() -> None:
    # OpenSearch writes exists() over a literal list as (1 = 1 OR 1 = 1).
    # (Until v0.30.0 this used month, which is on no dialect's list; score is
    # on OpenSearch's alone.)
    _refused("[1, 2].exists(score, true)", OpenSearchDialect())


@pytest.mark.parametrize("dialect", [PostgresDialect(), MySQLDialect(), SparkDialect()])
def test_read_reserved_loop_variable_refused(dialect: object) -> None:
    # Never AS select WHERE select = 'b'.
    _refused('string_list.exists(select, select == "b")', dialect)


@pytest.mark.parametrize("dialect", [MySQLDialect(), SQLiteDialect(), DuckDBDialect()])
def test_loop_variable_reserved_elsewhere_converts(dialect: object) -> None:
    assert convert("[1, 2].exists(user, true)", dialect=dialect)  # type: ignore[arg-type]


@pytest.mark.parametrize("dialect", [MySQLDialect(), SparkDialect()])
def test_loop_variable_past_column_limit_keeps_alias_limit(dialect: object) -> None:
    # MySQL's column limit is 64 (Spark has none); it does not apply to a loop
    # variable, whose length meets the alias limit (256 on MySQL, none on Spark).
    name = "x" * 200
    assert name in convert(f'string_list.exists({name}, {name} == "b")', dialect=dialect)  # type: ignore[arg-type]
