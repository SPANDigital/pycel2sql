"""Conformance suite v0.31.0: a JSON key gets no reserved-word check but on
OpenSearch, which writes it bare (SPEC.md, "Reserved words", "JSON keys"), and
a field name meets its dialect's limit for a column name (SPEC.md, "Limits",
"Column names")."""

from __future__ import annotations

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import InvalidFieldNameError
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect

SQL_DIALECTS = [
    PostgresDialect(),
    MySQLDialect(),
    SQLiteDialect(),
    DuckDBDialect(),
    BigQueryDialect(),
    SparkDialect(),
]

JSON_KEY_CASES = [
    'page.update == "now"',
    'page["select"] == "yes"',
    'page["update"]["from"] == "x"',
    'page.qualify == "low"',
    'page.specs.lateral == "no"',
    "has(page.update)",
    'page.labels.exists(l, l.select == "x")',
]


def _refused(cel: str, dialect: object, **kw: object) -> None:
    with pytest.raises(InvalidFieldNameError):
        convert(cel, dialect=dialect, **kw)  # type: ignore[arg-type]
    with pytest.raises(InvalidFieldNameError):
        convert_parameterized(cel, dialect=dialect, **kw)  # type: ignore[arg-type]


def _converts(cel: str, dialect: object, **kw: object) -> str:
    sql = convert(cel, dialect=dialect, **kw)  # type: ignore[arg-type]
    convert_parameterized(cel, dialect=dialect, **kw)  # type: ignore[arg-type]
    return sql


@pytest.mark.parametrize("dialect", SQL_DIALECTS, ids=lambda d: type(d).__name__)
@pytest.mark.parametrize("cel", JSON_KEY_CASES)
def test_reserved_json_key_converts(cel: str, dialect: object) -> None:
    assert _converts(cel, dialect, json_variables={"page": "dyn"})


@pytest.mark.parametrize("dialect", SQL_DIALECTS, ids=lambda d: type(d).__name__)
def test_reserved_json_key_by_index_is_data(dialect: object) -> None:
    sql = _converts('page["select"] == "yes"', dialect, json_variables={"page": "dyn"})
    assert "select" in sql


def test_long_json_key_converts() -> None:
    key = "k" * 100
    for dialect in SQL_DIALECTS:
        assert key in _converts(f'page.{key} == "x"', dialect, json_variables={"page": "dyn"})
        assert key in _converts(f'page["{key}"] == "x"', dialect, json_variables={"page": "dyn"})


@pytest.mark.parametrize(
    "cel", ['page.score == "high"', 'page["select"] == "yes"', 'page.a.select == "x"']
)
def test_reserved_json_key_refused_on_opensearch(cel: str) -> None:
    _refused(cel, OpenSearchDialect(), json_variables={"page": "dyn"})


def test_plain_json_key_converts_on_opensearch() -> None:
    assert _converts('page.update == "now"', OpenSearchDialect(), json_variables={"page": "dyn"})


@pytest.mark.parametrize("cel", ['page[""] == "x"', 'page["a b"] == "x"'])
def test_json_key_not_a_plain_name_still_refused(cel: str) -> None:
    for dialect in SQL_DIALECTS:
        _refused(cel, dialect, json_variables={"page": "dyn"})


# Each dialect's longest column name, and a length past it (None: no limit).
LIMITS = [
    (PostgresDialect(), 63),
    (MySQLDialect(), 64),
    (BigQueryDialect(), 300),
    (SQLiteDialect(), None),
    (DuckDBDialect(), None),
    (SparkDialect(), None),
    (OpenSearchDialect(), 50_000),
]


@pytest.mark.parametrize(("dialect", "limit"), LIMITS, ids=lambda x: type(x).__name__)
def test_column_name_limit(dialect: object, limit: int | None) -> None:
    assert dialect.max_identifier_length() == (limit or 0)  # type: ignore[attr-defined]
    if limit is None:
        name = "c" * 5000
        assert name in _converts(f"{name} == 2", dialect)
        return
    at = "c" * limit
    if isinstance(dialect, OpenSearchDialect):
        # A condition on such a field is longer than the default limit on the
        # SQL written, so check the name alone.
        dialect.validate_column_name(at)
        with pytest.raises(InvalidFieldNameError):
            dialect.validate_column_name(at + "c")
        return
    assert at in _converts(f"{at} == 2", dialect)
    _refused(f"{at}c == 2", dialect)


@pytest.mark.parametrize(("dialect", "limit"), LIMITS[:3], ids=lambda x: type(x).__name__)
def test_column_name_limit_applies_after_aliasing(dialect: object, limit: int) -> None:
    _refused("n == 2", dialect, column_aliases={"n": "c" * (limit + 1)})
    assert "c" * limit in _converts("n == 2", dialect, column_aliases={"n": "c" * limit})
    # A long CEL name written as a short column converts.
    assert _converts(f"{'n' * (limit + 1)} == 2", dialect, column_aliases={"n" * (limit + 1): "c"})


@pytest.mark.parametrize(("dialect", "limit"), LIMITS[:3], ids=lambda x: type(x).__name__)
def test_field_of_a_row_meets_the_column_limit(dialect: object, limit: int) -> None:
    assert _converts(f"t.{'f' * limit} == 2", dialect)
    _refused(f"t.{'f' * (limit + 1)} == 2", dialect)
