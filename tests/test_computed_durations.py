"""A timestamp moved by a computed duration, and durations in ``in``
(conformance SPEC.md, "Durations")."""

import pytest

from pycel2sql import convert
from pycel2sql._errors import UnsupportedDialectFeatureError
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.sqlite import SQLiteDialect

_DIFF = 'created_at - (duration("1h") - duration("1m")) < created_at'


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (PostgresDialect(), "created_at - INTERVAL '1 HOUR' + INTERVAL '1 MINUTE' < created_at"),
        (MySQLDialect(), "created_at - INTERVAL 1 HOUR + INTERVAL 1 MINUTE < created_at"),
        (
            SQLiteDialect(),
            "julianday(created_at, '-1 hours', '+1 minutes') < julianday(created_at)",
        ),
        (
            BigQueryDialect(),
            "TIMESTAMP_ADD(TIMESTAMP_SUB(created_at, INTERVAL 1 HOUR), INTERVAL 1 MINUTE)"
            " < created_at",
        ),
    ],
)
def test_difference_of_durations_keeps_each_sign(dialect: object, want: str) -> None:
    assert convert(_DIFF, dialect=dialect) == want  # type: ignore[arg-type]


def test_three_term_sum() -> None:
    assert (
        convert(
            'created_at + (duration("1h") + duration("1m") + duration("1s")) < created_at',
            dialect=DuckDBDialect(),
        )
        == "created_at + INTERVAL 1 HOUR + INTERVAL 1 MINUTE + INTERVAL 1 SECOND < created_at"
    )


_COND = 'created_at + (age > 30 ? duration("1h") : duration("2h")) < created_at'


def test_conditional_duration_refused_on_mysql() -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert(_COND, dialect=MySQLDialect())


def test_conditional_duration_on_bigquery_uses_the_operator() -> None:
    assert convert(_COND, dialect=BigQueryDialect()).startswith("created_at + (CASE ")


@pytest.mark.parametrize("dialect", [MySQLDialect(), SQLiteDialect(), OpenSearchDialect()])
def test_duration_in_list_refused(dialect: object) -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert('duration("1h") in [duration("60m")]', dialect=dialect)  # type: ignore[arg-type]
