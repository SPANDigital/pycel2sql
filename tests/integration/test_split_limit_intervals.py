"""Execute the rules of conformance SPEC.md "Splitting a string" (a limit) and
"Intervals" (suite v0.15.0) in forms the suite has no case for, against the
suite's own people fixtures (conformance/fixtures/ddl/<engine>.sql).
tests/test_split_limit_intervals.py has the text.

The people rows used: 1 Alice, 2 Bob and 3 Carol have a pattern, a birthday
(1994-05-17, 2007-03-02, 1979-11-30) and a fixed_time (08:30:00, 17:45:10,
12:00:00); 13 and 21 have a pattern too. Names with more than one piece at a
space are 4 and 9 (five pieces), 17 ("run test now") and 21 ("a pattern
here").
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from pycel2sql import convert, convert_parameterized
from tests.conformance import engines
from tests.conformance import suite as cs

pytestmark = pytest.mark.integration

SUITE = cs.load_suite()

ALL_ENGINES = [
    pytest.param("postgresql", marks=(pytest.mark.docker, pytest.mark.postgres)),
    pytest.param("mysql", marks=(pytest.mark.docker, pytest.mark.mysql)),
    pytest.param("sqlite", marks=pytest.mark.sqlite),
    pytest.param("duckdb", marks=pytest.mark.duckdb),
]
SPLIT_ENGINES = [p for p in ALL_ENGINES if p.values[0] in ("postgresql", "duckdb")]


@pytest.fixture(scope="module")
def session_postgresql(pg_container) -> Iterator[cs.Engine]:
    session = engines.open_postgresql(pg_container)
    yield session
    session.close()


@pytest.fixture(scope="module")
def session_mysql(mysql_container) -> Iterator[cs.Engine]:
    session = engines.open_mysql(mysql_container)
    yield session
    session.close()


@pytest.fixture(scope="module")
def session_sqlite() -> Iterator[cs.Engine]:
    session = engines.open_sqlite()
    yield session
    session.close()


@pytest.fixture(scope="module")
def session_duckdb() -> Iterator[cs.Engine]:
    session = engines.open_duckdb()
    yield session
    session.close()


def _check(engine: str, env: str, cel: str, ids: set[int], request: pytest.FixtureRequest) -> None:
    session: cs.Engine = request.getfixturevalue(f"session_{engine}")
    options = dict(cs.build_options(SUITE, env), dialect=cs.DIALECTS[engine]())
    where = convert(cel, **options)
    assert set(session.query_ids(f"SELECT id FROM people WHERE {where}", None)) == ids, where
    bound = convert_parameterized(cel, **options)
    got = session.query_ids(f"SELECT id FROM people WHERE {bound.sql}", bound.parameters)
    assert set(got) == ids, bound.sql


@pytest.mark.parametrize("engine", SPLIT_ENGINES)
@pytest.mark.parametrize(
    ("cel", "ids"),
    [
        # A limit of 1 is the string itself, NULL for a NULL pattern; as the
        # operand of an index the CASE is in parentheses (DuckDB too).
        ('pattern.split(" ", 1)[0] == pattern', {1, 2, 3, 13, 21}),
        # The last of three pieces holds the rest of the string.
        ('name.split(" ", 3)[2] == "now"', {17}),
        ('name.split(" ", 3)[2] == "1=1 -- tail"', {9}),
        ('size(name.split(" ", 2)) == 2', {4, 9, 17, 21}),
        # Any negative limit is no limit.
        ('name.split(" ", -3).size() == 5', {4, 9}),
    ],
)
def test_split_limit(engine: str, cel: str, ids: set[int], request: pytest.FixtureRequest) -> None:
    _check(engine, "default", cel, ids, request)


@pytest.mark.parametrize("engine", ALL_ENGINES)
@pytest.mark.parametrize(
    ("cel", "ids"),
    [
        # Subtracting an unsigned literal: SQLite date(x, '-'||1||' months').
        ('birthday - interval(1, MONTH) > date("2007-01-31")', {2}),
        # A time and an interval or a duration: SQLite time(x, m), not
        # datetime(x, m). Read through an accessor, whose value is written
        # without the CEL parentheses.
        ("(fixed_time + interval(2, HOUR)).getHours() == 19", {2}),
        ('(fixed_time - duration("1h")).getHours() == 7', {1}),
        # datetime('08:30:00', '-1 hours') is '2000-01-01 07:30:00', which
        # sorts before no time.
        ('fixed_time - duration("1h") < fixed_time', {1, 2, 3}),
        ("fixed_time - interval(age - 29, MINUTE) < fixed_time", {1, 3}),
    ],
)
def test_interval(engine: str, cel: str, ids: set[int], request: pytest.FixtureRequest) -> None:
    _check(engine, "sql-datetime", cel, ids, request)
