"""Execute the rules of conformance SPEC.md "Rewriting regular expressions",
"Timestamp literals" (suite v0.17.0) and "Timestamp comparisons on SQLite"
(v0.18.0) in forms the suite has no case for,
against the suite's own people fixtures (conformance/fixtures/ddl/<engine>.sql).
tests/test_regex_split_timestamp_literals.py has the text.

The people rows used: names 5 "123", 11 and 12 "a", 13 "b"; marks 1 ":)",
2 "(" and 3 "?"; created_at 23 2024-03-08 15:25:07.123, 26 2024-06-01
12:00:00.2504 and 27 to 29 2024-06-01 12:00:00; 18 is later than all
of them; updated_at 1 2024-05-01 08:00:07.1.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from pycel2sql import convert, convert_parameterized
from tests.conformance import engines
from tests.conformance import suite as cs

pytestmark = pytest.mark.integration

SUITE = cs.load_suite()

POSTGRESQL = pytest.param("postgresql", marks=(pytest.mark.docker, pytest.mark.postgres))
MYSQL = pytest.param("mysql", marks=(pytest.mark.docker, pytest.mark.mysql))
SQLITE = pytest.param("sqlite", marks=pytest.mark.sqlite)
DUCKDB = pytest.param("duckdb", marks=pytest.mark.duckdb)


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


def _check(engine: str, cel: str, ids: set[int], request: pytest.FixtureRequest) -> None:
    session: cs.Engine = request.getfixturevalue(f"session_{engine}")
    options = dict(cs.build_options(SUITE, "default"), dialect=cs.DIALECTS[engine]())
    where = convert(cel, **options)
    assert set(session.query_ids(f"SELECT id FROM people WHERE {where}", None)) == ids, where
    bound = convert_parameterized(cel, **options)
    got = session.query_ids(f"SELECT id FROM people WHERE {bound.sql}", bound.parameters)
    assert set(got) == ids, bound.sql


@pytest.mark.parametrize("engine", [POSTGRESQL, MYSQL, DUCKDB])
@pytest.mark.parametrize(
    ("cel", "ids"),
    [
        # A ] first in a bracket expression is a member, and a class escape
        # in one is the engine's (not rewritten on PostgreSQL).
        (r'name.matches("^[]\\d]+$")', {5}),
        (r'mark.matches("^[]:]")', {1}),
        (r'name.matches("^[^]\\d]$")', {11, 12, 13}),
        # A class escape after a bracket expression is still rewritten. (A
        # POSIX class in one, [[:digit:]], is refused on MySQL: SPEC.md,
        # "Regular expression safety", rule 8.)
        (r'name.matches("^[0-9]\\d\\d$")', {5}),
        # An alternation in a non-capturing group, a ( and ? in its sets.
        # (Quantified, (?:[(]|[?])+ is a quantified alternation, refused.)
        (r'mark.matches("^(?:[(]|[?])$")', {2, 3}),
    ],
)
def test_regex(engine: str, cel: str, ids: set[int], request: pytest.FixtureRequest) -> None:
    _check(engine, cel, ids, request)


@pytest.mark.parametrize("engine", [MYSQL, SQLITE, DUCKDB])
@pytest.mark.parametrize(
    ("cel", "ids"),
    [
        # Trailing zeros do not count: two digits on SQLite.
        ('created_at == timestamp("2024-03-08T15:25:07.12300Z")', {23}),
        ('created_at > timestamp("2024-06-01T12:00:00.24Z")', {18, 26}),
        ('created_at < timestamp("2024-03-08T15:25:07.124Z") '
         '&& created_at > timestamp("2024-03-08T15:25:07.122Z")', {23}),
        # A whole second, and a fraction of zeros only, keep datetime().
        ('created_at == timestamp("2024-06-01T12:00:00.000Z") && id > 26', {27, 28, 29}),
    ],
)
def test_timestamp_literal(
    engine: str, cel: str, ids: set[int], request: pytest.FixtureRequest
) -> None:
    _check(engine, cel, ids, request)


def test_sqlite_compares_to_the_millisecond(request: pytest.FixtureRequest) -> None:
    # julianday() keeps the millisecond only: row 26, at 00.2504, is not
    # after 00.25 on SQLite, where CEL says it is (SPEC.md, "Timestamp
    # comparisons on SQLite", "Milliseconds").
    _check("sqlite", 'created_at > timestamp("2024-06-01T12:00:00.25Z")', {18}, request)
    _check("sqlite", 'created_at == timestamp("2024-06-01T12:00:00.25Z")', {26}, request)


@pytest.mark.parametrize("engine", [MYSQL, DUCKDB])
def test_timestamp_literal_microseconds(engine: str, request: pytest.FixtureRequest) -> None:
    # Six digits, two of them trailing zeros: DATETIME(6) on MySQL.
    _check(engine, 'created_at == timestamp("2024-06-01T12:00:00.250400Z")', {26}, request)


@pytest.mark.parametrize("engine", [MYSQL, SQLITE, DUCKDB])
@pytest.mark.parametrize(
    ("cel", "ids"),
    [
        # On SQLite arithmetic on a literal with a fraction keeps it, where
        # datetime(x, m) dropped it and the sum equalled no stored value and
        # no literal with that fraction.
        ('created_at == timestamp("2024-03-08T15:25:06.123Z") + duration("1s")', {23}),
        ('created_at == timestamp("2024-03-08T16:25:07.123Z") - duration("1h")', {23}),
        ('created_at == timestamp("2024-03-09T15:25:07.123Z") - interval(1, DAY)', {23}),
        ('timestamp("2024-03-08T15:25:07.500Z") + duration("1s") '
         '== timestamp("2024-03-08T15:25:08.500Z") && id == 23', {23}),
        ('timestamp("2024-03-08T15:25:09.500Z") - duration("1s") '
         '== timestamp("2024-03-08T15:25:08.500Z") && id == 23', {23}),
    ],
)
def test_arithmetic_on_timestamp_literal_with_fraction(
    engine: str, cel: str, ids: set[int], request: pytest.FixtureRequest
) -> None:
    _check(engine, cel, ids, request)


# MySQL has no MILLISECOND interval unit: INTERVAL 500 MILLISECOND does not
# parse there.
@pytest.mark.parametrize("engine", [SQLITE, DUCKDB])
@pytest.mark.parametrize(
    ("cel", "ids"),
    [
        # A millisecond duration (SQLite: '+0.5 seconds') keeps the fraction,
        # and landing on a whole second equals a whole-second literal and a
        # stored whole second.
        ('created_at == timestamp("2024-03-08T15:25:06.623Z") + duration("500ms")', {23}),
        ('timestamp("2024-03-08T15:25:07.500Z") + duration("500ms") '
         '== timestamp("2024-03-08T15:25:08Z") && id == 23', {23}),
        ('created_at == timestamp("2024-06-01T11:59:59.500Z") + duration("500ms") '
         '+ duration("1h") - duration("1h") && id > 26', {27, 28, 29}),
    ],
)
def test_millisecond_arithmetic_on_timestamp_literal_with_fraction(
    engine: str, cel: str, ids: set[int], request: pytest.FixtureRequest
) -> None:
    _check(engine, cel, ids, request)


@pytest.mark.parametrize("engine", [MYSQL, SQLITE, DUCKDB])
@pytest.mark.parametrize(
    ("cel", "ids"),
    [
        # Outside a comparison, arithmetic by a duration with a fraction of a
        # second keeps the fraction: on SQLite
        # strftime('%Y-%m-%d %H:%M:%f', x, '+0.1 seconds'), where
        # datetime(x, m) added it and dropped it (SPEC.md, "Durations").
        # updated_at of row 1 is 08:00:07.1.
        ('(updated_at + duration("100ms")).getMilliseconds() == 200', {1}),
        ('(timestamp("2024-03-08T15:25:07Z") + duration("100ms")).getMilliseconds() == 100',
         set(range(1, 30))),
        ('(created_at - duration("1500ms")).getMilliseconds() == 623 && id == 23', {23}),
    ],
)
def test_subsecond_arithmetic_outside_comparison(
    engine: str, cel: str, ids: set[int], request: pytest.FixtureRequest
) -> None:
    _check(engine, cel, ids, request)


# Not MySQL: there timestamp(x) of a string that is not a literal is
# CAST(x AS DATETIME), which drops the fraction too (README, "Timestamp
# literals").
@pytest.mark.parametrize("engine", [SQLITE, DUCKDB])
@pytest.mark.parametrize(
    ("cel", "ids"),
    [
        # timestamp(x) of a string that is not a literal keeps its fraction in
        # a comparison: on SQLite julianday(x), where julianday(datetime(x))
        # dropped it and selected row 3 (updated_at 08:00:07) instead of row 1
        # (08:00:07.1).
        ('["2024-05-01T08:00:07.100Z"].exists(s, timestamp(s) == updated_at)', {1}),
        ('["2024-05-01T08:00:07.050Z"].exists(s, timestamp(s) + duration("50ms") '
         "== updated_at)", {1}),
    ],
)
def test_timestamp_of_a_string_in_a_comparison(
    engine: str, cel: str, ids: set[int], request: pytest.FixtureRequest
) -> None:
    _check(engine, cel, ids, request)
