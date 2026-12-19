"""The shared cel2sql conformance suite: execution (``rows``) checks.

For every case with ``rows``, on each of PostgreSQL, MySQL, SQLite, DuckDB and
OpenSearch that the case lists under ``sql``, the unit is run again with a live database:
the SQL this library generated is executed against the suite's own fixtures
(``conformance/fixtures/ddl/<engine>.sql``) and must select exactly
``rows.ids``. Where the case has ``params`` for the engine, the parameterized
SQL is executed too, with its bound values.

The text and parameter checks are repeated here because a unit passes or fails
as a whole; ``conformance/gaps.yaml`` lists units, not individual checks.

PostgreSQL and MySQL reuse this package's testcontainers fixtures, each in its
own empty database. Without a container runtime those units are skipped.
OpenSearch is opt-in (``opensearch_url`` in conftest.py): set
PYCEL2SQL_TEST_OPENSEARCH=1 to start a node, or PYCEL2SQL_OPENSEARCH_URL to use
one; its fixtures are fixtures/opensearch/, and a query that runs only on the
SQL plugin's legacy engine fails.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from tests.conformance import engines
from tests.conformance import suite as cs

pytestmark = pytest.mark.integration

SUITE = cs.load_suite()
MODE = "execution"

# The repository's marker for each engine (see pyproject.toml).
MARKS = {
    "postgresql": (pytest.mark.docker, pytest.mark.postgres),
    "mysql": (pytest.mark.docker, pytest.mark.mysql),
    "sqlite": (pytest.mark.sqlite,),
    "duckdb": (pytest.mark.duckdb,),
    "opensearch": (pytest.mark.docker, pytest.mark.opensearch),
}

UNITS = [
    pytest.param(case, engine, id=f"{case.id}/{engine}", marks=MARKS[engine])
    for case in SUITE.cases
    for engine in cs.ENGINE_NAMES
    if cs.rows_apply(SUITE, case, engine)
]


@pytest.fixture(scope="module")
def conformance_postgresql(pg_container) -> Iterator[cs.Engine]:
    session = engines.open_postgresql(pg_container)
    yield session
    session.close()


@pytest.fixture(scope="module")
def conformance_mysql(mysql_container) -> Iterator[cs.Engine]:
    session = engines.open_mysql(mysql_container)
    yield session
    session.close()


@pytest.fixture(scope="module")
def conformance_sqlite() -> Iterator[cs.Engine]:
    session = engines.open_sqlite()
    yield session
    session.close()


@pytest.fixture(scope="module")
def conformance_duckdb() -> Iterator[cs.Engine]:
    session = engines.open_duckdb()
    yield session
    session.close()


@pytest.fixture(scope="module")
def conformance_opensearch(opensearch_url) -> Iterator[cs.Engine]:
    session = engines.open_opensearch(opensearch_url)
    yield session
    session.close()


@pytest.mark.parametrize(("case", "engine"), UNITS)
def test_conformance_rows(case: cs.Case, engine: str, request: pytest.FixtureRequest) -> None:
    try:
        session: cs.Engine = request.getfixturevalue(f"conformance_{engine}")
    except pytest.skip.Exception as exc:
        reason = f"engine not available: {exc.msg}"
        cs.TALLIES.setdefault(MODE, cs.Tally()).count(engine, cs.SKIPPED, reason)
        raise
    cs.finish(SUITE, case, engine, cs.run_unit(SUITE, case, engine, session), mode=MODE)


def test_rows_checks_exist() -> None:
    """Every engine has cases to execute; an empty list would pass silently."""
    for engine in cs.ENGINE_NAMES:
        assert any(cs.rows_apply(SUITE, case, engine) for case in SUITE.cases), engine
