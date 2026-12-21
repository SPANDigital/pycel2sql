"""Execute the rules conformance suite v0.14.0 added (SPEC.md "Conditionals",
and ``size()`` in "JSON lists") in forms the suite has no case for, against
the suite's own fixtures (conformance/fixtures/ddl/<engine>.sql) on
PostgreSQL, MySQL, SQLite and DuckDB. tests/test_conditionals_dyn_size.py has
the text.

The product rows: 1 Widget (brand Acme, two labels, two variants), 2 Gadget
(brand Globex, one label, one variant), 3 Thing with an empty metadata object
(CEL fails on every key), 4 Blank whose brand is JSON null (one label, one
variant, an item without qty), 5 Shell with no brand (labels and variants
empty). A row on which CEL fails must not be selected.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from pycel2sql import convert
from tests.conformance import engines
from tests.conformance import suite as cs

pytestmark = pytest.mark.integration

SUITE = cs.load_suite()
OPTIONS = cs.build_options(SUITE, "product")

ENGINES = [
    pytest.param("postgresql", marks=(pytest.mark.docker, pytest.mark.postgres)),
    pytest.param("mysql", marks=(pytest.mark.docker, pytest.mark.mysql)),
    pytest.param("sqlite", marks=pytest.mark.sqlite),
    pytest.param("duckdb", marks=pytest.mark.duckdb),
]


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


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize(
    ("cel", "ids"),
    [
        # A conditional whose condition fails (rows 3 and 5 have no brand) is
        # NULL, in a branch and under NOT too.
        ('(product.metadata.brand == "Acme" ? "a" : "b") == "b"', {2, 4}),
        ('!((product.metadata.brand == "Acme" ? "a" : "b") == "b")', {1}),
        ('(product.name == "Thing" ? 1 : (product.metadata.brand == "Acme" ? 2 : 3)) == 3', {2, 4}),
        # On MySQL an exists() over a list of objects under a NOT that is not
        # at the top is compared with TRUE; row 4's item has no qty.
        ("(!product.items.exists(i, i.qty > 5) ? 1 : 0) == 1", {2, 3, 7}),
        ('(product.name == "x" ? true : product.items.all(i, i.qty < 10)) == false', {1}),
        # size() of a dyn JSON list, by method: row 3 has no labels.
        ("product.metadata.labels.size() == 1", {2, 4}),
        ("product.metadata.labels.size() < 2", {2, 4, 5}),
        ("!(size(product.metadata.variants) > 0)", {5}),
    ],
)
def test_rows(engine: str, cel: str, ids: set[int], request: pytest.FixtureRequest) -> None:
    session: cs.Engine = request.getfixturevalue(f"session_{engine}")
    where = convert(cel, dialect=cs.DIALECTS[engine](), **OPTIONS)
    assert set(session.query_ids(f"SELECT id FROM product WHERE {where}", None)) == ids
