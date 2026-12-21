"""Execute the rules of conformance suite v0.16.0 ("NULL columns", "NULL list
columns", "Comparisons with true and false", exists_one() over a list of
objects) in forms the suite has no case for, against the suite's own fixtures
(conformance/fixtures/ddl/<engine>.sql) on PostgreSQL, MySQL, SQLite and
DuckDB. tests/test_null_columns.py has the text.

The people rows: 1 Alice, 30, string_list [a, b], tags [admin, dev], scores
[90, 85]; 2 Bob, 17, tags [dev]; 3 string_list [unique]; 15 [good, bad]; 16
[unique, unique]; rows 4 and 23 to 28 are 20 years old; 28 has a NULL
string_list, tags and scores, and 29 a NULL name and age. The product rows:
items 1 [qty 10, qty 2], 2 [qty 4], 3 [], 4 [no qty], 5 [qty 9], 6 [qty 7, no
qty], 7 []; tags 1 [electronics, sale], 2 [toys], 4 [electronics], 7 [null,
toys], the others []. A row on which CEL fails must not be selected.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from pycel2sql import convert, convert_parameterized
from tests.conformance import engines
from tests.conformance import suite as cs

pytestmark = pytest.mark.integration

SUITE = cs.load_suite()
PEOPLE = cs.build_options(SUITE, "default")
PRODUCT = cs.build_options(SUITE, "product")
ALL = set(range(1, 30))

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
    ("table", "cel", "ids"),
    [
        # != of columns, null-safe at the top: row 29's NULL name and age are
        # CEL's null, unequal to "Bob" and 20.
        ("people", 'name != "Bob" && age != 20', ALL - {2, 4, 23, 24, 25, 26, 27, 28}),
        # in a literal list below the top: null in [20, 30] is false.
        ("people", "!(age in [20, 30])", ALL - {1, 4, 23, 24, 25, 26, 27, 28}),
        # == below the top, inside a condition compared with true.
        ("people", '(name == "Alice") != true', ALL - {1}),
        # A condition compared with false below the top is NULL where CEL
        # fails (row 29's null.contains).
        ("people", '!(name.contains("lic") == false)', {1}),
        # NULL list columns (row 28): all(), its negation, exists() and
        # exists_one() below NOT, size(), membership below NOT, a conditional.
        ("people", 'string_list.all(x, x in ["a", "b"])', ALL - {3, 15, 16, 28}),
        ("people", '!string_list.all(x, x in ["a", "b"])', {3, 15, 16}),
        ("people", '!tags.exists(t, t == "dev")', ALL - {1, 2, 28}),
        ("people", "!scores.exists_one(s, s > 80)", ALL - {28}),
        ("people", "size(tags) == 0", ALL - {1, 2, 28}),
        ("people", '!("dev" in tags)', ALL - {1, 2, 28}),
        ("people", '(string_list.all(x, x != "bad") ? 1 : 0) == 1', ALL - {15, 28}),
        # An element that is JSON null (product 7's tags): null != "toys" is
        # true, and null == "toys" false below the top of all()'s predicate.
        ("product", 'product.tags.exists(t, t != "toys")', {1, 4, 7}),
        ("product", 'product.tags.all(t, t == "toys" || t == "sale")', {2, 3, 5, 6}),
        # exists_one() over a list of objects fails where the predicate fails
        # on an element (rows 4 and 6), even beside one where it is true.
        ("product", "product.items.exists_one(i, i.qty > 5) == false", {2, 3, 7}),
        ("product", "!product.items.exists_one(i, i.qty > 5)", {2, 3, 7}),
    ],
)
def test_rows(
    engine: str, table: str, cel: str, ids: set[int], request: pytest.FixtureRequest
) -> None:
    session: cs.Engine = request.getfixturevalue(f"session_{engine}")
    options = PEOPLE if table == "people" else PRODUCT
    dialect = cs.DIALECTS[engine]()
    where = convert(cel, dialect=dialect, **options)
    assert set(session.query_ids(f"SELECT id FROM {table} WHERE {where}", None)) == ids
    bound = convert_parameterized(cel, dialect=dialect, **options)
    got = session.query_ids(f"SELECT id FROM {table} WHERE {bound.sql}", bound.parameters)
    assert set(got) == ids
