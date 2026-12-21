"""Execute the rules of conformance SPEC.md "Missing keys and JSON null" (suite
v0.13.0) in forms the suite has no case for, against the suite's own product
fixtures (conformance/fixtures/ddl/<engine>.sql) on PostgreSQL, MySQL, SQLite
and DuckDB. tests/test_missing_keys_json_null.py has the text.

The product rows: 1 Acme (labels new, featured; variants blue and red; items
qty 10 and 2), 2 Globex (labels old), 3 with an empty metadata object (CEL
fails on every key), 4 whose brand is JSON null (delta 5, an item without
qty), 5 with no brand and specs.color JSON null (labels and variants empty).
A row on which CEL fails must not be selected.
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
        # != of a nested dyn value tests for JSON null (row 5) everywhere; on
        # SQLite the outermost json_extract becomes json_type.
        ('product.metadata.specs.color != "red"', {2, 5}),
        ('!(product.metadata.specs.color == "red")', {2, 5}),
        # A JSON number: JSON null is not 5.
        ("product.metadata.delta != 5", {1, 2, 5}),
        # != in a CASE condition: row 4's null brand is not "Acme". The CASE
        # is NULL where CEL fails, rows 3 and 5 (SPEC.md, "Conditionals").
        ('(product.metadata.brand != "Acme" ? 1 : 0) == 1', {2, 4}),
        ('(product.metadata.brand == "Acme" ? 0 : 1) == 1', {2, 4}),
        # A dyn value in an empty list, and in a list read from a JSON key,
        # below NOT: row 4 (JSON null) is selected, rows 3 and 5 (missing) are
        # not.
        ("!(product.metadata.brand in [])", {1, 2, 4}),
        ("!(product.metadata.brand in product.metadata.labels)", {1, 2, 4}),
        # exists() over a list read from a JSON key in a value position.
        ('product.metadata.labels.exists(l, l == "new") == false', {2, 4, 5}),
        # ! of all() over a list of objects: row 4's item has no qty, so CEL
        # fails there.
        ("!product.items.all(i, i.qty < 10)", {1}),
        # ! of all() over a list of objects read from a JSON key.
        ('!product.metadata.variants.all(v, v.color != "red")', {1}),
        # The IN forms of exists() and all() over a list of objects wherever
        # MySQL 8.0 and 8.4 would make a semijoin of them and select nothing
        # (Dialect.any_of_subquery_needs_truth_test). Row 4's item has no qty;
        # row 6 (suite v0.16.0) has one item over 5 and one without qty, so
        # its exists() is true, and row 7 has no items.
        ("!!product.items.exists(i, i.qty > 5)", {1, 5, 6}),
        ("!(!product.items.exists(i, i.qty > 5))", {1, 5, 6}),
        ('product.name == "x" || !product.items.exists(i, i.qty > 5)', {2, 3, 7}),
        ('product.name == "x" && product.items.all(i, i.qty < 10)', set()),
        ('!(product.name == "x" || !product.items.exists(i, i.qty > 5))', {1, 5, 6}),
        # CEL's false && error is false, so its negation selects every row.
        ('!(product.name == "x" && !product.items.exists(i, i.qty > 5))', {1, 2, 3, 4, 5, 6, 7}),
        ('product.name == "x" || !product.items.all(i, i.qty < 10)', {1}),
        ("product.items.exists(i, i.qty > 5) == true", {1, 5, 6}),
        ("product.items.exists(i, i.qty > 5) == false", {2, 3, 7}),
        ("product.items.all(i, i.qty < 10) == false", {1}),
        ('product.items.all(i, i.qty < 10) || product.name == "x"', {2, 3, 5, 7}),
    ],
)
def test_rows(engine: str, cel: str, ids: set[int], request: pytest.FixtureRequest) -> None:
    session: cs.Engine = request.getfixturevalue(f"session_{engine}")
    where = convert(cel, dialect=cs.DIALECTS[engine](), **OPTIONS)
    assert set(session.query_ids(f"SELECT id FROM product WHERE {where}", None)) == ids
