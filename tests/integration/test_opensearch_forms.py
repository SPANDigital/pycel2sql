"""OpenSearch forms that the conformance suite has no case for, executed.

The negation pushed down to the leaves, exists() in its three shapes, unary
minus and the other OpenSearch rules (conformance SPEC.md, "OpenSearch") are
general; the suite has a case for each rule, and these expressions exercise
the same rules in combinations it does not. Each runs on OpenSearch (the
suite's fixtures/opensearch, through the SQL plugin's current engine) and on
DuckDB (fixtures/ddl/duckdb.sql), and both must select the same rows of the
people dataset. SQL's three-valued logic gives the CEL result on DuckDB for
these expressions, as none reads a missing value under a negation that
OpenSearch would select.

Opt-in like the conformance rows checks on OpenSearch: set
PYCEL2SQL_TEST_OPENSEARCH=1 or PYCEL2SQL_OPENSEARCH_URL.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql.dialect import DuckDBDialect, OpenSearchDialect
from tests.conformance import engines
from tests.conformance import suite as cs

pytestmark = [pytest.mark.integration, pytest.mark.docker, pytest.mark.opensearch]

SUITE = cs.load_suite()
OPTIONS = cs.build_options(SUITE, "default")

EXPRESSIONS = [
    # De Morgan, with a disjunction as an operand of AND.
    '!(name == "Alice" && age > 20)',
    '!(name == "Alice" || age > 20)',
    'adult && !(age > 30 && height > 1.7)',
    '!((age > 30 && height > 1.7) || name == "Bob")',
    "!!(age > 40 || height < 1.6)",
    # Inverse operators, NOT IN, IS NULL.
    "!(age < 30)",
    "!(age >= 30) && !(height <= 1.7)",
    '!(name in ["Alice", "Bob"])',
    "!(null_var == null)",
    "!(adult == false)",
    # Negated string and regex predicates.
    '!name.contains("o")',
    '!name.startsWith("A")',
    '!name.endsWith("e")',
    '!name.matches("^[A-Z]")',
    # exists(): mirrored comparisons, literal lists.
    'string_list.exists(x, "b" <= x)',
    "scores.exists(s, 86 < s)",
    '["Al", "Bo"].exists(p, name.startsWith(p) || name.endsWith(p))',
    "[25, 30].exists(a, a == age) && adult",
    # A column whose NULL is CEL's null (row 29): NOT x = v, and in a
    # conditional's condition x IS NOT NULL AND x = v (suite v0.16.0).
    'name != "Bob" && !(age in [20, 30])',
    '!(name != "Alice" || age < 25)',
    '(name == "Alice" ? 1 : 0) == 0',
    # A condition compared with true or false, and an int literal beside an
    # int column in a conditional.
    '(name == "Alice" || age > 40) != true',
    "(age > 30 ? age : 0) > 40",
    # Unary minus as an operand of arithmetic.
    "10 - -age > 40",
    "-age * 2 < -60",
]


@pytest.fixture(scope="module")
def opensearch(opensearch_url) -> Iterator[cs.Engine]:
    session = engines.open_opensearch(opensearch_url)
    yield session
    session.close()


@pytest.fixture(scope="module")
def duckdb() -> Iterator[cs.Engine]:
    session = engines.open_duckdb()
    yield session
    session.close()


@pytest.mark.parametrize("cel", EXPRESSIONS)
def test_same_rows_as_duckdb(cel: str, opensearch: cs.Engine, duckdb: cs.Engine) -> None:
    want = duckdb.query_ids(
        f"SELECT id FROM people WHERE {convert(cel, dialect=DuckDBDialect(), **OPTIONS)}", None
    )
    where = convert(cel, dialect=OpenSearchDialect(), **OPTIONS)
    assert opensearch.query_ids(f"SELECT id FROM people AS people WHERE {where}", None) == want
    params = convert_parameterized(cel, dialect=OpenSearchDialect(), **OPTIONS)
    got = opensearch.query_ids(
        f"SELECT id FROM people AS people WHERE {params.sql}", params.parameters
    )
    assert got == want
