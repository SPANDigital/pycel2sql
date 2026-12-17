"""The shared cel2sql conformance suite: text, parameter and error checks.

Every case of ``conformance/cases`` runs on every dialect the suite defines.
These tests need no database. The ``rows`` checks, which execute the generated
SQL, are in ``tests/integration/test_conformance_rows.py``.

See ``tests/conformance/suite.py`` for the rules, and the README section
"Conformance suite" for how to read a failure.
"""

from __future__ import annotations

import textwrap
from pathlib import Path

import pytest

from pycel2sql import convert
from tests.conformance import suite as cs
from tests.conformance.engines import fixture_statements

SUITE = cs.load_suite()

UNITS = [
    pytest.param(case, dialect, id=f"{case.id}/{dialect}")
    for case in SUITE.cases
    for dialect in cs.DIALECT_NAMES
]


@pytest.mark.parametrize(("case", "dialect"), UNITS)
def test_conformance(case: cs.Case, dialect: str) -> None:
    cs.finish(SUITE, case, dialect, cs.run_unit(SUITE, case, dialect), mode="text")


def test_gaps_file() -> None:
    """gaps.yaml names only real cases and dialects, on which the case is run."""
    problems = cs.check_gaps_file(SUITE)
    assert not problems, "\n".join(problems)


def test_version_is_pinned() -> None:
    assert SUITE.version, "conformance/VERSION is empty"
    assert len(SUITE.cases) > 0


# ---------------------------------------------------------------------------
# Capabilities: each claim has a probe, so a claim cannot outlive the feature.
# A probe is (environment, CEL, a fragment the PostgreSQL output must contain).
# ---------------------------------------------------------------------------

PROBES = {
    "regex": ("default", 'name.matches("a+")', "~"),
    "format": ("default", '"%s!".format([name]) == "a!"', "FORMAT("),
    "strings-ext": (
        "default",
        'name.lowerAscii() == "a" && name.split(",").join("-") == "a"',
        "LOWER(",
    ),
    "native-arrays": (
        "default",
        '"a" in string_list && string_list[0] == "a"',
        "ANY(string_list)",
    ),
    "json": ("product", 'product.metadata.brand == "Acme"', "->>"),
    "object-types": ("product", "product.price > 1.0", "product.price"),
    "sql-date-types": (
        "sql-datetime",
        'birthday + interval(1, DAY) > date("2000-01-01") && scheduled_at.getMonth() == 1'
        " && current_date() > birthday",
        "INTERVAL '1 DAY'",
    ),
}


def test_every_claimed_capability_has_a_probe() -> None:
    assert set(PROBES) == set(cs.CAPABILITIES)


@pytest.mark.parametrize("capability", sorted(PROBES))
def test_capability_claim(capability: str) -> None:
    env, cel, fragment = PROBES[capability]
    got = convert(cel, **cs.build_options(SUITE, env))
    assert fragment in got


def test_type_check_is_not_claimed() -> None:
    """pycel2sql has no type checker: an ill-typed expression converts.

    When this starts failing the library has grown one; add type-check to
    CAPABILITIES and teach the runner about compile errors.
    """
    assert "type-check" not in cs.CAPABILITIES
    assert convert("name == 1", **cs.build_options(SUITE, "default")) == "name = 1"


# ---------------------------------------------------------------------------
# What a schema can say about a bare variable (see suite.build_options).
# ---------------------------------------------------------------------------


def test_bare_list_variable_is_typed_by_the_schema() -> None:
    options = cs.build_options(SUITE, "default")
    assert convert("size(string_list)", **options) == "COALESCE(ARRAY_LENGTH(string_list, 1), 0)"
    assert convert("size(string_list)") == "LENGTH(string_list)"


def test_bare_map_variable_is_not_typed_by_the_schema() -> None:
    """is_json on a column does nothing for a bare variable; only
    ``<table>.<column>`` or the ``json_variables`` option reaches it."""
    options = cs.build_options(SUITE, "default")
    assert convert('page.title == "x"', **options) == "page.title = 'x'"
    assert convert('people.page.title == "x"', **options) == "people.page->>'title' = 'x'"
    assert convert('page.title == "x"', json_variables={"page"}) == "page->>'title' = 'x'"


# ---------------------------------------------------------------------------
# The runner's own rules, on a suite small enough to read.
# ---------------------------------------------------------------------------


def _tiny_suite(tmp_path: Path, cases: str, gaps: str = "") -> cs.Suite:
    (tmp_path / "cases").mkdir()
    (tmp_path / "cases" / "t.yaml").write_text(textwrap.dedent(cases), encoding="utf-8")
    (tmp_path / "environments.yaml").write_text(
        "default:\n  dataset: people\n  variables: {name: string}\n"
        "typed:\n  requires: [type-check]\n  variables: {name: string}\n",
        encoding="utf-8",
    )
    (tmp_path / "fixtures").mkdir()
    (tmp_path / "fixtures" / "datasets.yaml").write_text(
        "people:\n  columns: {id: int, name: string}\n", encoding="utf-8"
    )
    (tmp_path / "VERSION").write_text("test\n", encoding="utf-8")
    (tmp_path / "gaps.yaml").write_text(textwrap.dedent(gaps), encoding="utf-8")
    return cs.load_suite(tmp_path)


CASES = """
    - id: t/eq
      cel: name == "a"
      env: default
      sql: {postgresql: "name = 'a'", mysql: "name = 'WRONG'", opensearch: "name = 'a'"}
      params:
        sql: {postgresql: "name = $1"}
        values: [{string: a}]
      unsupported: {sqlite: not here}
      rows: {dataset: people, ids: [1]}
    - id: t/typed
      cel: name == 1
      env: typed
      error: {kind: compile-error, dialects: [postgresql]}
    - id: t/errors
      cel: name.matches("a+")
      env: default
      error: {kind: unsupported-dialect-feature, dialects: [sqlite, postgresql]}
    - id: t/parse
      cel: name ==
      env: default
      error: {dialects: [postgresql]}
    - id: t/parse_kind
      cel: name ==
      env: default
      error: {kind: invalid-arguments, dialects: [postgresql]}
    - id: t/values
      cel: name == "a"
      env: default
      params:
        sql: {postgresql: "name = $1"}
        values: [{int: 1}]
"""


class _FakeEngine:
    def __init__(self, ids: list[int]) -> None:
        self.ids = ids
        self.queries: list[tuple[str, object]] = []

    def query_ids(self, query: str, parameters: object) -> list[int]:
        self.queries.append((query, parameters))
        return self.ids


def test_runner_unit_rules(tmp_path: Path) -> None:
    suite = _tiny_suite(tmp_path, CASES)
    by_id = {case.id: case for case in suite.cases}

    def run(case_id: str, dialect: str, engine: cs.Engine | None = None) -> cs.UnitResult:
        return cs.run_unit(suite, by_id[case_id], dialect, engine)

    assert run("t/eq", "postgresql").failures == []
    assert "text differs" in run("t/eq", "mysql").failures[0]
    assert run("t/eq", "opensearch").skip == "dialect not implemented"
    assert run("t/eq", "sqlite").skip == "unsupported by the suite on this dialect"
    assert run("t/eq", "duckdb").skip == "not asserted by the suite on this dialect"
    assert run("t/typed", "postgresql").skip == "missing capability: type-check"
    assert run("t/errors", "sqlite").failures == []
    assert "succeeded, want failure" in run("t/errors", "postgresql").failures[0]
    # A parse failure satisfies an absent kind, and no kind but compile-error.
    assert run("t/parse", "postgresql").failures == []
    assert "failed to parse" in run("t/parse_kind", "postgresql").failures[0]
    assert "values differ" in run("t/values", "postgresql").failures[0]

    # rows: inline and parameterized, with the generated SQL and bound values.
    good = _FakeEngine([1])
    unit = run("t/eq", "postgresql", good)
    assert (unit.failures, unit.rows_inline, unit.rows_params) == ([], 1, 1)
    assert good.queries == [
        ("SELECT id FROM people WHERE name = 'a'", None),
        ("SELECT id FROM people WHERE name = $1", ["a"]),
    ]
    unit = run("t/eq", "postgresql", _FakeEngine([1, 2]))
    assert len(unit.failures) == 2 and "selected ids [1, 2], want [1]" in unit.failures[0]
    # The rows check uses the SQL the port generated even where the text differs.
    unit = run("t/eq", "mysql", good)
    assert len(unit.failures) == 1 and unit.rows_inline == 1


def test_runner_gap_rules(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    gaps = """
        - {id: t/eq, dialects: [mysql], reason: known}
        - {id: t/values, reason: known}
        - {id: t/errors, dialects: [sqlite], reason: stale}
        - {id: t/eq, dialects: [postgresql], reason: rows only}
    """
    suite = _tiny_suite(tmp_path, CASES, gaps)
    by_id = {case.id: case for case in suite.cases}
    monkeypatch.setattr(cs, "TALLIES", {})

    def outcome(case_id: str, dialect: str, engine: cs.Engine | None = None) -> str:
        case = by_id[case_id]
        try:
            cs.finish(suite, case, dialect, cs.run_unit(suite, case, dialect, engine), mode="m")
        except pytest.xfail.Exception:  # a subclass of fail.Exception: catch it first
            return "xfail"
        except pytest.fail.Exception as exc:
            return f"fail: {exc.msg}"
        except pytest.skip.Exception as exc:
            return f"skip: {exc.msg}"
        return "pass"

    assert outcome("t/eq", "mysql") == "xfail"  # listed, fails
    assert outcome("t/values", "postgresql") == "xfail"  # listed for every dialect
    assert outcome("t/errors", "postgresql").startswith("fail: t/errors on postgresql failed")
    assert outcome("t/errors", "sqlite").startswith("fail: stale gap")  # listed, passes
    # Listed, text passes, rows not run: neither confirmed nor stale.
    assert outcome("t/eq", "postgresql").startswith("skip: listed in gaps.yaml")
    assert outcome("t/eq", "postgresql", _FakeEngine([9])) == "xfail"
    assert outcome("t/eq", "postgresql", _FakeEngine([1])).startswith("fail: stale gap")
    assert outcome("t/parse", "postgresql") == "pass"
    assert cs.TALLIES["m"].outcomes["postgresql"] == {
        cs.EXPECTED_FAIL: 2, cs.FAILED: 2, cs.SKIPPED: 1, cs.PASSED: 1,
    }


def test_gaps_file_rules(tmp_path: Path) -> None:
    gaps = """
        - {id: t/nope, reason: r}
        - {id: t/eq, dialects: [oracle], reason: r}
        - {id: t/eq, dialects: [opensearch], reason: r}
        - {id: t/eq, dialects: [duckdb], reason: r}
        - {id: t/typed, reason: r}
        - {id: t/values, reason: ""}
        - {id: t/values, dialects: [postgresql], reason: r}
    """
    problems = "\n".join(cs.check_gaps_file(_tiny_suite(tmp_path, CASES, gaps)))
    assert "'t/nope' is not a case in the suite" in problems
    assert "unknown dialect 'oracle'" in problems
    assert "t/eq on opensearch, but the case is not run there (dialect not implemented)" in problems
    assert "t/eq on duckdb, but the case is not run there (not asserted" in problems
    assert "'t/typed' (dialects []) matches no asserted case and dialect" in problems
    assert "'t/values' has no reason" in problems
    assert "t/values on postgresql is listed more than once" in problems


def test_param_values_compare_type_and_value() -> None:
    assert cs.describe_got(True) == cs.describe_want("bool", True) != cs.describe_want("int", 1)
    assert cs.describe_got(1) == cs.describe_want("int", 1) != cs.describe_want("double", 1.0)
    assert cs.describe_got(50000.5) == cs.describe_want("double", 50000.5)
    assert cs.describe_got(1.0) == cs.describe_want("double", 1)
    assert cs.describe_got("1") == cs.describe_want("string", "1") != cs.describe_want("int", 1)
    assert cs.describe_got(b"\x01\xff") == cs.describe_want("bytes_hex", "01FF")


@pytest.mark.parametrize("engine", cs.ENGINE_NAMES)
def test_fixture_statements(engine: str) -> None:
    """One statement per line; comments and blank lines are skipped."""
    statements = fixture_statements(engine)
    assert statements and not any(s.startswith("--") or not s.strip() for s in statements)
    assert sum(s.startswith("INSERT INTO people") for s in statements) == 10
