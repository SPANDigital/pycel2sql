"""The conformance suite as data, and the checks for one case on one dialect.

The suite is a pinned copy of https://github.com/SPANDigital/cel2sql-conformance
under ``conformance/`` at the ref recorded in ``conformance/VERSION`` (see
``scripts/sync-conformance.sh``). Its SPEC.md is normative; this module follows
it. The cases this library is known to fail are listed in
``conformance/gaps.yaml``, which belongs to this repository.

One case on one dialect is one *unit*: its text, parameter and rows checks pass
or fail together, and ``gaps.yaml`` lists units. They are not split because
SPEC.md defines a gap per case and dialect, and because the checks are not
independent: a rows failure is nearly always the same defect as a text
difference seen from the other side.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

import pytest
import yaml
from celpy.celparser import CELParseError, CELParser

from pycel2sql import _errors as errors
from pycel2sql import convert, convert_parameterized
from pycel2sql.dialect._base import Dialect
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

SUITE_DIR = Path(__file__).resolve().parents[2] / "conformance"

# Every dialect the suite defines, in reporting order.
DIALECT_NAMES = ("postgresql", "mysql", "sqlite", "duckdb", "bigquery", "spark", "opensearch")

# The subset of dialects whose SQL the suite also executes. The first four
# load fixtures/ddl/<engine>.sql; OpenSearch loads fixtures/opensearch/ and
# runs only where a node is available (tests/conformance/engines.py).
SQL_ENGINE_NAMES = ("postgresql", "mysql", "sqlite", "duckdb")
ENGINE_NAMES = (*SQL_ENGINE_NAMES, "opensearch")

# The dialects this library implements: every dialect the suite defines.
DIALECTS: dict[str, Callable[[], Dialect]] = {
    "postgresql": PostgresDialect,
    "mysql": MySQLDialect,
    "sqlite": SQLiteDialect,
    "duckdb": DuckDBDialect,
    "bigquery": BigQueryDialect,
    "spark": SparkDialect,
    "opensearch": OpenSearchDialect,
}

# What this library can do, in the suite's vocabulary. tests/conformance/
# test_conformance.py::test_capability_claim proves each claim with a probe.
#
# type-check is absent: pycel2sql parses CEL and never type-checks it, so an
# ill-typed expression such as `name == 1` converts.
#
# sql-date-types is claimed with a caveat: there is no environment to build and
# nothing is typed. date(), time(), datetime(), interval(n, UNIT),
# current_date() and the getters are recognised by name, on any operand.
#
# matches-function is claimed: the parser has no notion of declared functions,
# so matches(name, "a+") converts exactly as name.matches("a+") does.
CAPABILITIES = frozenset(
    {
        "regex",
        "matches-function",
        "format",
        "strings-ext",
        "native-arrays",
        "json",
        "object-types",
        "sql-date-types",
    }
)

# A suite error kind, and the exception classes of this library that satisfy
# it. compile-error has no class: it is a failure of a CEL type checker, which
# this library does not have. The nearest thing is a parse failure, which is
# the only failure that happens before conversion.
ERROR_KINDS: dict[str, tuple[type[errors.ConversionError], ...]] = {
    "unsupported-expression": (
        errors.UnsupportedExpressionError,
        errors.UnsupportedOperationError,
        errors.UnsupportedTypeError,
        errors.InvalidComprehensionError,
    ),
    "unsupported-dialect-feature": (errors.UnsupportedDialectFeatureError,),
    "invalid-field-name": (errors.InvalidFieldNameError,),
    "invalid-arguments": (errors.InvalidArgumentsError,),
    "invalid-regex": (errors.InvalidRegexPatternError,),
    "invalid-duration": (errors.InvalidDurationError,),
    "limit-exceeded": (
        errors.MaxDepthExceededError,
        errors.MaxOutputLengthExceededError,
        errors.MaxComprehensionDepthExceededError,
    ),
}

KIND_COMPILE_ERROR = "compile-error"

_parser = CELParser()


class SuiteError(Exception):
    """The suite files, or gaps.yaml, are not what this runner can read."""


# ---------------------------------------------------------------------------
# Data model. Unknown fields are ignored on purpose: SPEC.md lets a minor
# release add optional fields without breaking an older runner.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Rows:
    dataset: str
    ids: frozenset[int]
    excepted: frozenset[str]


@dataclass(frozen=True)
class Case:
    id: str
    cel: str
    env: str
    requires: tuple[str, ...]
    sql: dict[str, str]
    has_params: bool
    params_sql: dict[str, str]
    params_values: tuple[tuple[str, Any], ...]
    has_error: bool
    error_kind: str
    error_dialects: tuple[str, ...]
    unsupported: dict[str, str]
    rows: Rows | None


@dataclass(frozen=True)
class Environment:
    name: str
    dataset: str | None
    requires: tuple[str, ...]
    variables: dict[str, str]
    schemas: dict[str, list[dict[str, Any]]] | None
    # SPEC.md, "Environments": a variable's CEL name -> its column's SQL name.
    column_aliases: dict[str, str] = field(default_factory=dict)


@dataclass
class Gap:
    id: str
    dialects: tuple[str, ...]
    reason: str

    def covers(self, dialect: str) -> bool:
        return not self.dialects or dialect in self.dialects


@dataclass(frozen=True)
class Suite:
    version: str
    cases: tuple[Case, ...]
    environments: dict[str, Environment]
    datasets: dict[str, dict[str, str]]  # dataset -> column -> neutral type
    gaps: tuple[Gap, ...]

    def gap_for(self, case_id: str, dialect: str) -> Gap | None:
        found = None
        for gap in self.gaps:
            if gap.id == case_id and gap.covers(dialect):
                found = gap
        return found


def _read_yaml(path: Path) -> Any:
    with path.open(encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def _text_map(case_id: str, what: str, value: Any) -> dict[str, str]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise SuiteError(f"{case_id}: {what} is not a map")
    for dialect, text in value.items():
        # PyYAML reads YAML 1.1, where an unquoted scalar such as -1 or yes is
        # not a string. The suite quotes those; fail loudly if one slips by.
        if not isinstance(text, str):
            raise SuiteError(f"{case_id}: {what}.{dialect} was read as {type(text).__name__}")
    return dict(value)


def _param_value(case_id: str, entry: Any) -> tuple[str, Any]:
    if not isinstance(entry, dict) or len(entry) != 1:
        raise SuiteError(f"{case_id}: a params value must be a one-entry map, got {entry!r}")
    ((kind, value),) = entry.items()
    return str(kind), value


def _load_case(raw: dict[str, Any]) -> Case:
    case_id = str(raw["id"])
    params = raw.get("params")
    error = raw.get("error")
    rows = raw.get("rows")
    return Case(
        id=case_id,
        cel=str(raw["cel"]),
        env=str(raw["env"]),
        requires=tuple(raw.get("requires") or ()),
        sql=_text_map(case_id, "sql", raw.get("sql")),
        has_params=params is not None,
        params_sql=_text_map(case_id, "params.sql", (params or {}).get("sql")),
        params_values=tuple(
            _param_value(case_id, v) for v in ((params or {}).get("values") or ())
        ),
        has_error=error is not None,
        error_kind=str((error or {}).get("kind") or ""),
        error_dialects=tuple((error or {}).get("dialects") or ()),
        unsupported={str(k): str(v) for k, v in (raw.get("unsupported") or {}).items()},
        rows=None
        if rows is None
        else Rows(
            dataset=str(rows["dataset"]),
            ids=frozenset(int(i) for i in rows.get("ids") or ()),
            excepted=frozenset((rows.get("except") or {}).keys()),
        ),
    )


def load_cases(suite_dir: Path = SUITE_DIR) -> tuple[Case, ...]:
    files = sorted((suite_dir / "cases").glob("*.yaml"))
    if not files:
        raise SuiteError(f"no case files under {suite_dir / 'cases'}")
    cases: list[Case] = []
    seen: set[str] = set()
    for path in files:
        group = path.stem
        for raw in _read_yaml(path) or ():
            case = _load_case(raw)
            if not case.id.startswith(group + "/") or case.id.count("/") != 1:
                raise SuiteError(f"{path.name}: case id {case.id!r} is not {group}/<name>")
            if case.id in seen:
                raise SuiteError(f"{path.name}: duplicate case id {case.id!r}")
            seen.add(case.id)
            cases.append(case)
    return tuple(cases)


def load_gaps(path: Path) -> tuple[Gap, ...]:
    gaps = []
    for raw in _read_yaml(path) or ():
        gaps.append(
            Gap(
                id=str(raw.get("id") or ""),
                dialects=tuple(raw.get("dialects") or ()),
                reason=str(raw.get("reason") or "").strip(),
            )
        )
    return tuple(gaps)


def load_suite(suite_dir: Path = SUITE_DIR, gaps_path: Path | None = None) -> Suite:
    environments = {
        name: Environment(
            name=name,
            dataset=raw.get("dataset"),
            requires=tuple(raw.get("requires") or ()),
            variables=dict(raw.get("variables") or {}),
            schemas=raw.get("schemas"),
            column_aliases={
                str(k): str(v) for k, v in (raw.get("column_aliases") or {}).items()
            },
        )
        for name, raw in _read_yaml(suite_dir / "environments.yaml").items()
    }
    datasets = {
        name: dict(raw["columns"])
        for name, raw in _read_yaml(suite_dir / "fixtures" / "datasets.yaml").items()
    }
    return Suite(
        version=(suite_dir / "VERSION").read_text(encoding="utf-8").strip(),
        cases=load_cases(suite_dir),
        environments=environments,
        datasets=datasets,
        gaps=load_gaps(gaps_path or suite_dir / "gaps.yaml"),
    )


# ---------------------------------------------------------------------------
# Environments
# ---------------------------------------------------------------------------


def build_options(suite: Suite, env_name: str) -> dict[str, Any]:
    """The keyword arguments that stand in for a CEL environment.

    pycel2sql has no type checker and takes no variable declarations, so
    SPEC.md asks for two things instead:

    - ``schemas``. An environment with a ``schemas`` block (``product``) passes
      that block, keyed by table name, so ``product.metadata.brand`` resolves as
      ``table.field``, and one more schema, keyed by the environment's name,
      for its variables that are not rows or maps (``row-lists``' ``recs:
      list<object<rec>>``, a repeated field whose ``element_type`` names the
      table ``rec``). Any other environment gets one schema, keyed by its
      dataset name, built from the dataset's columns (or from ``variables``
      when it has no dataset): a ``list<T>`` entry is a repeated field and a
      ``map<K,V>`` entry is a JSON field.
    - ``json_variables``: every ``map<K,V>`` variable of the environment, mapped
      to ``V``, the CEL type of its values (so ``map<string,int>`` values are
      numbers and ``map<string,list<string>>`` values are lists), and every
      ``dyn`` variable, mapped to ``dyn`` (one JSON column of any value). SPEC.md
      makes this part of building the environment, not a departure from the
      default options.

    Why both are needed for a *bare* variable:

    - ``repeated`` in the schema is honoured: the converter looks a bare
      identifier up by field name in every schema, so ``size(string_list)`` and
      ``x in string_list`` are typed as array operations.
    - ``is_json`` in the schema is not: JSON detection is
      ``schemas[<root identifier>]``, so a bare ``page.title`` reads as table
      ``page``, which no schema declares. Only ``json_variables`` reaches it.
    - Scalar types are passed through as the suite's neutral type names, and
      ``FieldSchema.type`` is read for two of them: ``bool`` and ``bytes``. So
      ``data: bytes`` is what makes ``size(data)`` count bytes. A timestamp is
      still recognised by its name (``created_at``, ``updated_at``,
      ``timestamp``, ``ts``), not by a declaration.
    """
    env = suite.environments[env_name]
    options: dict[str, Any] = {}
    json_variables = {
        name: _map_value_type(str(t))
        for name, t in env.variables.items()
        if str(t).strip().startswith("map<")
    }
    # A dyn variable is one JSON column too (SPEC.md, "Environments"), whose
    # value says nothing of its type: a JSON list of it has no element type.
    json_variables.update(
        {name: "dyn" for name, t in env.variables.items() if str(t).strip() == "dyn"}
    )
    if json_variables:
        options["json_variables"] = json_variables
    # Every variable the environment declares, used or not (SPEC.md, "JSON
    # lists": on PostgreSQL a loop variable with the name of one names its
    # column).
    if env.variables:
        options["variables"] = sorted(env.variables)
    # SPEC.md, "Environments", "Column aliases": passed as it stands; every
    # other option keeps the CEL names.
    if env.column_aliases:
        options["column_aliases"] = dict(env.column_aliases)
    if env.schemas:
        options["schemas"] = {
            table: Schema(
                [
                    FieldSchema(
                        name=str(f["name"]),
                        type=str(f.get("type", "text")),
                        repeated=bool(f.get("repeated", False)),
                        is_json=bool(f.get("json", False)),
                        is_jsonb=bool(f.get("jsonb", False)),
                        element_type=str(f.get("element_type", "")),
                    )
                    for f in fields
                ]
            )
            for table, fields in env.schemas.items()
        }
        # A variable beside the schemas that is not a row-typed variable (a
        # list of rows, recs: list<object<rec>>) is a field of one more
        # schema, keyed by the environment's name: a bare identifier is looked
        # up by field name in every schema, and object<rec> names the table
        # rec under ``schemas``.
        extra = [
            _field(name, t)
            for name, t in env.variables.items()
            if not str(t).strip().startswith(("object<", "map<")) and str(t).strip() != "dyn"
        ]
        if extra:
            options["schemas"][env_name] = Schema(extra)
        return options
    if env.dataset is not None:
        if env.dataset not in suite.datasets:
            raise SuiteError(f"environment {env_name}: no dataset {env.dataset!r}")
        table, columns = env.dataset, suite.datasets[env.dataset]
    else:
        table, columns = env_name, env.variables
    options["schemas"] = {table: Schema([_field(name, t) for name, t in columns.items()])}
    return options


def _map_value_type(neutral_type: str) -> str:
    """``V`` of ``map<K,V>``: ``map<string,list<string>>`` gives ``list<string>``."""
    inner = neutral_type.strip()[len("map<") : -1]
    return inner.split(",", 1)[1].strip()


def _field(name: str, neutral_type: str) -> FieldSchema:
    t = str(neutral_type).strip()
    if t.startswith("list<") and t.endswith(">"):
        return FieldSchema(name=name, type=t, repeated=True, element_type=t[5:-1].strip())
    if t.startswith("map<") and t.endswith(">"):
        return FieldSchema(name=name, type=t, is_json=True)
    if t in ("json", "jsonb"):
        # The column of a dyn variable: one JSON value.
        return FieldSchema(name=name, type=t, is_json=True, is_jsonb=t == "jsonb")
    return FieldSchema(name=name, type=t)


def missing_capability(suite: Suite, case: Case) -> str | None:
    env = suite.environments.get(case.env)
    needed = (*(env.requires if env else ()), *case.requires)
    for capability in needed:
        if capability not in CAPABILITIES:
            return capability
    return None


# ---------------------------------------------------------------------------
# One unit
# ---------------------------------------------------------------------------


class Engine(Protocol):
    """One database session with the suite's fixtures loaded."""

    def query_ids(self, query: str, parameters: Sequence[Any] | None) -> list[int]: ...


@dataclass
class UnitResult:
    skip: str = ""  # non-empty: the unit is not asserted, and why
    failures: list[str] = field(default_factory=list)
    rows_applies: bool = False  # SPEC.md asserts rows for this unit
    rows_inline: int = 0  # rows checks executed with inline SQL
    rows_params: int = 0  # rows checks executed with bound parameters

    def fail(self, message: str) -> None:
        self.failures.append(message)


def skip_reason(suite: Suite, case: Case, dialect: str) -> str:
    """Why a unit is not asserted, or "" if it is."""
    if dialect not in DIALECTS:
        return "dialect not implemented"
    capability = missing_capability(suite, case)
    if capability is not None:
        return f"missing capability: {capability}"
    if dialect in case.unsupported:
        return "unsupported by the suite on this dialect"
    if dialect in case.error_dialects:
        return ""
    if dialect not in case.sql and dialect not in case.params_sql:
        return "not asserted by the suite on this dialect"
    return ""


def rows_apply(suite: Suite, case: Case, dialect: str) -> bool:
    """Whether SPEC.md asserts a rows check for this unit."""
    return (
        case.rows is not None
        and dialect in ENGINE_NAMES
        and dialect in case.sql
        and dialect not in case.rows.excepted
        and not skip_reason(suite, case, dialect)
    )


def run_unit(suite: Suite, case: Case, dialect: str, engine: Engine | None = None) -> UnitResult:
    """Run every check SPEC.md defines for one case on one dialect.

    Without an engine the rows check is not executed; the caller decides what
    that means for a listed gap (see ``finish``).
    """
    unit = UnitResult(skip=skip_reason(suite, case, dialect))
    if unit.skip:
        return unit
    if case.env not in suite.environments:
        unit.fail(f"environment {case.env!r} is not in environments.yaml")
        return unit
    want_error = dialect in case.error_dialects
    want_sql = case.sql.get(dialect)
    want_params_sql = case.params_sql.get(dialect)
    if want_error and (want_sql is not None or want_params_sql is not None):
        unit.fail(f"malformed case: {dialect} is listed under error and under sql/params")
        return unit

    options = dict(build_options(suite, case.env), dialect=DIALECTS[dialect]())

    # The nearest thing to "compile" this library has is the parse.
    parse_error: Exception | None = None
    try:
        _parser.parse(case.cel)
    except CELParseError as exc:
        parse_error = exc

    if want_error:
        _check_error(unit, case, options, parse_error)
        return unit
    if parse_error is not None:
        unit.fail(f"CEL parse failed: {_one_line(parse_error)}")
        return unit

    got_sql: str | None = None
    if want_sql is not None:
        try:
            got_sql = convert(case.cel, **options)
        except Exception as exc:  # noqa: BLE001 - any failure is a finding
            unit.fail(f"sql: conversion failed: {_describe(exc)}")
        else:
            if got_sql != want_sql:
                unit.fail(f"sql: text differs\n    want: {want_sql}\n    got:  {got_sql}")

    got_params = None
    if want_params_sql is not None:
        try:
            got_params = convert_parameterized(case.cel, **options)
        except Exception as exc:  # noqa: BLE001
            unit.fail(f"params: conversion failed: {_describe(exc)}")
        else:
            if got_params.sql != want_params_sql:
                unit.fail(
                    f"params: text differs\n    want: {want_params_sql}\n    got:  {got_params.sql}"
                )
            want_values = [describe_want(kind, value) for kind, value in case.params_values]
            got_values = [describe_got(value) for value in got_params.parameters]
            if want_values != got_values:
                unit.fail(f"params: values differ\n    want: {want_values}\n    got:  {got_values}")

    # rows: asserted on each engine listed under sql and not under rows.except,
    # with the SQL this library generated, and again with the parameterized SQL
    # and its bound values when the case has params for the engine.
    unit.rows_applies = rows_apply(suite, case, dialect)
    if not unit.rows_applies or engine is None:
        return unit
    assert case.rows is not None
    if case.rows.dataset not in suite.datasets:
        unit.fail(f"rows: dataset {case.rows.dataset!r} is not in fixtures/datasets.yaml")
        return unit
    if got_sql is not None:
        unit.rows_inline += 1
        _check_rows(unit, engine, dialect, "rows", case.rows, got_sql, None)
    if got_params is not None:
        unit.rows_params += 1
        _check_rows(
            unit,
            engine,
            dialect,
            "rows (parameterized)",
            case.rows,
            got_params.sql,
            got_params.parameters,
        )
    return unit


def _check_error(
    unit: UnitResult, case: Case, options: dict[str, Any], parse_error: Exception | None
) -> None:
    """Conversion must fail, in both APIs, with the kind the case names.

    A parse failure satisfies only compile-error or an absent kind.
    """
    kind = case.error_kind
    if parse_error is not None:
        if kind and kind != KIND_COMPILE_ERROR:
            unit.fail(
                f"error: want kind {kind}, but the expression failed to parse: "
                f"{_one_line(parse_error)}"
            )
        return
    if kind == KIND_COMPILE_ERROR:
        # Only reachable if the case does not also require type-check.
        unit.fail("error: want a compile error, but this library has no type checker")
        return
    # A kind added by a later suite version cannot be told apart, so SPEC.md
    # asks only that conversion fails.
    classes = ERROR_KINDS.get(kind, ())
    for api in (convert, convert_parameterized):
        try:
            api(case.cel, **options)
        except Exception as exc:  # noqa: BLE001
            if kind and not isinstance(exc, classes or errors.ConversionError):
                unit.fail(f"error: {api.__name__} failed with {_describe(exc)}, not kind {kind}")
        else:
            unit.fail(f"error: {api.__name__} succeeded, want failure")


def _check_rows(
    unit: UnitResult,
    engine: Engine,
    dialect: str,
    label: str,
    rows: Rows,
    where: str,
    parameters: Sequence[Any] | None,
) -> None:
    # The dataset name was checked against fixtures/datasets.yaml, and the
    # condition is the output under test: it must run exactly as generated.
    # On OpenSearch the index is aliased to its own name, as the suite's own
    # runner does, so that product.metadata.brand reads field metadata.brand.
    table = rows.dataset
    if dialect == "opensearch":
        table = f"{rows.dataset} AS {rows.dataset}"
    query = f"SELECT id FROM {table} WHERE {where}"
    try:
        got = engine.query_ids(query, parameters)
    except Exception as exc:  # noqa: BLE001 - a database error is the finding
        unit.fail(f"{label}: query failed: {_describe(exc)}\n    query: {query}")
        return
    if set(got) != rows.ids:
        unit.fail(
            f"{label}: selected ids {sorted(set(got))}, want {sorted(rows.ids)}\n    query: {query}"
        )


def describe_want(kind: str, value: Any) -> str:
    """A suite parameter value as ``<type>:<value>``."""
    if kind == "string":
        return f"string:{value!r}"
    if kind == "int":
        return f"int:{int(value)}"
    if kind == "double":
        return f"double:{float(value)!r}"
    if kind == "bool":
        return f"bool:{bool(value)}"
    if kind == "bytes_hex":
        return f"bytes_hex:{str(value).lower()}"
    return f"unknown value type {kind!r} in the suite"


def describe_got(value: Any) -> str:
    """A bound parameter in the same form, so type and value are both compared."""
    if isinstance(value, bool):  # before int: bool is an int in Python
        return f"bool:{value}"
    if isinstance(value, str):
        return f"string:{value!r}"
    if isinstance(value, int):
        return f"int:{value}"
    if isinstance(value, float):
        return f"double:{value!r}"
    if isinstance(value, bytes | bytearray):
        return f"bytes_hex:{bytes(value).hex()}"
    if value is None:
        return "null"
    return f"{type(value).__name__}:{value!r}"


def _one_line(exc: BaseException) -> str:
    return " ".join(str(exc).split())


def _describe(exc: BaseException) -> str:
    detail = exc.internal() if isinstance(exc, errors.ConversionError) else str(exc)
    return f"{type(exc).__name__}: {' '.join(detail.split())}"


# ---------------------------------------------------------------------------
# The gaps rule, and the tally the summary is printed from
# ---------------------------------------------------------------------------

PASSED, EXPECTED_FAIL, SKIPPED, FAILED = "passed", "expected-fail", "skipped", "failed"


@dataclass
class Tally:
    """Outcomes of one mode of the run ("text" or "execution")."""

    outcomes: dict[str, dict[str, int]] = field(default_factory=dict)  # dialect -> outcome -> n
    skips: dict[str, dict[str, int]] = field(default_factory=dict)  # dialect -> reason -> n
    rows_inline: dict[str, int] = field(default_factory=dict)
    rows_params: dict[str, int] = field(default_factory=dict)

    def count(self, dialect: str, outcome: str, reason: str = "") -> None:
        per = self.outcomes.setdefault(dialect, {})
        per[outcome] = per.get(outcome, 0) + 1
        if outcome == SKIPPED:
            reasons = self.skips.setdefault(dialect, {})
            reasons[reason] = reasons.get(reason, 0) + 1


TALLIES: dict[str, Tally] = {}

# engine -> version string, filled in by tests/conformance/engines.py.
ENGINE_VERSIONS: dict[str, str] = {}


def finish(suite: Suite, case: Case, dialect: str, unit: UnitResult, *, mode: str) -> None:
    """Apply the gaps rule to one unit, record it, and end the test accordingly.

    - a failure that is not listed fails;
    - a listed gap that passes fails ("stale gap");
    - a listed gap that fails is an expected failure (pytest xfail), not a pass.
    """
    tally = TALLIES.setdefault(mode, Tally())
    tally.rows_inline[dialect] = tally.rows_inline.get(dialect, 0) + unit.rows_inline
    tally.rows_params[dialect] = tally.rows_params.get(dialect, 0) + unit.rows_params
    gap = suite.gap_for(case.id, dialect)
    rows_ran = unit.rows_inline + unit.rows_params > 0

    if unit.skip:
        tally.count(dialect, SKIPPED, unit.skip)
        pytest.skip(unit.skip)
    if unit.failures and gap is not None:
        tally.count(dialect, EXPECTED_FAIL)
        pytest.xfail(
            f"expected failure (gaps.yaml): {gap.reason}\n" + "\n".join(unit.failures)
        )
    if unit.failures:
        tally.count(dialect, FAILED)
        pytest.fail(
            f"{case.id} on {dialect} failed and is not listed in conformance/gaps.yaml:\n"
            + "\n".join(unit.failures),
            pytrace=False,
        )
    if gap is not None and unit.rows_applies and not rows_ran:
        # The text matched, but the rows check that may be what fails did not
        # run, so the gap can neither be confirmed nor called stale.
        reason = "listed in gaps.yaml; not verifiable without the rows check"
        tally.count(dialect, SKIPPED, reason)
        pytest.skip(reason + " (run tests/integration/test_conformance_rows.py)")
    if gap is not None:
        tally.count(dialect, FAILED)
        pytest.fail(
            f"stale gap: {case.id} on {dialect} is listed in conformance/gaps.yaml but passes; "
            f"remove the entry (reason given: {gap.reason})",
            pytrace=False,
        )
    tally.count(dialect, PASSED)


def check_gaps_file(suite: Suite) -> list[str]:
    """Mistakes in gaps.yaml that no single unit can report."""
    problems = []
    cases = {case.id: case for case in suite.cases}
    seen: set[tuple[str, str]] = set()
    for gap in suite.gaps:
        if not gap.reason:
            problems.append(f"gaps.yaml: {gap.id!r} has no reason")
        case = cases.get(gap.id)
        if case is None:
            problems.append(f"gaps.yaml: {gap.id!r} is not a case in the suite; remove the entry")
            continue
        for dialect in gap.dialects:
            if dialect not in DIALECT_NAMES:
                problems.append(f"gaps.yaml: {gap.id!r} lists unknown dialect {dialect!r}")
                continue
            # A gap is for behaviour: not for a dialect this library lacks, a
            # missing capability, or a dialect the suite does not assert.
            reason = skip_reason(suite, case, dialect)
            if reason:
                problems.append(
                    f"gaps.yaml lists {gap.id} on {dialect}, but the case is not run there "
                    f"({reason}); remove the entry"
                )
        covered = [d for d in DIALECT_NAMES if gap.covers(d) and not skip_reason(suite, case, d)]
        if not covered:
            problems.append(
                f"gaps.yaml: the entry for {gap.id!r} (dialects {list(gap.dialects)}) matches no "
                "asserted case and dialect; remove it"
            )
        for dialect in covered:
            if (gap.id, dialect) in seen:
                problems.append(f"gaps.yaml: {gap.id} on {dialect} is listed more than once")
            seen.add((gap.id, dialect))
    return problems


def summary_lines() -> list[str]:
    """The per-dialect table printed at the end of a run."""
    if not TALLIES:
        return []
    suite = load_suite()
    lines = [f"conformance suite {suite.version} - {len(suite.cases)} cases"]
    for mode, tally in TALLIES.items():
        lines.append("")
        lines.append(f"[{mode}]")
        lines.append(f"{'dialect':<11} {'passed':>7} {'expected-fail':>13} {'skipped':>8} {'failed':>7}")
        for dialect in DIALECT_NAMES:
            n = tally.outcomes.get(dialect)
            if n is None:
                continue
            lines.append(
                f"{dialect:<11} {n.get(PASSED, 0):>7} {n.get(EXPECTED_FAIL, 0):>13} "
                f"{n.get(SKIPPED, 0):>8} {n.get(FAILED, 0):>7}"
            )
        reasons: dict[str, list[str]] = {}
        for dialect in DIALECT_NAMES:
            for reason, count in tally.skips.get(dialect, {}).items():
                reasons.setdefault(reason, []).append(f"{dialect} {count}")
        if reasons:
            lines.append("skipped, by reason:")
            lines.extend(f"  {reason}: {', '.join(per)}" for reason, per in sorted(reasons.items()))
        if any(tally.rows_inline.values()) or any(tally.rows_params.values()):
            lines.append("rows checks executed (inline SQL / bound parameters):")
            for engine in ENGINE_NAMES:
                if engine in tally.outcomes:
                    lines.append(
                        f"  {engine:<11} {tally.rows_inline.get(engine, 0)} / "
                        f"{tally.rows_params.get(engine, 0)}"
                        f"   ({engine} {ENGINE_VERSIONS.get(engine, 'version unknown')})"
                    )
    return lines
