"""Conformance suite v0.32.0: an index by a string literal on a JSON value is
the field of that name, so a key chain gives exactly the SQL of the field
chain (SPEC.md, "JSON key chains"); every step of a chain counts toward the
depth limit (SPEC.md, "Limits", "Steps of a chain"); a key that is not a
plain name is refused at any step. Beyond the suite: the forms that must not
change with it."""

from __future__ import annotations

import time

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import InvalidFieldNameError, MaxDepthExceededError
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

DIALECTS = [
    PostgresDialect(),
    MySQLDialect(),
    SQLiteDialect(),
    DuckDBDialect(),
    BigQueryDialect(),
    SparkDialect(),
    OpenSearchDialect(),
]
_ids = lambda d: type(d).__name__  # noqa: E731

DYN = {"tree": "dyn"}
SCHEMAS = {
    "t": Schema(
        [
            FieldSchema(name="doc", type="jsonb", is_jsonb=True),
            FieldSchema(name="doc_json", type="json", is_json=True),
            FieldSchema(name="select", type="jsonb", is_jsonb=True),
            FieldSchema(name="c" * 70, type="jsonb", is_jsonb=True),
            FieldSchema(name="rows", type="jsonb", is_jsonb=True),
        ]
    )
}

# Each key chain and the field chain it must equal, with the options.
CHAINS = [
    ('tree["a"]["b"] == "x"', 'tree.a.b == "x"', {"json_variables": DYN}),
    ('tree.a["b"] != "x"', 'tree.a.b != "x"', {"json_variables": DYN}),
    ('!(tree["a"].b == "x")', '!(tree.a.b == "x")', {"json_variables": DYN}),
    ('tree["a"]["n"] > 4', "tree.a.n > 4", {"json_variables": DYN}),
    ("size(tree[\"a\"][\"l\"]) == 0", "size(tree.a.l) == 0", {"json_variables": DYN}),
    ('"p" in tree["a"]["l"]', '"p" in tree.a.l', {"json_variables": DYN}),
    ('has(tree["a"].b)', "has(tree.a.b)", {"json_variables": DYN}),
    ('tree["a"]["l"].exists(v, v == "p")', 'tree.a.l.exists(v, v == "p")', {"json_variables": DYN}),
    ('tree["a"]["b"].startsWith("x")', 'tree.a.b.startsWith("x")', {"json_variables": DYN}),
    ('t.doc["a"].c["d"] == "x"', 't.doc.a.c.d == "x"', {"schemas": SCHEMAS}),
    ('t.doc_json["a"]["b"] != "x"', 't.doc_json.a.b != "x"', {"schemas": SCHEMAS}),
    ('has(t.doc_json["a"].b)', "has(t.doc_json.a.b)", {"schemas": SCHEMAS}),
    ('t.doc["a"]["n"] > 4', "t.doc.a.n > 4", {"schemas": SCHEMAS}),
    ('"p" in t.doc_json.a["l"]', '"p" in t.doc_json.a.l', {"schemas": SCHEMAS}),
]


def _both(cel: str, dialect: object, **kw: object) -> tuple[str, str]:
    inline = convert(cel, dialect=dialect, **kw)  # type: ignore[arg-type]
    params = convert_parameterized(cel, dialect=dialect, **kw)  # type: ignore[arg-type]
    return inline, f"{params.sql} {params.parameters!r}"


def _outcome(cel: str, dialect: object, **kw: object) -> object:
    try:
        return _both(cel, dialect, **kw)
    except Exception as e:  # noqa: BLE001 - the kind is what is compared
        return type(e)


@pytest.mark.parametrize("dialect", DIALECTS, ids=_ids)
@pytest.mark.parametrize(("chain", "fields", "options"), CHAINS)
def test_key_chain_is_the_field_chain(
    chain: str, fields: str, options: dict[str, object], dialect: object
) -> None:
    assert _outcome(chain, dialect, **options) == _outcome(fields, dialect, **options)


def test_json_column_follows_the_root_column() -> None:
    sql = convert('t.doc_json["a"]["b"] != "x"', dialect=PostgresDialect(), schemas=SCHEMAS)
    assert sql.startswith("CASE WHEN json_typeof(t.doc_json->'a'->'b') = 'null'")


@pytest.mark.parametrize("dialect", DIALECTS, ids=_ids)
@pytest.mark.parametrize("cel", ['page["a b"]', 'page["a-b"]', 'page[""]', 'page["1a"]', 'tree.a["b c"]'])
def test_key_not_plain_name_refused(cel: str, dialect: object) -> None:
    with pytest.raises(InvalidFieldNameError):
        convert(f'{cel} == "x"', dialect=dialect, json_variables={"page": "string", **DYN})  # type: ignore[arg-type]


@pytest.mark.parametrize("step", [".a", '["a"]'])
def test_chain_steps_count_toward_depth(step: str) -> None:
    opts = {"dialect": PostgresDialect(), "json_variables": DYN}
    assert convert("tree" + step * 98 + ' == "x"', **opts)  # type: ignore[arg-type]
    for n in (99, 200, 10_000):
        start = time.perf_counter()
        with pytest.raises(MaxDepthExceededError):
            convert("tree" + step * n + ' == "x"', **opts)  # type: ignore[arg-type]
        assert time.perf_counter() - start < 5


def test_chain_after_list_index_is_one_path() -> None:
    """From v0.33.0 a list index is a step of the path, kept as JSON, and
    the keys after it continue the chain ("A chain after a list index")."""
    pg = PostgresDialect()
    assert (
        convert('tree.rows[0]["a"]["b"] == "x"', dialect=pg, json_variables=DYN)
        == "tree->'rows'->0->'a'->>'b' = 'x'"
    )


@pytest.mark.parametrize("dialect", [PostgresDialect(), MySQLDialect()], ids=_ids)
@pytest.mark.parametrize(
    "cel",
    ['t.select.a == "x"', 't.select["a"] == "x"', f't.{"c" * 70}["a"] == "x"', f't.{"c" * 70}.a == "x"'],
)
def test_json_column_checked_as_column_name(cel: str, dialect: object) -> None:
    with pytest.raises(InvalidFieldNameError):
        convert(cel, dialect=dialect, schemas=SCHEMAS)  # type: ignore[arg-type]


def test_keys_below_json_column_are_data() -> None:
    assert (
        convert('t.doc["select"]["from"] == "x"', dialect=PostgresDialect(), schemas=SCHEMAS)
        == "t.doc->'select'->>'from' = 'x'"
    )


def test_column_alias_applies_to_chain() -> None:
    assert (
        convert(
            'tree["a"]["b"] == "x"',
            dialect=PostgresDialect(),
            json_variables=DYN,
            column_aliases={"tree": "tree_col"},
        )
        == "tree_col->'a'->>'b' = 'x'"
    )


def test_iteration_variable_hides_json_variable() -> None:
    """An iteration variable named like a JSON variable is not JSON."""
    sql = convert('[1].exists(tree, tree["a"] == 1)', dialect=PostgresDialect(), json_variables=DYN)
    assert "tree->" not in sql


HAS_FORMS = [
    "has(t.{c}.a)",
    'has(t.{c}["a"].b)',
    "has(t.{c}.a.b)",
    'has(t.{c}["a"]["b"].d)',
    "has(t.{c}.a.b.d)",
]
SQL_DIALECTS = [d for d in DIALECTS if not isinstance(d, OpenSearchDialect)]


@pytest.mark.parametrize("dialect", [PostgresDialect(), MySQLDialect()], ids=_ids)
@pytest.mark.parametrize("column", ["select", "c" * 70])
@pytest.mark.parametrize("form", HAS_FORMS)
def test_json_column_checked_under_has(form: str, column: str, dialect: object) -> None:
    """has() with one key or a nested path, in the field and the index form,
    checks the JSON column as a column name (reserved word, length)."""
    with pytest.raises(InvalidFieldNameError):
        convert(form.format(c=column), dialect=dialect, schemas=SCHEMAS)  # type: ignore[arg-type]
    with pytest.raises(InvalidFieldNameError):
        convert_parameterized(form.format(c=column), dialect=dialect, schemas=SCHEMAS)  # type: ignore[arg-type]


@pytest.mark.parametrize("dialect", SQL_DIALECTS, ids=_ids)
@pytest.mark.parametrize("form", HAS_FORMS)
def test_normal_json_column_under_has_converts(form: str, dialect: object) -> None:
    assert "t.doc" in convert(form.format(c="doc"), dialect=dialect, schemas=SCHEMAS)  # type: ignore[arg-type]


PARENS = {"schemas": SCHEMAS, "json_variables": DYN}
# Each parenthesized chain and the same chain without parentheses.
PAREN_CHAINS = [
    ('(t.doc)["a"]["b"] == "x"', 't.doc.a.b == "x"'),
    ('(t.doc.a)["b"] == "x"', 't.doc.a.b == "x"'),
    ('((tree)["a"]).b == "x"', 'tree.a.b == "x"'),
    ('(t.doc).a.b == "x"', 't.doc.a.b == "x"'),
    ('(tree.a).b == "x"', 'tree.a.b == "x"'),
    ('((t.doc).a).b != "x"', 't.doc.a.b != "x"'),
    ('(tree.a).n > 4', "tree.a.n > 4"),
    ("has((t.doc.a).b)", "has(t.doc.a.b)"),
    ('has((tree)["a"].b)', "has(tree.a.b)"),
    ('size((tree.a)["l"]) == 0', "size(tree.a.l) == 0"),
    ("size((t.doc).a.l) == 0", "size(t.doc.a.l) == 0"),
    ('"p" in (tree["a"]).l', '"p" in tree.a.l'),
    ('"p" in (t.doc)["a"].l', '"p" in t.doc.a.l'),
    ('(tree).a.l.exists(v, v == "p")', 'tree.a.l.exists(v, v == "p")'),
]


@pytest.mark.parametrize("dialect", DIALECTS, ids=_ids)
@pytest.mark.parametrize(("parenthesized", "plain"), PAREN_CHAINS)
def test_parentheses_are_no_step_of_a_chain(parenthesized: str, plain: str, dialect: object) -> None:
    assert _outcome(parenthesized, dialect, **PARENS) == _outcome(plain, dialect, **PARENS)
