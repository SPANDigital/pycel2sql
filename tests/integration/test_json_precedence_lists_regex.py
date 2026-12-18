"""Execute the fixes for the defects the conformance suite v0.4.0 exposed (see
tests/test_json_precedence_lists_regex.py for the text):

- DuckDB: a one-step JSON access in parentheses wherever something precedes it
  (``age > 20 AND (page->>'title') = 'home'``), which DuckDB before 2.0
  otherwise misreads. The local DuckDB is 1.x, so these fail without the fix.
- A list inside a JSON value read as JSON (``doc->'labels'``).
- List concatenation of literals and of list columns.
- MySQL ``(?i)`` as ``REGEXP_LIKE(x, p, 'i')`` on a case-sensitive column.
- ``matches()`` with the pattern in a column.

A table of its own, as the shared seed data has no JSON lists or patterns.
"""

from __future__ import annotations

import json
import re
from typing import Any

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql.dialect._base import Dialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

pytestmark = pytest.mark.integration

# name, age, page, doc, pattern, tags, string_list
ROWS: list[tuple[str, int, dict[str, Any], dict[str, Any], str | None, list[str], list[str]]] = [
    ("Alice", 30, {"title": "home"}, {"labels": ["x", "y"]}, "^A", ["admin", "dev"], ["a", "b"]),
    ("bob", 17, {"title": "about"}, {"labels": ["xx", "x y"]}, "^B", ["dev"], ["unique"]),
    ("Carol", 45, {}, {}, None, [], []),
    ("alice", 50, {"title": "test"}, {"labels": []}, "ce$", ["ops"], ["z"]),
]
TABLE = "fix_rows"
JSON_VARS = {"page", "doc"}
SCHEMAS = {
    TABLE: Schema(
        [
            FieldSchema("tags", repeated=True, element_type="text"),
            FieldSchema("string_list", repeated=True, element_type="text"),
        ]
    )
}


def _setup(conn: Any, db: str) -> None:
    if db in ("duckdb", "sqlite"):
        if db == "duckdb":
            ddl = (
                f"CREATE OR REPLACE TABLE {TABLE} (name VARCHAR, age INTEGER, page JSON, doc JSON,"
                " pattern VARCHAR, tags VARCHAR[], string_list VARCHAR[])"
            )
            insert = f"INSERT INTO {TABLE} VALUES ($1, $2, $3, $4, $5, $6, $7)"
        else:
            conn.execute(f"DROP TABLE IF EXISTS {TABLE}")
            ddl = (
                f"CREATE TABLE {TABLE} (name TEXT, age INTEGER, page TEXT, doc TEXT,"
                " pattern TEXT, tags TEXT, string_list TEXT)"
            )
            insert = f"INSERT INTO {TABLE} VALUES (?, ?, ?, ?, ?, ?, ?)"
        conn.execute(ddl)
        for name, age, page, doc, pattern, tags, string_list in ROWS:
            lists: list[Any] = (
                [tags, string_list] if db == "duckdb" else [json.dumps(tags), json.dumps(string_list)]
            )
            conn.execute(insert, [name, age, json.dumps(page), json.dumps(doc), pattern, *lists])
        return
    cur = conn.cursor()
    cur.execute(f"DROP TABLE IF EXISTS {TABLE}")
    if db == "pg":
        cur.execute(
            f"CREATE TABLE {TABLE} (name TEXT, age INTEGER, page JSONB, doc JSONB,"
            " pattern TEXT, tags TEXT[], string_list TEXT[])"
        )
    else:
        # Case-sensitive, as CEL compares strings exactly (and as the
        # conformance fixtures declare every MySQL string column).
        cs = "CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs"
        cur.execute(
            f"CREATE TABLE {TABLE} (name VARCHAR(20) {cs}, age INTEGER, page JSON, doc JSON,"
            f" pattern VARCHAR(20) {cs}, tags JSON, string_list JSON)"
        )
    for name, age, page, doc, pattern, tags, string_list in ROWS:
        lists = [tags, string_list] if db == "pg" else [json.dumps(tags), json.dumps(string_list)]
        cur.execute(
            f"INSERT INTO {TABLE} VALUES (%s, %s, %s, %s, %s, %s, %s)",
            (name, age, json.dumps(page), json.dumps(doc), pattern, *lists),
        )
    conn.commit()
    cur.close()


def _query(conn: Any, db: str, where: str, params: list[Any] | None = None) -> set[str]:
    query = f"SELECT name FROM {TABLE} WHERE {where}"
    if db in ("duckdb", "sqlite"):
        return {r[0] for r in conn.execute(query, params or []).fetchall()}
    # psycopg and mysql-connector take %s. A plain (not prepared) cursor: the
    # pure-Python prepared cursor of mysql-connector can hang on some
    # parameterized queries.
    if params:
        query = re.sub(r"\$\d+", "%s", query) if db == "pg" else query.replace("?", "%s")
    cur = conn.cursor()
    try:
        cur.execute(query, tuple(params) if params else None)
        return {r[0] for r in cur.fetchall()}
    except Exception:
        # The connection is shared by the session: leave it usable.
        conn.rollback()
        raise
    finally:
        cur.close()


def _db_params(*names: str) -> list[Any]:
    all_dbs = {
        "pg": pytest.param(("pg", PostgresDialect()), id="pg", marks=(pytest.mark.docker, pytest.mark.postgres)),
        "mysql": pytest.param(("mysql", MySQLDialect()), id="mysql", marks=(pytest.mark.docker, pytest.mark.mysql)),
        "duckdb": pytest.param(("duckdb", DuckDBDialect()), id="duckdb", marks=pytest.mark.duckdb),
        "sqlite": pytest.param(("sqlite", SQLiteDialect()), id="sqlite", marks=pytest.mark.sqlite),
    }
    return [all_dbs[n] for n in names]


@pytest.fixture(params=_db_params("pg", "mysql", "duckdb", "sqlite"))
def any_db(request) -> tuple[Any, Dialect, str]:
    db, dialect = request.param
    conn = request.getfixturevalue(f"{db}_db")
    _setup(conn, db)
    return conn, dialect, db


@pytest.fixture(params=_db_params("pg", "mysql", "duckdb"))
def regex_db(request) -> tuple[Any, Dialect, str]:
    db, dialect = request.param
    conn = request.getfixturevalue(f"{db}_db")
    _setup(conn, db)
    return conn, dialect, db


class TestJsonAccessPrecedence:
    """Fails on DuckDB 1.x without the parentheses ("Failed to cast value to
    numerical", "Malformed JSON"); the other engines read both forms."""

    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            ('page.title == "home"', {"Alice"}),
            ('age > 20 && page.title == "home"', {"Alice"}),
            ('page.title == "home" || page.title == "about"', {"Alice", "bob"}),
            ('"test" == page.title', {"alice"}),
            ('!(page.title == "home")', {"bob", "alice"}),
            # Carol has no title: NOT (TRUE AND NULL) is NULL, as CEL fails.
            ('!(age > 20 && page.title == "home")', {"bob", "alice"}),
            ('age > 40 && page.title == null', {"Carol"}),
            ('age > 20 && page.title in ["home", "test"]', {"Alice", "alice"}),
            ('age > 20 && page.title.startsWith("ho")', {"Alice"}),
            ('age > 20 && page.title.endsWith("st")', {"alice"}),
            ('age > 20 && page.title + "x" == "testx"', {"alice"}),
        ],
    )
    def test_json_variable(self, any_db, cel, expected):
        conn, dialect, db = any_db
        where = convert(cel, dialect=dialect, json_variables=JSON_VARS)
        assert _query(conn, db, where) == expected

    def test_parameterized(self, any_db):
        conn, dialect, db = any_db
        result = convert_parameterized(
            'age > 20 && "test" == page.title', dialect=dialect, json_variables=JSON_VARS
        )
        assert _query(conn, db, result.sql, list(result.parameters)) == {"alice"}


class TestJsonListMembership:
    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            # Row 2's labels are xx and "x y": text containing x, not the element.
            ('"x" in doc.labels', {"Alice"}),
            ('age > 20 && "y" in doc.labels', {"Alice"}),
            ('page.title in doc.labels', set()),
        ],
    )
    def test_membership(self, any_db, cel, expected):
        conn, dialect, db = any_db
        where = convert(cel, dialect=dialect, json_variables=JSON_VARS)
        assert _query(conn, db, where) == expected

    def test_parameterized(self, any_db):
        conn, dialect, db = any_db
        result = convert_parameterized('"x" in doc.labels', dialect=dialect, json_variables=JSON_VARS)
        assert _query(conn, db, result.sql, list(result.parameters)) == {"Alice"}


class TestListConcatenation:
    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            ("age in [17] + [45]", {"bob", "Carol"}),
            ("1 in [1] + [2, 3]", {"Alice", "bob", "Carol", "alice"}),
            ('"unique" in tags + string_list', {"bob"}),
            ('"ops" in tags + string_list', {"alice"}),
            ("size(tags + string_list) == 4", {"Alice"}),
        ],
    )
    def test_concat(self, regex_db, cel, expected):
        conn, dialect, db = regex_db
        assert _query(conn, db, convert(cel, dialect=dialect, schemas=SCHEMAS)) == expected

    def test_parameterized(self, regex_db):
        conn, dialect, db = regex_db
        result = convert_parameterized("age in [17] + [45]", dialect=dialect, schemas=SCHEMAS)
        assert _query(conn, db, result.sql, list(result.parameters)) == {"bob", "Carol"}


class TestRegex:
    def test_case_insensitive_flag(self, regex_db):
        conn, dialect, db = regex_db
        where = convert('name.matches("(?i)^alice$")', dialect=dialect)
        assert _query(conn, db, where) == {"Alice", "alice"}

    def test_case_sensitive_without_flag(self, regex_db):
        conn, dialect, db = regex_db
        assert _query(conn, db, convert('name.matches("^alice$")', dialect=dialect)) == {"alice"}

    @pytest.mark.parametrize("cel", ["name.matches(pattern)", "matches(name, pattern)"])
    def test_pattern_from_column(self, regex_db, cel):
        conn, dialect, db = regex_db
        # NULL pattern (Carol) selects nothing; ^B does not match "bob".
        assert _query(conn, db, convert(cel, dialect=dialect)) == {"Alice", "alice"}

    def test_pattern_expression(self, regex_db):
        conn, dialect, db = regex_db
        where = convert('name.matches("^" + "a")', dialect=dialect)
        assert _query(conn, db, where) == {"alice"}
        where = convert('age > 20 && name.matches("^" + name)', dialect=dialect)
        assert _query(conn, db, where) == {"Alice", "Carol", "alice"}

    def test_pattern_from_column_parameterized(self, regex_db):
        conn, dialect, db = regex_db
        result = convert_parameterized('age > 20 && name.matches(pattern)', dialect=dialect)
        assert _query(conn, db, result.sql, list(result.parameters)) == {"Alice", "alice"}
