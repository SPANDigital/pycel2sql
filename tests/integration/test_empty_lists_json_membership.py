"""Execute the fixes for the defects the conformance suite v0.12.1 exposed,
in the forms the suite has no case for (see tests/test_dialect_parametrized.py
and tests/test_mysql.py for the text):

- A boolean comprehension over an empty list literal is a constant:
  PostgreSQL cannot type ``UNNEST(ARRAY[])`` ("cannot determine type of empty
  array"), and MySQL's ``JSON_TABLE`` over ``JSON_ARRAY()`` fails on a
  collation mix with a case-sensitive column.
- On MySQL a JSON value in a list is ``v MEMBER OF(list)``, NULL for a missing
  key, also for a JSON variable, a list column and a list held in JSON; the
  ``JSON_OVERLAPS(JSON_ARRAY(v), ...)`` form is false there, and its negation
  selected the row (Carol, who has no title).
"""

from __future__ import annotations

from typing import Any

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql.dialect._base import Dialect

from .test_json_precedence_lists_regex import JSON_VARS, SCHEMAS, _db_params, _query, _setup

pytestmark = pytest.mark.integration


@pytest.fixture(params=_db_params("pg", "mysql", "duckdb", "sqlite"))
def any_db(request) -> tuple[Any, Dialect, str]:
    db, dialect = request.param
    conn = request.getfixturevalue(f"{db}_db")
    _setup(conn, db)
    return conn, dialect, db


@pytest.fixture(params=_db_params("mysql"))
def mysql(request) -> tuple[Any, Dialect, str]:
    db, dialect = request.param
    conn = request.getfixturevalue(f"{db}_db")
    _setup(conn, db)
    return conn, dialect, db


class TestEmptyListComprehensions:
    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            ("[].all(x, x == name) && age > 40", {"Carol", "alice"}),
            ("[].exists_one(x, x == name) || age > 40", {"Carol", "alice"}),
            ("![].exists_one(x, x == name)", {"Alice", "bob", "Carol", "alice"}),
            ("age < 20 || ![].all(x, x == name)", {"bob"}),
        ],
    )
    def test_constant(self, any_db, cel, expected):
        conn, dialect, db = any_db
        assert _query(conn, db, convert(cel, dialect=dialect, schemas=SCHEMAS)) == expected

    def test_parameterized(self, any_db):
        conn, dialect, db = any_db
        result = convert_parameterized(
            '[].all(x, x == name + "a") && age > 40', dialect=dialect, schemas=SCHEMAS
        )
        assert result.parameters == [40]
        assert _query(conn, db, result.sql, list(result.parameters)) == {"Carol", "alice"}


class TestMySQLJsonValueMembership:
    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            # page is a JSON variable here; Carol has no title.
            ('page.title in ["home", "test"]', {"Alice", "alice"}),
            ('!(page.title in ["home", "test"])', {"bob"}),
            ("page.title in tags", set()),
            ("!(page.title in tags)", {"Alice", "bob", "alice"}),
            # Carol has no labels either.
            ("!(page.title in doc.labels)", {"Alice", "bob", "alice"}),
        ],
    )
    def test_membership(self, mysql, cel, expected):
        conn, dialect, db = mysql
        where = convert(cel, dialect=dialect, schemas=SCHEMAS, json_variables=JSON_VARS)
        assert "MEMBER OF(" in where
        assert _query(conn, db, where) == expected

    def test_parameterized(self, mysql):
        conn, dialect, db = mysql
        result = convert_parameterized(
            '!(page.title in ["home", "test"])', dialect=dialect, json_variables=JSON_VARS
        )
        assert _query(conn, db, result.sql, list(result.parameters)) == {"bob"}
