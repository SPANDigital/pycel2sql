"""A JSON uint in integer / and %, executed on MySQL and DuckDB.

A value of a JSON variable declared ``uint`` is cast to the dialect's unsigned
type, so that a value above the largest signed integer keeps its sign: MySQL's
``CAST(x AS SIGNED)`` turns 9223372036854775808 negative, and DuckDB's
``CAST(x AS BIGINT)`` fails on it.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest

from pycel2sql import convert
from pycel2sql.dialect._base import Dialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from tests.conformance.engines import _run_dbapi, _run_mysql

pytestmark = pytest.mark.integration

_BIG = 9223372036854775808  # 2**63, one above the largest signed integer
_JSON = {"u": "uint"}

CASES = [
    ("u.k / 2u", _BIG // 2),
    ("u.k % 3u", _BIG % 3),
    ("(u.k - 8u) / 10u", (_BIG - 8) // 10),
]


@pytest.fixture(scope="module")
def uint_mysql(mysql_container) -> Iterator[tuple[Any, Any, Dialect]]:
    import mysql.connector

    conn = mysql.connector.connect(
        host=mysql_container.get_container_host_ip(),
        port=int(mysql_container.get_exposed_port(3306)),
        user=mysql_container.username,
        password=mysql_container.password,
        database=mysql_container.dbname,
        autocommit=True,
        use_pure=True,
    )
    for statement in [
        "DROP TABLE IF EXISTS uint_data",
        "CREATE TABLE uint_data (u JSON)",
        f"""INSERT INTO uint_data (u) VALUES ('{{"k": {_BIG}}}')""",
    ]:
        _run_mysql(conn, statement, None)
    yield conn, _run_mysql, MySQLDialect()
    conn.close()


@pytest.fixture(scope="module")
def uint_duckdb() -> Iterator[tuple[Any, Any, Dialect]]:
    import duckdb

    conn = duckdb.connect(":memory:")
    conn.execute("CREATE TABLE uint_data (u JSON)")
    conn.execute(f"""INSERT INTO uint_data VALUES ('{{"k": {_BIG}}}')""")
    yield conn, _run_dbapi, DuckDBDialect()
    conn.close()


@pytest.fixture(
    params=[
        pytest.param("mysql", marks=[pytest.mark.docker, pytest.mark.mysql]),
        pytest.param("duckdb", marks=pytest.mark.duckdb),
    ]
)
def uint_db(request) -> tuple[Any, Any, Dialect]:
    return request.getfixturevalue(f"uint_{request.param}")


@pytest.mark.parametrize(("cel", "expected"), CASES)
def test_json_uint_above_signed_range(
    uint_db: tuple[Any, Any, Dialect], cel: str, expected: int
) -> None:
    conn, run, dialect = uint_db
    sql = convert(cel, dialect=dialect, json_variables=_JSON)
    rows = run(conn, f"SELECT {sql} FROM uint_data", None)
    assert int(rows[0][0]) == expected, sql
