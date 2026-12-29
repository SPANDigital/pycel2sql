"""timestamp(x) of a timestamp, timestamp(x) of a string on MySQL, and the
normalization of a SQLite julianday() comparison operand (conformance suite
v0.19.0, SPEC.md "Timestamp literals" and "Timestamp comparisons on SQLite";
the review fixes of Go cel2sql #268)."""

from __future__ import annotations

import pytest

from pycel2sql import convert
from pycel2sql._errors import MaxDepthExceededError
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

_SCHEMAS = {
    "t": Schema(
        [
            FieldSchema(name="created_at", type="timestamp"),
            FieldSchema(name="updated_at", type="timestamp"),
            FieldSchema(name="name", type="text"),
            FieldSchema(name="doc", type="jsonb", is_json=True, is_jsonb=True),
        ]
    )
}
F = "'%Y-%m-%d %H:%M:%f'"


def _sqlite(cel: str, **kwargs: object) -> str:
    return convert(cel, dialect=SQLiteDialect(), schemas=_SCHEMAS, **kwargs)  # type: ignore[arg-type]


class TestTimestampOfTimestamp:
    """timestamp(x) of a timestamp is x alone on every dialect: a cast is
    not the identity everywhere (MySQL's DATETIME rounds the fraction)."""

    @pytest.mark.parametrize(
        "dialect",
        [PostgresDialect, MySQLDialect, DuckDBDialect, BigQueryDialect, SparkDialect],
    )
    def test_column(self, dialect: type) -> None:
        sql = convert("timestamp(updated_at) == created_at", dialect=dialect(), schemas=_SCHEMAS)
        assert sql == "updated_at = created_at"

    def test_sqlite_outside_a_comparison(self) -> None:
        # Not datetime(updated_at), which drops the fraction.
        assert _sqlite("timestamp(updated_at).getHours() == 8") == (
            "CAST(strftime('%H', updated_at) AS INTEGER) = 8"
        )

    def test_arithmetic_argument_keeps_its_grouping(self) -> None:
        sql = convert(
            'timestamp(created_at + duration("1h")).getHours() == 8',
            dialect=PostgresDialect(),
            schemas=_SCHEMAS,
        )
        assert sql == "EXTRACT(HOUR FROM (created_at + INTERVAL '1 HOUR')) = 8"

    def test_mysql_string_is_datetime_6(self) -> None:
        # CAST(x AS DATETIME) is DATETIME(0), which rounds a fraction in x.
        sql = convert('timestamp(name + ".100Z") == created_at', dialect=MySQLDialect(),
                      schemas=_SCHEMAS)
        assert sql == "CAST(CONCAT(name, '.100Z') AS DATETIME(6)) = created_at"

    def test_mysql_whole_second_literal_keeps_datetime(self) -> None:
        sql = convert('created_at == timestamp("2024-05-01T08:00:07Z")', dialect=MySQLDialect(),
                      schemas=_SCHEMAS)
        assert sql == "created_at = CAST('2024-05-01T08:00:07Z' AS DATETIME)"


class TestSQLiteJulianDayOperand:
    """Go cel2sql #268 review fixes, checked here."""

    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            # An identity cast around the moves is stepped through:
            # julianday(datetime(created_at, '+1 seconds')) dropped the
            # fraction.
            (
                'timestamp(created_at + duration("1s")) == timestamp("2024-05-01T08:00:08.100Z")',
                "julianday(created_at, '+1 seconds') = julianday('2024-05-01T08:00:08.100Z')",
            ),
            # ... and between them, the moves in order.
            (
                'timestamp(timestamp(created_at) + duration("1s")) - duration("2h") < updated_at',
                "julianday(created_at, '+1 seconds', '-2 hours') < julianday(updated_at)",
            ),
            ("timestamp(timestamp(updated_at)) == created_at",
             "julianday(updated_at) = julianday(created_at)"),
            # timestamp(x) of a dyn (JSON) value is julianday(x).
            (
                "timestamp(t.doc.seen) == updated_at",
                "julianday(json_extract(t.doc, '$.seen')) = julianday(updated_at)",
            ),
            # Of a string that is not a literal, with a move.
            (
                'timestamp(name) + duration("1s") > created_at',
                "julianday(name, '+1 seconds') > julianday(created_at)",
            ),
        ],
    )
    def test_forms(self, cel: str, expected: str) -> None:
        assert _sqlite(cel) == expected

    @pytest.mark.parametrize(
        "cel",
        [
            "created_at == updated_at",
            'created_at + duration("1h") == updated_at',
            "timestamp(created_at) == updated_at",
            "timestamp(timestamp(created_at)) == updated_at",
            'timestamp(created_at + duration("1s")) == timestamp("2024-05-01T08:00:08.100Z")',
            'timestamp(created_at + duration("1h")) - duration("1s") == updated_at',
        ],
    )
    def test_depth_matches_postgresql(self, cel: str) -> None:
        # The operand is not counted twice, and each step through a move or
        # an identity cast counts as visiting it would: the smallest
        # max_depth that converts is the same as on PostgreSQL.
        def smallest(dialect: type) -> int:
            for limit in range(1, 200):
                try:
                    convert(cel, dialect=dialect(), schemas=_SCHEMAS, max_depth=limit)
                except MaxDepthExceededError:
                    continue
                return limit
            raise AssertionError("never converted")

        assert smallest(SQLiteDialect) == smallest(PostgresDialect)

    def test_nested_identity_casts_hit_the_limit(self) -> None:
        nested = "created_at"
        for _ in range(20):
            nested = f"timestamp({nested})"
        for dialect in (SQLiteDialect, PostgresDialect):
            with pytest.raises(MaxDepthExceededError):
                convert(f"{nested} == updated_at", dialect=dialect(), schemas=_SCHEMAS,
                        max_depth=10)
        # The default limit (100) refuses 120 on SQLite as on PostgreSQL.
        deep = "created_at"
        for _ in range(120):
            deep = f"timestamp({deep})"
        for dialect in (SQLiteDialect, PostgresDialect):
            with pytest.raises(MaxDepthExceededError):
                convert(f"{deep} == updated_at", dialect=dialect(), schemas=_SCHEMAS)


class TestSQLiteArithmeticOutsideAComparison:
    """strftime('%Y-%m-%d %H:%M:%f', x, m), one call per move, whatever x
    and m are (SPEC.md, "Outside a comparison on SQLite")."""

    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            (
                '(updated_at + duration("1h")).getMilliseconds() == 100',
                f"CAST(substr(strftime('%f', strftime({F}, updated_at, '+1 hours')), 4) "
                "AS INTEGER) = 100",
            ),
            (
                '(updated_at + duration("1h") + duration("100ms")).getMilliseconds() == 200',
                f"CAST(substr(strftime('%f', strftime({F}, strftime({F}, updated_at, "
                "'+1 hours'), '+0.1 seconds')), 4) AS INTEGER) = 200",
            ),
            (
                '(updated_at - duration("90m")).getHours() == 6',
                f"CAST(strftime('%H', strftime({F}, updated_at, '-90 minutes')) AS INTEGER) = 6",
            ),
        ],
    )
    def test_forms(self, cel: str, expected: str) -> None:
        assert _sqlite(cel) == expected
