"""split() with a limit and intervals with a negative or computed quantity, in
forms the conformance suite (v0.15.0, SPEC.md "Splitting a string" and
"Intervals") has no case for. tests/integration/test_split_limit_intervals.py
executes some of them.
"""

from __future__ import annotations

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import UnsupportedDialectFeatureError, UnsupportedOperationError
from tests.conformance import suite as cs

SUITE = cs.load_suite()


def _convert(dialect: str, env: str, cel: str) -> str:
    return convert(cel, dialect=cs.DIALECTS[dialect](), **cs.build_options(SUITE, env))


def _convert_parameterized(dialect: str, env: str, cel: str) -> tuple[str, list[object]]:
    result = convert_parameterized(
        cel, dialect=cs.DIALECTS[dialect](), **cs.build_options(SUITE, env)
    )
    return result.sql, result.parameters


class TestSplitLimitSubscript:
    """A split whose SQL is CASE ... END is parenthesized as the operand of an
    index; Spark's split(s, d, n) is a function call and is not."""

    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            ("postgresql", "(CASE WHEN pattern IS NOT NULL THEN ARRAY[pattern] END)[1] = pattern"),
            ("duckdb", "(CASE WHEN pattern IS NOT NULL THEN [pattern] END)[1] = pattern"),
            (
                "bigquery",
                "(CASE WHEN pattern IS NOT NULL THEN [pattern] END)[SAFE_OFFSET(0)] = pattern",
            ),
            ("spark", "get(CASE WHEN pattern IS NOT NULL THEN array(pattern) END, 0) = pattern"),
        ],
    )
    def test_limit_one(self, dialect, expected):
        assert _convert(dialect, "default", 'pattern.split(" ", 1)[0] == pattern') == expected

    def test_spark_limit_two_is_a_call(self):
        cel = 'name.split(" ", 2)[1] == "x"'
        assert _convert("spark", "default", cel) == "get(split(name, ' ', 2), 1) = 'x'"

    def test_spark_parameterized_binds_the_delimiter_once(self):
        # The limit decides the form and is never a parameter.
        sql, params = _convert_parameterized("spark", "default", 'name.split(" ", 2)[1] == "x"')
        assert sql == "get(split(name, ?, 2), 1) = ?"
        assert params == [" ", "x"]


class TestSplitLimitRefused:
    @pytest.mark.parametrize("dialect", ["mysql", "sqlite", "opensearch"])
    @pytest.mark.parametrize("limit", [-2, 0, 1, 2])
    def test_no_split(self, dialect, limit):
        with pytest.raises(UnsupportedDialectFeatureError):
            _convert(dialect, "default", f'name.split(" ", {limit}).size() == 1')

    @pytest.mark.parametrize("dialect", ["postgresql", "duckdb", "bigquery", "spark"])
    def test_limit_not_a_literal(self, dialect):
        with pytest.raises(UnsupportedOperationError):
            _convert(dialect, "default", 'name.split(" ", age).size() == 1')


class TestSQLiteIntervalArithmetic:
    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            # A time takes time(), not datetime().
            (
                "fixed_time - interval(1, HOUR) < fixed_time",
                "time(fixed_time, '-'||1||' hours') < fixed_time",
            ),
            (
                'fixed_time + duration("1h") > fixed_time',
                "time(fixed_time, '+1 hours') > fixed_time",
            ),
            # Subtracting an unsigned literal negates it after the '+'.
            (
                'birthday - interval(1, MONTH) > date("2007-01-31")',
                "date(birthday, '-'||1||' months') > DATE('2007-01-31')",
            ),
            # A timestamp keeps datetime(); a column quantity is in parentheses.
            (
                "scheduled_at + interval(age, DAY) > scheduled_at",
                "datetime(scheduled_at, (age)||' days') > scheduled_at",
            ),
        ],
    )
    def test_inline(self, cel, expected):
        assert _convert("sqlite", "sql-datetime", cel) == expected

    def test_bound_literal_quantity_is_negated_in_parentheses(self):
        sql, params = _convert_parameterized(
            "sqlite", "sql-datetime", 'birthday - interval(1, MONTH) > date("2007-01-31")'
        )
        assert sql == "date(birthday, -(?)||' months') > DATE(?)"
        assert params == [1, "2007-01-31"]


class TestAccessorValueParentheses:
    def test_with_time_zone_kept(self):
        # AT TIME ZONE binds more tightly than +, so the parentheses stay.
        cel = '(scheduled_at + interval(1, DAY)).getHours("UTC") == 1'
        assert _convert("postgresql", "sql-datetime", cel) == (
            "EXTRACT(HOUR FROM (scheduled_at + INTERVAL '1 DAY') AT TIME ZONE 'UTC') = 1"
        )

    def test_without_time_zone_dropped(self):
        cel = "(scheduled_at + interval(1, DAY)).getHours() == 1"
        assert _convert("postgresql", "sql-datetime", cel) == (
            "EXTRACT(HOUR FROM scheduled_at + INTERVAL '1 DAY') = 1"
        )
