"""String-literal escaping and interval syntax per dialect.

Mirrors ``literal_escaping_test.go`` in the Go cel2sql. The expected SQL was
checked by executing it against MySQL 8.4, PostgreSQL 17, SQLite, DuckDB and
Spark 4.0.
"""

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import InvalidDurationError, UnsupportedDialectFeatureError
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect

_DIALECTS = {
    "postgres": PostgresDialect(),
    "sqlite": SQLiteDialect(),
    "duckdb": DuckDBDialect(),
    "mysql": MySQLDialect(),
    "bigquery": BigQueryDialect(),
    "spark": SparkDialect(),
}

# Whether a backslash is an escape character inside a quoted string literal
# by default.
_BACKSLASH_ESCAPES = {
    "postgres": False,
    "sqlite": False,
    "duckdb": False,
    "mysql": True,
    "bigquery": True,
    "spark": True,
}

# CEL source for the value  x\' OR 1=1 --  (x, backslash, quote, ...).
_PAYLOAD = r'''"x\\' OR 1=1 -- "'''


def _cases(expected: dict[str, str]):
    return [pytest.param(name, sql, id=name) for name, sql in expected.items()]


def _closes_literal_early(sql: str, prefix: str, backslash_escapes: bool) -> bool:
    """Report whether ``sql`` holds anything but one string literal after ``prefix``.

    A small model of how each database scans a quoted string.
    """
    assert sql.startswith(prefix)
    rest = sql[len(prefix):]
    assert rest[0] == "'", f"expected a string literal after {prefix!r} in {sql!r}"
    i = 1
    while i < len(rest):
        if backslash_escapes and rest[i] == "\\":
            i += 2
        elif rest[i] == "'" and i + 1 < len(rest) and rest[i + 1] == "'":
            i += 2
        elif rest[i] == "'":
            return i != len(rest) - 1
        else:
            i += 1
    return True  # never closed


class TestStringLiteralBackslash:
    """A value ending in a backslash followed by a quote must stay one literal.

    Where backslash is an escape character, doubling the quote alone lets the
    backslash consume it and the remainder of the value run on as SQL.
    """

    @pytest.mark.parametrize(
        "name,expected",
        _cases({
            "postgres": r"name = 'x\'' OR 1=1 -- '",
            "sqlite": r"name = 'x\'' OR 1=1 -- '",
            "duckdb": r"name = 'x\'' OR 1=1 -- '",
            "mysql": r"name = 'x\\'' OR 1=1 -- '",
            "bigquery": r"name = 'x\\\' OR 1=1 -- '",
            "spark": r"name = 'x\\\' OR 1=1 -- '",
        }),
    )
    def test_payload_literal(self, name, expected):
        sql = convert(f"name == {_PAYLOAD}", dialect=_DIALECTS[name])
        assert sql == expected
        assert not _closes_literal_early(sql, "name = ", _BACKSLASH_ESCAPES[name])

    def test_bigquery_escapes_newlines(self):
        # BigQuery rejects a quoted string that contains a raw newline.
        sql = convert(r'name == "a\nb\rc"', dialect=BigQueryDialect())
        assert sql == r"name = 'a\nb\rc'"

    @pytest.mark.parametrize(
        "name,expected",
        _cases({
            "postgres": r"POSITION('x\'' OR 1=1 -- ' IN name) > 0",
            "sqlite": r"INSTR(name, 'x\'' OR 1=1 -- ') > 0",
            "duckdb": r"CONTAINS(name, 'x\'' OR 1=1 -- ')",
            "mysql": r"LOCATE('x\\'' OR 1=1 -- ', name) > 0",
            "bigquery": r"STRPOS(name, 'x\\\' OR 1=1 -- ') > 0",
            "spark": r"LOCATE('x\\\' OR 1=1 -- ', name) > 0",
        }),
    )
    def test_contains_payload(self, name, expected):
        assert convert(f"name.contains({_PAYLOAD})", dialect=_DIALECTS[name]) == expected

    @pytest.mark.parametrize(
        "name,expected",
        _cases({
            "postgres": r"name = ANY(ARRAY['x\'' OR 1=1 -- ', 'zzz'])",
            "mysql": (
                r"JSON_OVERLAPS(JSON_ARRAY(name), JSON_ARRAY('x\\'' OR 1=1 -- ', 'zzz'))"
            ),
            "bigquery": r"name IN UNNEST(['x\\\' OR 1=1 -- ', 'zzz'])",
            "spark": r"array_contains(array('x\\\' OR 1=1 -- ', 'zzz'), name)",
        }),
    )
    def test_in_list_payload(self, name, expected):
        sql = convert(f'name in [{_PAYLOAD}, "zzz"]', dialect=_DIALECTS[name])
        assert sql == expected

    @pytest.mark.parametrize(
        "name,expected",
        _cases({
            "postgres": r"REPLACE(name, 'x\'' OR 1=1 -- ', 'q') = 'q'",
            "mysql": r"REPLACE(name, 'x\\'' OR 1=1 -- ', 'q') = 'q'",
            "bigquery": r"REPLACE(name, 'x\\\' OR 1=1 -- ', 'q') = 'q'",
            "spark": r"REPLACE(name, 'x\\\' OR 1=1 -- ', 'q') = 'q'",
        }),
    )
    def test_replace_payload(self, name, expected):
        sql = convert(f'name.replace({_PAYLOAD}, "q") == "q"', dialect=_DIALECTS[name])
        assert sql == expected

    @pytest.mark.parametrize(
        "name,expected",
        _cases({
            "postgres": r"regexp_split_to_array(name, '***=' || 'x\'' OR 1=1 -- ')",
            "bigquery": r"SPLIT(name, 'x\\\' OR 1=1 -- ')",
            # Spark's split takes a regular expression: the backslash of the
            # payload is escaped for the regex, then for the literal.
            "spark": r"split(name, 'x\\\\\' OR 1=1 -- ')",
        }),
    )
    def test_split_payload(self, name, expected):
        sql = convert(f"name.split({_PAYLOAD}).size() > 5", dialect=_DIALECTS[name])
        assert expected in sql


class TestLikePattern:
    """A LIKE pattern needs two levels of escaping: the pattern's own, then
    the literal's."""

    _STARTS_WITH = {
        "postgres": r"name LIKE 'x\\'' OR 1=1 -- %' ESCAPE E'\\'",
        "sqlite": r"name LIKE 'x\\'' OR 1=1 -- %' ESCAPE '\'",
        "duckdb": r"name LIKE 'x\\'' OR 1=1 -- %' ESCAPE '\'",
        "mysql": r"name LIKE 'x\\\\'' OR 1=1 -- %' ESCAPE '\\'",
        "bigquery": r"name LIKE 'x\\\\\' OR 1=1 -- %'",
        "spark": r"name LIKE 'x\\\\\' OR 1=1 -- %' ESCAPE '\\'",
    }

    @pytest.mark.parametrize("name,expected", _cases(_STARTS_WITH))
    def test_starts_with_payload(self, name, expected):
        sql = convert(f"name.startsWith({_PAYLOAD})", dialect=_DIALECTS[name])
        assert sql == expected

    @pytest.mark.parametrize("name,expected", _cases(_STARTS_WITH))
    def test_starts_with_payload_parameterized(self, name, expected):
        # LIKE patterns are inlined by convert_parameterized(), so they need
        # the same escaping.
        result = convert_parameterized(
            f"name.startsWith({_PAYLOAD})", dialect=_DIALECTS[name]
        )
        assert result.sql == expected
        assert result.parameters == []

    @pytest.mark.parametrize(
        "name,expected",
        _cases({
            "postgres": r"name LIKE '%50\%\_' ESCAPE E'\\'",
            "sqlite": r"name LIKE '%50\%\_' ESCAPE '\'",
            "duckdb": r"name LIKE '%50\%\_' ESCAPE '\'",
            "mysql": r"name LIKE '%50\\%\\_' ESCAPE '\\'",
            "bigquery": r"name LIKE '%50\\%\\_'",
            "spark": r"name LIKE '%50\\%\\_' ESCAPE '\\'",
        }),
    )
    def test_ends_with_wildcards(self, name, expected):
        # Wildcards in the value are escaped for LIKE, and the backslashes
        # that adds are themselves escaped where the literal needs it.
        assert convert('name.endsWith("50%_")', dialect=_DIALECTS[name]) == expected

    @pytest.mark.parametrize(
        "name,expected",
        _cases({
            "postgres": r"name LIKE '%it''s' ESCAPE E'\\'",
            "mysql": r"name LIKE '%it''s' ESCAPE '\\'",
            "bigquery": r"name LIKE '%it\'s'",
            "spark": r"name LIKE '%it\'s' ESCAPE '\\'",
        }),
    )
    def test_ends_with_apostrophe(self, name, expected):
        assert convert('name.endsWith("it\'s")', dialect=_DIALECTS[name]) == expected


class TestRegexLiteral:
    """Regex patterns are always inlined, by convert() and
    convert_parameterized() alike, so both go through the literal writer."""

    _DIGITS = {
        "postgres": "name ~ '[[:digit:]]{3}'",
        "duckdb": r"regexp_matches(name, '\d{3}')",
        # Unescaped, '\d{3}' reaches the regex engine as d{3}.
        "mysql": r"name REGEXP '\\d{3}'",
        "bigquery": r"REGEXP_CONTAINS(name, '\\d{3}')",
        "spark": r"name RLIKE '\\d{3}'",
    }

    _PAYLOAD_PATTERN = {
        "postgres": r"name ~ 'a\'' OR 1=1 -- '",
        "duckdb": r"regexp_matches(name, 'a\'' OR 1=1 -- ')",
        "mysql": r"name REGEXP 'a\\'' OR 1=1 -- '",
        "bigquery": r"REGEXP_CONTAINS(name, 'a\\\' OR 1=1 -- ')",
        "spark": r"name RLIKE 'a\\\' OR 1=1 -- '",
    }

    _PAYLOAD_PREFIX = {
        "postgres": "name ~ ",
        "duckdb": "regexp_matches(name, ",
        "mysql": "name REGEXP ",
        "bigquery": "REGEXP_CONTAINS(name, ",
        "spark": "name RLIKE ",
    }

    @pytest.mark.parametrize("name,expected", _cases(_DIGITS))
    def test_digit_class(self, name, expected):
        assert convert(r'name.matches("\\d{3}")', dialect=_DIALECTS[name]) == expected

    @pytest.mark.parametrize("name,expected", _cases(_DIGITS))
    def test_digit_class_parameterized(self, name, expected):
        result = convert_parameterized(r'name.matches("\\d{3}")', dialect=_DIALECTS[name])
        assert result.sql == expected
        assert result.parameters == []

    @pytest.mark.parametrize("name,expected", _cases(_PAYLOAD_PATTERN))
    def test_payload(self, name, expected):
        sql = convert(r'''name.matches("a\\' OR 1=1 -- ")''', dialect=_DIALECTS[name])
        assert sql == expected
        literal = sql.removesuffix(")") if sql.endswith("')") else sql
        assert not _closes_literal_early(
            literal, self._PAYLOAD_PREFIX[name], _BACKSLASH_ESCAPES[name]
        )

    @pytest.mark.parametrize("name,expected", _cases(_PAYLOAD_PATTERN))
    def test_payload_parameterized(self, name, expected):
        result = convert_parameterized(
            r'''name.matches("a\\' OR 1=1 -- ")''', dialect=_DIALECTS[name]
        )
        assert result.sql == expected
        assert result.parameters == []

    @pytest.mark.parametrize("name,expected", _cases(_PAYLOAD_PATTERN))
    def test_payload_function_form(self, name, expected):
        sql = convert(r'''matches(name, "a\\' OR 1=1 -- ")''', dialect=_DIALECTS[name])
        assert sql == expected

    @pytest.mark.parametrize(
        "name,expected",
        _cases({
            "bigquery": r"REGEXP_CONTAINS(name, '(?i)a\\.b')",
            "duckdb": r"regexp_matches(name, 'a\.b', 'i')",
            "spark": r"name RLIKE '(?i)a\\.b'",
        }),
    )
    def test_case_insensitive(self, name, expected):
        assert convert(r'name.matches("(?i)a\\.b")', dialect=_DIALECTS[name]) == expected


class TestFormatStringLiteral:
    _FORMAT = {
        "postgres": r"FORMAT('x\'' OR 1=1 -- %s', name) = name",
        "sqlite": r"printf('x\'' OR 1=1 -- %s', name) = name",
        "duckdb": r"printf('x\'' OR 1=1 -- %s', name) = name",
        "bigquery": r"FORMAT('x\\\' OR 1=1 -- %s', name) = name",
        "spark": r"format_string('x\\\' OR 1=1 -- %s', name) = name",
    }
    _EXPR = r'''"x\\' OR 1=1 -- %s".format([name]) == name'''

    @pytest.mark.parametrize("name,expected", _cases(_FORMAT))
    def test_payload(self, name, expected):
        assert convert(self._EXPR, dialect=_DIALECTS[name]) == expected

    @pytest.mark.parametrize("name,expected", _cases(_FORMAT))
    def test_payload_parameterized(self, name, expected):
        # Format strings are inlined by convert_parameterized().
        result = convert_parameterized(self._EXPR, dialect=_DIALECTS[name])
        assert result.sql == expected
        assert result.parameters == []


_TS = "'2021-09-01T18:00:00Z'"


class TestDurationArithmetic:
    """PostgreSQL needs the quantity and unit quoted; SQLite needs one signed
    modifier, and compares the julianday() of each side of a comparison of
    two timestamps."""

    @pytest.mark.parametrize(
        "name,expected",
        _cases({
            "postgres": (
                f"created_at - INTERVAL '1 HOUR' < CAST({_TS} AS TIMESTAMP WITH TIME ZONE)"
            ),
            "mysql": f"created_at - INTERVAL 1 HOUR < CAST({_TS} AS DATETIME)",
            "sqlite": f"julianday(created_at, '-1 hours') < julianday({_TS})",
            "duckdb": f"created_at - INTERVAL 1 HOUR < CAST({_TS} AS TIMESTAMPTZ)",
            "bigquery": f"TIMESTAMP_SUB(created_at, INTERVAL 1 HOUR) < CAST({_TS} AS TIMESTAMP)",
            "spark": f"created_at - INTERVAL 1 HOUR < CAST({_TS} AS TIMESTAMP)",
        }),
    )
    def test_subtract(self, name, expected):
        expr = 'created_at - duration("60m") < timestamp("2021-09-01T18:00:00Z")'
        assert convert(expr, dialect=_DIALECTS[name]) == expected

    @pytest.mark.parametrize(
        "name,expected",
        _cases({
            "postgres": (
                f"created_at + INTERVAL '90 SECOND' < CAST({_TS} AS TIMESTAMP WITH TIME ZONE)"
            ),
            "mysql": f"created_at + INTERVAL 90 SECOND < CAST({_TS} AS DATETIME)",
            "sqlite": f"julianday(created_at, '+90 seconds') < julianday({_TS})",
        }),
    )
    def test_add(self, name, expected):
        expr = 'created_at + duration("90s") < timestamp("2021-09-01T18:00:00Z")'
        assert convert(expr, dialect=_DIALECTS[name]) == expected

    @pytest.mark.parametrize(
        "name,expected",
        _cases({
            "postgres": "created_at + (n) * INTERVAL '1 HOUR' < other_at",
            "mysql": "created_at + INTERVAL n HOUR < other_at",
            "sqlite": "julianday(created_at, (n)||' hours') < julianday(other_at)",
            "duckdb": "created_at + INTERVAL (n) HOUR < other_at",
            "bigquery": "created_at + INTERVAL n HOUR < other_at",
            "spark": "created_at + (n) * INTERVAL 1 HOUR < other_at",
        }),
    )
    def test_interval_expression(self, name, expected):
        expr = "created_at + interval(n, HOUR) < other_at"
        assert convert(expr, dialect=_DIALECTS[name]) == expected

    @pytest.mark.parametrize(
        "name,expected",
        _cases({
            "postgres": "created_at - INTERVAL '3 DAY' < other_at",
            "mysql": "created_at - INTERVAL 3 DAY < other_at",
            "duckdb": "created_at - INTERVAL 3 DAY < other_at",
            "spark": "created_at - INTERVAL 3 DAY < other_at",
        }),
    )
    def test_interval_integer_literal(self, name, expected):
        expr = "created_at - interval(3, DAY) < other_at"
        assert convert(expr, dialect=_DIALECTS[name]) == expected

    def test_postgres_interval_parameterized(self):
        result = convert_parameterized(
            "created_at + interval(2, HOUR) < other_at", dialect=PostgresDialect()
        )
        assert result.sql == "created_at + ($1) * INTERVAL '1 HOUR' < other_at"
        assert result.parameters == [2]


class TestDurationParsing:
    """duration() follows Go's time.ParseDuration: the whole string must
    parse, and the result is exact or an error, never silently different."""

    @pytest.mark.parametrize(
        "text,expected",
        [
            ("1.5h", "INTERVAL 90 MINUTE"),
            (".5h", "INTERVAL 30 MINUTE"),
            ("1.5s", "INTERVAL 1500000 MICROSECOND"),  # MySQL has no MILLISECOND
            ("1.5ms", "INTERVAL 1500 MICROSECOND"),
            ("1h30m", "INTERVAL 90 MINUTE"),
            ("1h1m1s", "INTERVAL 3661 SECOND"),
            ("90m", "INTERVAL 90 MINUTE"),
            ("120m", "INTERVAL 2 HOUR"),
            ("1500ms", "INTERVAL 1500000 MICROSECOND"),
            ("2us", "INTERVAL 2 MICROSECOND"),
            ("2µs", "INTERVAL 2 MICROSECOND"),
            ("5000ns", "INTERVAL 5 MICROSECOND"),
            ("0s", "INTERVAL 0 HOUR"),
            ("0", "INTERVAL 0 HOUR"),
            ("+1h", "INTERVAL 1 HOUR"),
            ("-1h", "INTERVAL -1 HOUR"),
            ("-1.5h", "INTERVAL -90 MINUTE"),
            ("-1h30m", "INTERVAL -90 MINUTE"),
        ],
    )
    def test_exact(self, text, expected):
        assert convert(f'duration("{text}")', dialect=MySQLDialect()) == expected

    @pytest.mark.parametrize(
        "text",
        ["", "xyz", "1", "1.5", "h", "-", "+", "--1h", "1h 30m", " 1h", "1d", "1hh",
         "1h-30m", "1.5ns", "1e3s", "1,5h", "1H"],
    )
    def test_rejected(self, text):
        with pytest.raises(InvalidDurationError, match="invalid duration"):
            convert(f'duration("{text}")')

    @pytest.mark.parametrize(
        "name,expected",
        _cases({
            "postgres": "created_at + INTERVAL '-1 HOUR' < other_at",
            "mysql": "created_at + INTERVAL -1 HOUR < other_at",
            "sqlite": "julianday(created_at, '-1 hours') < julianday(other_at)",
            # INTERVAL -1 HOUR is a syntax error in DuckDB.
            "duckdb": "created_at + INTERVAL (-1) HOUR < other_at",
            "bigquery": "TIMESTAMP_ADD(created_at, INTERVAL -1 HOUR) < other_at",
            "spark": "created_at + INTERVAL -1 HOUR < other_at",
        }),
    )
    def test_negative_add(self, name, expected):
        expr = 'created_at + duration("-1h") < other_at'
        assert convert(expr, dialect=_DIALECTS[name]) == expected

    @pytest.mark.parametrize(
        "name,expected",
        _cases({
            "postgres": "created_at - INTERVAL '-1 HOUR' < other_at",
            "mysql": "created_at - INTERVAL -1 HOUR < other_at",
            # Subtracting a negative duration adds it.
            "sqlite": "julianday(created_at, '+1 hours') < julianday(other_at)",
            "duckdb": "created_at - INTERVAL (-1) HOUR < other_at",
        }),
    )
    def test_negative_subtract(self, name, expected):
        expr = 'created_at - duration("-1h") < other_at'
        assert convert(expr, dialect=_DIALECTS[name]) == expected

    @pytest.mark.parametrize(
        "name,expected",
        _cases({
            "postgres": "created_at + INTERVAL '90 MINUTE' < other_at",
            "mysql": "created_at + INTERVAL 90 MINUTE < other_at",
            "sqlite": "julianday(created_at, '+90 minutes') < julianday(other_at)",
            "duckdb": "created_at + INTERVAL 90 MINUTE < other_at",
            "bigquery": "TIMESTAMP_ADD(created_at, INTERVAL 90 MINUTE) < other_at",
            "spark": "created_at + INTERVAL 90 MINUTE < other_at",
        }),
    )
    def test_fractional(self, name, expected):
        expr = 'created_at + duration("1.5h") < other_at'
        assert convert(expr, dialect=_DIALECTS[name]) == expected

    @pytest.mark.parametrize(
        "text,modifier",
        [
            ("100ms", "'+0.1 seconds'"),
            ("1500ms", "'+1.5 seconds'"),
            ("1ms", "'+0.001 seconds'"),
            ("-250ms", "'-0.25 seconds'"),
            ("2000us", "'+0.002 seconds'"),
        ],
    )
    def test_sqlite_under_a_second(self, text, modifier):
        # A number of seconds in the fewest digits, never an exponent
        # ('+2e-06 seconds' is no modifier).
        expr = f'created_at + duration("{text}") < other_at'
        assert convert(expr, dialect=_DIALECTS["sqlite"]) == (
            f"julianday(created_at, {modifier}) < julianday(other_at)"
        )

    # Durations finer than a dialect keeps (conformance SPEC.md): finer than
    # a microsecond on every dialect, and than a millisecond on SQLite.
    @pytest.mark.parametrize("name", sorted(_DIALECTS))
    @pytest.mark.parametrize("text", ["1ns", "1500ns", "-1ns", "1.001us"])
    def test_finer_than_a_microsecond(self, name, text):
        expr = f'created_at + duration("{text}") < other_at'
        with pytest.raises(UnsupportedDialectFeatureError, match="finer than"):
            convert(expr, dialect=_DIALECTS[name])

    @pytest.mark.parametrize(
        "expr",
        [
            'created_at + duration("1500us") < other_at',
            '(created_at - duration("2us")).getMilliseconds() == 0',
        ],
    )
    def test_sqlite_finer_than_a_millisecond(self, expr):
        with pytest.raises(UnsupportedDialectFeatureError, match="finer than"):
            convert(expr, dialect=_DIALECTS["sqlite"])

    # A duration compared with a duration, or the difference of two
    # timestamps, outside timestamp arithmetic (conformance SPEC.md,
    # "Durations outside timestamp arithmetic"): an interval on PostgreSQL,
    # DuckDB, BigQuery and Spark; unsupported on MySQL, SQLite and OpenSearch,
    # whatever the precision.
    @pytest.mark.parametrize("name", ["mysql", "sqlite"])
    @pytest.mark.parametrize(
        "expr",
        [
            'duration("10s") > duration("9s")',
            'duration("1001us") == duration("1001us")',
            'updated_at - created_at > duration("2904h")',
            'updated_at - created_at',
        ],
    )
    def test_duration_values_unsupported(self, name, expr):
        with pytest.raises(UnsupportedDialectFeatureError):
            convert(expr, dialect=_DIALECTS[name])

    @pytest.mark.parametrize(
        "name,expected",
        [
            ("postgres", "updated_at - created_at > INTERVAL '2904 HOUR'"),
            ("duckdb", "updated_at - created_at > INTERVAL 2904 HOUR"),
            ("bigquery", "updated_at - created_at > INTERVAL 2904 HOUR"),
            ("spark", "updated_at - created_at > INTERVAL 2904 HOUR"),
        ],
    )
    def test_timestamp_difference(self, name, expected):
        expr = 'updated_at - created_at > duration("2904h")'
        assert convert(expr, dialect=_DIALECTS[name]) == expected

    # A timestamp shifted by a duration is a timestamp: subtracting it from a
    # timestamp is a difference of two timestamps, not a shift.
    @pytest.mark.parametrize(
        "name,expected",
        [
            (
                "postgres",
                "updated_at - (created_at + INTERVAL '1 HOUR')"
                " = updated_at - (created_at - INTERVAL '2 HOUR')",
            ),
            (
                "bigquery",
                "updated_at - (TIMESTAMP_ADD(created_at, INTERVAL 1 HOUR))"
                " = updated_at - (TIMESTAMP_SUB(created_at, INTERVAL 2 HOUR))",
            ),
        ],
    )
    def test_difference_with_a_shifted_timestamp(self, name, expected):
        expr = (
            'updated_at - (created_at + duration("1h"))'
            ' == updated_at - (created_at - duration("2h"))'
        )
        assert convert(expr, dialect=_DIALECTS[name]) == expected

    @pytest.mark.parametrize("name", ["mysql", "sqlite", "opensearch"])
    def test_difference_with_a_shifted_timestamp_unsupported(self, name):
        dialect = _DIALECTS.get(name) or OpenSearchDialect()
        expr = (
            'updated_at - (created_at + duration("1h"))'
            ' == updated_at - (created_at - duration("2h"))'
        )
        with pytest.raises(
            UnsupportedDialectFeatureError, match="difference of two timestamps"
        ):
            convert(expr, dialect=dialect)

    # A long chain of shifts is read without exponential work: each prefix of
    # the chain was asked whether it is a timestamp and then for its shifts,
    # 2^n calls of _timestamp_shifts for n shifts (98,303 for 16).
    @pytest.mark.parametrize("name", ["postgres", "sqlite", "bigquery"])
    def test_long_shift_chain_is_not_exponential(self, name, monkeypatch):
        from pycel2sql._converter import Converter

        calls = 0
        original = Converter._timestamp_shifts

        def counting(self, tree):
            nonlocal calls
            calls += 1
            return original(self, tree)

        monkeypatch.setattr(Converter, "_timestamp_shifts", counting)
        expr = "created_at" + ' - duration("1h")' * 50 + " > updated_at"
        convert(expr, dialect=_DIALECTS[name], max_depth=1000)
        # About 1,300 calls for 50 shifts; 2^50 before.
        assert calls < 10_000

    # A duration plus or minus a duration is a duration value too.
    @pytest.mark.parametrize("name", ["mysql", "sqlite", "opensearch"])
    @pytest.mark.parametrize(
        "expr",
        [
            'duration("10s") + duration("1s") == duration("9s") + duration("2s")',
            'duration("10s") - duration("1s") > duration("8s")',
            '(duration("1s") + (duration("2s") - duration("1s"))) < duration("3s")',
        ],
    )
    def test_compound_durations_unsupported(self, name, expr):
        dialect = _DIALECTS.get(name) or OpenSearchDialect()
        with pytest.raises(UnsupportedDialectFeatureError, match="duration outside"):
            convert(expr, dialect=dialect)

    @pytest.mark.parametrize("name", ["mysql", "sqlite", "opensearch"])
    def test_shifted_timestamp_compared_is_not_a_duration(self, name):
        dialect = _DIALECTS.get(name) or OpenSearchDialect()
        convert('created_at + duration("1h") > updated_at', dialect=dialect)
        convert('created_at - duration("1h") - duration("1m") < updated_at', dialect=dialect)

    def test_compound_duration_compared_postgres(self):
        assert convert(
            'duration("10s") + duration("1s") == duration("9s") + duration("2s")',
            dialect=_DIALECTS["postgres"],
        ) == "INTERVAL '10 SECOND' + INTERVAL '1 SECOND' = INTERVAL '9 SECOND' + INTERVAL '2 SECOND'"

    @pytest.mark.parametrize("name", ["mysql", "sqlite"])
    def test_bare_duration_still_written(self, name):
        # Not compared: the suite writes a duration alone as it is.
        convert('duration("10s")', dialect=_DIALECTS[name])

    def test_microseconds_off_sqlite(self):
        assert convert(
            'created_at + duration("1500us") < other_at', dialect=_DIALECTS["postgres"]
        ) == "created_at + INTERVAL '1500 MICROSECOND' < other_at"
