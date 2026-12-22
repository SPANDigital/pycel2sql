"""Regex rewriting, the split delimiter on Spark, timestamp literals and has()
on BigQuery and Spark, in forms the conformance suite (v0.17.0, SPEC.md
"Rewriting regular expressions", "Splitting a string", "Timestamp literals",
"has() on BigQuery and Spark") has no case for.
tests/integration/test_regex_timestamp_literals.py executes some of them.
"""

from __future__ import annotations

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import InvalidRegexPatternError, UnsupportedDialectFeatureError
from pycel2sql._utils import (
    convert_re2_to_mysql,
    convert_re2_to_posix,
    convert_re2_to_re2_native,
    quote_java_regex,
)
from tests.conformance import suite as cs

SUITE = cs.load_suite()


def _convert(dialect: str, env: str, cel: str) -> str:
    return convert(cel, dialect=cs.DIALECTS[dialect](), **cs.build_options(SUITE, env))


def _convert_parameterized(dialect: str, env: str, cel: str) -> tuple[str, list[object]]:
    result = convert_parameterized(
        cel, dialect=cs.DIALECTS[dialect](), **cs.build_options(SUITE, env)
    )
    return result.sql, result.parameters


class TestPosixRewrite:
    """On PostgreSQL only a class escape outside a bracket expression, an
    escape and quoted text is rewritten."""

    @pytest.mark.parametrize(
        ("pattern", "expected"),
        [
            (r"\d+", "[[:digit:]]+"),
            (r"\D\W\S\B", "[^[:digit:]][^[:alnum:]_][^[:space:]]\\Y"),
            (r"\bword\b", r"\yword\y"),
            # An escaped backslash and then d.
            (r"\\d", r"\\d"),
            (r"\(?:", r"\(?:"),
            # Bracket expressions are copied, a ] first or after ^ included.
            (r"[\d-]", r"[\d-]"),
            (r"[]\d]+", r"[]\d]+"),
            (r"[^]\d]\d", r"[^]\d][[:digit:]]"),
            (r"[[:alpha:]\d]\d", r"[[:alpha:]\d][[:digit:]]"),
            (r"[(?:]\s", r"[(?:][[:space:]]"),
            # Quoted text, to \E or the end of the pattern.
            (r"\Q\d(?:\E\d", r"\Q\d(?:\E[[:digit:]]"),
            (r"\Q\d", r"\Q\d"),
            # An unclosed bracket expression runs to the end.
            (r"a[\d", r"a[\d"),
            ("(?:ab)+", "(?:ab)+"),
        ],
    )
    def test_rewrite(self, pattern: str, expected: str) -> None:
        assert convert_re2_to_posix(pattern) == (expected, False)

    def test_case_insensitive_flag_is_taken_off(self) -> None:
        assert convert_re2_to_posix(r"(?i)[\d]\d") == (r"[\d][[:digit:]]", True)


class TestNativePassThrough:
    """MySQL, DuckDB and BigQuery take the pattern as written."""

    @pytest.mark.parametrize("pattern", [r"(?:a|b)\d", r"[(?:]", r"\(?:", r"\Q(?:\E"])
    def test_unchanged(self, pattern: str) -> None:
        assert convert_re2_to_mysql(pattern) == (pattern, False)
        assert convert_re2_to_re2_native(pattern) == (pattern, False)


class TestNestedQuantifier:
    """The ? of (?: and (?i) opens a group and is not a quantifier."""

    @pytest.mark.parametrize(
        "dialect", ["postgresql", "mysql", "duckdb", "bigquery", "spark", "opensearch"]
    )
    @pytest.mark.parametrize("pattern", ["(?:ab)+", "(?:ab)*c", "(?i)(?:ab)+"])
    def test_group_converts(self, dialect: str, pattern: str) -> None:
        _convert(dialect, "default", f'name.matches("{pattern}")')

    @pytest.mark.parametrize(
        "dialect", ["postgresql", "mysql", "duckdb", "bigquery", "spark", "opensearch"]
    )
    @pytest.mark.parametrize("pattern", ["(?:a*)*", "(?:a+)?"])
    def test_quantified_group_with_quantifier_is_refused(
        self, dialect: str, pattern: str
    ) -> None:
        with pytest.raises(InvalidRegexPatternError):
            _convert(dialect, "default", f'name.matches("{pattern}")')


class TestSparkSplitDelimiter:
    """Spark's split takes a Java regular expression."""

    def test_every_metacharacter_is_escaped(self) -> None:
        assert quote_java_regex("\\^$.|?*+()[]{}a-,") == (
            "\\\\\\^\\$\\.\\|\\?\\*\\+\\(\\)\\[\\]\\{\\}a-,"
        )

    def test_with_limit(self) -> None:
        assert _convert("spark", "default", 'name.split("|", 2).size() == 2') == (
            "size(split(name, '\\\\|', 2)) = 2"
        )
        sql, params = _convert_parameterized("spark", "default", 'name.split("|", 2).size() == 2')
        assert sql == "size(split(name, ?, 2)) = ?"
        assert params == ["\\|", 2]

    def test_raw_string_delimiter(self) -> None:
        assert _convert("spark", "default", 'name.split(r"a.b").size() == 1') == (
            "size(split(name, 'a\\\\.b')) = 1"
        )

    def test_not_literal_with_limit_fails(self) -> None:
        with pytest.raises(UnsupportedDialectFeatureError):
            _convert("spark", "default", "name.split(pattern, 3).size() == 2")

    def test_not_literal_unwritten_delimiter_converts(self) -> None:
        # A limit of 0 or 1 does not write the delimiter.
        assert _convert("spark", "default", "name.split(pattern, 1).size() == 1") == (
            "size(CASE WHEN name IS NOT NULL THEN array(name) END) = 1"
        )

    @pytest.mark.parametrize("dialect", ["postgresql", "duckdb", "bigquery"])
    def test_other_dialects_take_the_delimiter_as_text(self, dialect: str) -> None:
        sql = _convert(dialect, "default", 'name.split(".").size() == 2')
        assert "'.'" in sql
        assert "\\." not in sql


class TestTimestampLiterals:
    @pytest.mark.parametrize(
        ("literal", "mysql", "sqlite"),
        [
            ("2024-01-01T10:00:00Z", "DATETIME", "datetime"),
            ("2024-01-01T10:00:00.000000Z", "DATETIME", "datetime"),
            ("2024-01-01T10:00:00.1Z", "DATETIME(6)", "strftime"),
            ("2024-01-01T10:00:00.120000Z", "DATETIME(6)", "strftime"),
            ("2024-01-01T10:00:00.123+02:00", "DATETIME(6)", "strftime"),
            ("2024-01-01T10:00:00.123456Z", "DATETIME(6)", None),
        ],
    )
    def test_form_depends_on_the_fraction(
        self, literal: str, mysql: str, sqlite: str | None
    ) -> None:
        cel = f'created_at == timestamp("{literal}")'
        assert _convert("mysql", "default", cel) == (
            f"created_at = CAST('{literal}' AS {mysql})"
        )
        if sqlite is None:
            with pytest.raises(UnsupportedDialectFeatureError):
                _convert("sqlite", "default", cel)
        elif sqlite == "datetime":
            assert _convert("sqlite", "default", cel) == f"created_at = datetime('{literal}')"
        else:
            assert _convert("sqlite", "default", cel) == (
                f"created_at = strftime('%Y-%m-%d %H:%M:%f', '{literal}')"
            )

    def test_parameterized_binds_the_literal(self) -> None:
        cel = 'created_at == timestamp("2024-03-08T15:25:07.123Z")'
        assert _convert_parameterized("mysql", "default", cel) == (
            "created_at = CAST(? AS DATETIME(6))",
            ["2024-03-08T15:25:07.123Z"],
        )
        assert _convert_parameterized("sqlite", "default", cel) == (
            "created_at = strftime('%Y-%m-%d %H:%M:%f', ?)",
            ["2024-03-08T15:25:07.123Z"],
        )

    def test_not_a_literal_keeps_its_form(self) -> None:
        cel = "created_at == timestamp(name)"
        assert _convert("mysql", "default", cel) == "created_at = CAST(name AS DATETIME)"
        assert _convert("sqlite", "default", cel) == "created_at = datetime(name)"

    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            ("postgresql", "CAST('2024-01-01T10:00:00.123456Z' AS TIMESTAMP WITH TIME ZONE)"),
            ("duckdb", "CAST('2024-01-01T10:00:00.123456Z' AS TIMESTAMPTZ)"),
            ("bigquery", "CAST('2024-01-01T10:00:00.123456Z' AS TIMESTAMP)"),
        ],
    )
    def test_other_dialects_unchanged(self, dialect: str, expected: str) -> None:
        cel = 'created_at == timestamp("2024-01-01T10:00:00.123456Z")'
        assert _convert(dialect, "default", cel) == f"created_at = {expected}"


class TestHasLongPath:
    """has() of a path of three keys tests the last key in its parent."""

    def test_bigquery(self) -> None:
        assert _convert("bigquery", "product", "has(product.metadata.specs.a.b)") == (
            "JSON_QUERY(product.metadata, '$.specs.a.b') IS NOT NULL"
        )

    def test_spark(self) -> None:
        assert _convert("spark", "product", "has(product.metadata.specs.a.b)") == (
            "array_contains(json_object_keys("
            "get_json_object(product.metadata, '$.specs.a')), 'b')"
        )
