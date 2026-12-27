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
    _rewrite_class_escapes_posix,
    convert_re2_to_mysql,
    convert_re2_to_posix,
    convert_re2_to_re2_native,
    has_quantified_alternation,
    mask_regex_literals,
    quote_java_regex,
)
from tests.conformance import suite as cs

SUITE = cs.load_suite()

# The format of a timestamp with a fraction of a second on SQLite.
F = "'%Y-%m-%d %H:%M:%f'"


def _convert(dialect: str, env: str, cel: str) -> str:
    return convert(cel, dialect=cs.DIALECTS[dialect](), **cs.build_options(SUITE, env))


def _convert_parameterized(dialect: str, env: str, cel: str) -> tuple[str, list[object]]:
    result = convert_parameterized(
        cel, dialect=cs.DIALECTS[dialect](), **cs.build_options(SUITE, env)
    )
    return result.sql, result.parameters


class TestPosixRewrite:
    """On PostgreSQL only a class escape outside a bracket expression or an
    escape is rewritten; quoted text is refused (TestQuotedTextAndFlagSpaces)."""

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
            ("(?:ab)+", "(?:ab)+"),
        ],
    )
    def test_rewrite(self, pattern: str, expected: str) -> None:
        assert convert_re2_to_posix(pattern) == (expected, False)

    def test_unclosed_bracket_expression_runs_to_the_end(self) -> None:
        # The rewrite copies it as it stands; the pattern is then refused, as
        # it is not RE2 ("missing closing ]").
        assert _rewrite_class_escapes_posix(r"a[\d") == r"a[\d"
        with pytest.raises(InvalidRegexPatternError):
            convert_re2_to_posix(r"a[\d")

    def test_case_insensitive_flag_is_taken_off(self) -> None:
        assert convert_re2_to_posix(r"(?i)[\d]\d") == (r"[\d][[:digit:]]", True)


class TestNativePassThrough:
    """MySQL, DuckDB and BigQuery take the pattern as written."""

    @pytest.mark.parametrize("pattern", [r"(?:a|b)\d", r"[(?:]", r"\(?:"])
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


REGEX_DIALECTS = ["postgresql", "mysql", "duckdb", "bigquery", "spark", "opensearch"]


class TestGuardReadsBracketExpressionAsOneCharacter:
    """The ReDoS guard reads each bracket expression and escape as one
    ordinary character: a ( ) | or quantifier inside [...] is a member of
    the set, not syntax."""

    @pytest.mark.parametrize("dialect", REGEX_DIALECTS)
    @pytest.mark.parametrize(
        "pattern",
        [
            # Each of these is ([...]+)+b: the ) of the set closed the group.
            r"([)*a]+)+b",
            r"(?:[)*a]+)+b",
            r"([^)]+)+b",
            r"([]a)]+)+b",
            r"([^])a]+)+b",
            r"([[:alpha:])]+)+b",
            r"([\])a]+)+b",
            # A quantified alternation.
            r"(a|[)a])*b",
            r"(a|a)*b",
            # A quantifier that is not right before the ) of the group.
            r"(a+a)+b",
            r"(a*b)*c",
            r"(?:a+b)+",
            r"(a{2}b)+",
        ],
    )
    def test_refused(self, dialect: str, pattern: str) -> None:
        with pytest.raises(InvalidRegexPatternError):
            _convert(dialect, "default", f'name.matches(r"{pattern}")')

    @pytest.mark.parametrize("dialect", REGEX_DIALECTS)
    @pytest.mark.parametrize(
        "pattern",
        [
            r"([+])+",  # a + in a bracket expression is a member
            r"\++",  # one or more literal +
            r"[(?=]x",  # a set of (, ? and =, not a lookahead
            r"[(?:]",  # a set of (, ? and :, not a group
            r"[(?P<]x",  # not a named group
            r"(\+a)+",  # an escaped + is no quantifier
            r"(a|b)?c",  # an optional alternation does not repeat
            r"(abc)+",
            r"a+b+c+",
        ],
    )
    def test_accepted(self, dialect: str, pattern: str) -> None:
        _convert(dialect, "default", f'name.matches(r"{pattern}")')

    # Spark's compile check uses Python's re, which has no \p.
    @pytest.mark.parametrize("dialect", [d for d in REGEX_DIALECTS if d != "spark"])
    def test_braces_of_an_escape_are_no_quantifier(self, dialect: str) -> None:
        _convert(dialect, "default", r'name.matches(r"(\p{L})+")')
        _convert(dialect, "default", r'name.matches(r"(\x{41})+")')

    @pytest.mark.parametrize(
        ("pattern", "masked"),
        [
            (r"([)*a]+)+b", "(x+)+b"),
            (r"([^])a]+)+b", "(x+)+b"),
            (r"([[:alpha:])]+)+b", "(x+)+b"),
            (r"([\])a]+)+b", "(x+)+b"),
            (r"(\p{L})+", "(x)+"),
            (r"([a", "([a"),  # unterminated: left as it stands
        ],
    )
    def test_mask(self, pattern: str, masked: str) -> None:
        assert mask_regex_literals(pattern) == masked


class TestQuantifiedAlternationInNestedGroups:
    """A group that holds an alternation, at its own level or in a group
    nested in it, and repeats without bound (*, +, {n,}, {n,m}) is refused on
    every dialect with regular expressions. An exact {n} and ? are bounded."""

    REFUSED = [
        r"(a|(aa))+b",
        r"((aa)|a)+b",
        r"(x(a|aa))+b",
        r"(a|(?:aa))+b",
        r"(?:a|(?:aa))*b",
        r"(?:(?:aa)|a)+b",
        r"(a|(?:aa)){1,}b",
        r"(a|(aa)){1,}b",
        r"(a|aa){2,}b",
        r"(a|aa){2,5}b",
        r"(a|a)*b",
    ]
    ACCEPTED = [
        r"(?:ab)+",
        r"(abc)+",
        r"a+b+c+",
        r"(a|b){3}",  # a bounded repetition of an alternation
        r"(a|b)?",  # an optional alternation
        r"(?:a|b)c+",  # an alternation that does not repeat
        r"a|b+",  # a | outside every group
        r"((a)(b))+",  # nested groups without an alternation
        r"([|]a)+",  # a | in a bracket expression
        r"(\|a)+",  # an escaped |
    ]
    # A brace that opens no counted repetition is literal text in RE2, and no
    # repetition to this check; TestFlagGroupsAndBraces covers each dialect.
    LITERAL_BRACES = [
        r"(a|b){red,blue}",
        r"(a|b){,3}x",
        r"(a|b){x}",
        r"(a|b){2,x}",
    ]

    @pytest.mark.parametrize("dialect", REGEX_DIALECTS)
    @pytest.mark.parametrize("pattern", REFUSED)
    def test_refused(self, dialect: str, pattern: str) -> None:
        with pytest.raises(InvalidRegexPatternError) as exc:
            _convert(dialect, "default", f'name.matches(r"{pattern}")')
        assert "quantified alternation" in exc.value.internal_details

    @pytest.mark.parametrize("dialect", REGEX_DIALECTS)
    @pytest.mark.parametrize("pattern", ACCEPTED)
    def test_accepted(self, dialect: str, pattern: str) -> None:
        _convert(dialect, "default", f'name.matches(r"{pattern}")')

    @pytest.mark.parametrize("pattern", REFUSED)
    def test_check_refuses(self, pattern: str) -> None:
        assert has_quantified_alternation(mask_regex_literals(pattern))

    @pytest.mark.parametrize("pattern", ACCEPTED + LITERAL_BRACES)
    def test_check_accepts(self, pattern: str) -> None:
        assert not has_quantified_alternation(mask_regex_literals(pattern))


class TestFlagGroupsAndBraces:
    """An inline flag group is allowed only at the start of the pattern: after
    an atom RE2 attaches a following quantifier to the atom, so (a+)(?i)+b is
    (a+)+b. Extended mode (?x) is refused: Java and PostgreSQL ignore the
    space in {1, }, which RE2 reads as literal text. A count with a leading
    zero or a space is read differently by the engines and is refused too.
    Any other brace that opens no count is literal text in RE2 (DuckDB,
    BigQuery) and, before a non-digit, in PostgreSQL, and fails to compile in
    Java (Spark, OpenSearch) and ICU (MySQL), so it is refused there."""

    REFUSED_EVERYWHERE = [
        r"abc(?i)",
        r"(a+)(?i)+b",
        r"(a|aa)(?i)+b",
        r"a(?U)b",
        r"(?x)abc",
        r"(?x)(a+){1, }b",
        r"(?ix)abc",
        r"(?x:a b)",
        r"(a|b){01,2}",
        r"a{01}",
        r"a{1, }",
        r"a{ 1}",
    ]
    ACCEPTED_EVERYWHERE = [r"(?i)abc", r"(?:ab)+", r"a{3}", r"a{0,10}", r"(a|b){3}"]
    # Literal text in RE2 and, before a non-digit, in PostgreSQL's ARE.
    LITERAL_BEFORE_NON_DIGIT = [r"(a{x}b)+", r"(a+){x}", r"(a|b){red,blue}", r"(a|b){,3}x", r"a{"]
    # Literal text in RE2 only: PostgreSQL reads a { before a digit as a bound.
    LITERAL_IN_RE2 = [r"(a|b){2,x}", r"a{2", r"a{1,2,3}"]

    @pytest.mark.parametrize("dialect", REGEX_DIALECTS)
    @pytest.mark.parametrize("pattern", REFUSED_EVERYWHERE)
    def test_refused_everywhere(self, dialect: str, pattern: str) -> None:
        with pytest.raises(InvalidRegexPatternError):
            _convert(dialect, "default", f'name.matches(r"{pattern}")')

    @pytest.mark.parametrize("dialect", REGEX_DIALECTS)
    @pytest.mark.parametrize("pattern", ACCEPTED_EVERYWHERE)
    def test_accepted_everywhere(self, dialect: str, pattern: str) -> None:
        _convert(dialect, "default", f'name.matches(r"{pattern}")')

    @pytest.mark.parametrize("pattern", LITERAL_BEFORE_NON_DIGIT)
    def test_literal_before_non_digit(self, pattern: str) -> None:
        for dialect in ("postgresql", "duckdb", "bigquery"):
            _convert(dialect, "default", f'name.matches(r"{pattern}")')
        for dialect in ("mysql", "spark", "opensearch"):
            with pytest.raises(InvalidRegexPatternError):
                _convert(dialect, "default", f'name.matches(r"{pattern}")')

    @pytest.mark.parametrize("pattern", LITERAL_IN_RE2)
    def test_literal_in_re2_only(self, pattern: str) -> None:
        for dialect in ("duckdb", "bigquery"):
            _convert(dialect, "default", f'name.matches(r"{pattern}")')
        for dialect in ("postgresql", "mysql", "spark", "opensearch"):
            with pytest.raises(InvalidRegexPatternError):
                _convert(dialect, "default", f'name.matches(r"{pattern}")')

    @pytest.mark.parametrize(
        ("pattern", "detail"),
        [
            (r"(a|b){01,2}", "leading zero"),
            (r"a{1, }", "leading zero"),
            (r"(?x)(a+){1, }b", "extended mode"),
            (r"(a+)(?i)+b", "only at the start"),
            (r"a(?U)b", "only at the start"),
        ],
    )
    def test_reason(self, pattern: str, detail: str) -> None:
        for convert_fn in (convert_re2_to_re2_native, convert_re2_to_posix, convert_re2_to_mysql):
            with pytest.raises(InvalidRegexPatternError) as exc:
                convert_fn(pattern)
            assert detail in exc.value.internal_details

    def test_escaped_or_bracketed_brace_is_literal_everywhere(self) -> None:
        for dialect in REGEX_DIALECTS:
            _convert(dialect, "default", r'name.matches(r"a\{01,2}")')
            _convert(dialect, "default", r'name.matches(r"a[{]x}")')


class TestQuotedTextAndFlagSpaces:
    """Quoted text, \\Q...\\E, is refused, empty or not: read as one
    character, an empty quote hid the quantifier on the group before it, so
    (a+)\\Q\\E+b, which is (a+)+b, passed. A flag group with white space in
    it is refused too: Java skips the space once x is on, so (?x )(a+) +b is
    (a+)+b on Spark and OpenSearch."""

    QUOTED = [
        r"(a+)\Q\E+b",
        r"(a|aa)\Q\E+b",
        r"a\Qb\Ec",
        r"\Q[\E(a+)+]",
        r"\Q\d(?:\E\d",
        r"\Q(a+)+",
        r"[\Q]\E]",
    ]
    FLAG_SPACES = [
        r"(?x )(a+) +b",
        r"(?x :(a+) +b)",
        r"(?ix)a",
        r"(? i)a",
        r"(?i x)a",
        r"(?i :a)",
        "(?i\t)a",
    ]

    @pytest.mark.parametrize("dialect", REGEX_DIALECTS)
    @pytest.mark.parametrize("pattern", QUOTED + FLAG_SPACES)
    def test_refused(self, dialect: str, pattern: str) -> None:
        with pytest.raises(InvalidRegexPatternError):
            _convert(dialect, "default", f'name.matches(r"{pattern}")')

    @pytest.mark.parametrize("pattern", QUOTED)
    def test_quoted_text_reason(self, pattern: str) -> None:
        for convert_fn in (convert_re2_to_re2_native, convert_re2_to_posix, convert_re2_to_mysql):
            with pytest.raises(InvalidRegexPatternError) as exc:
                convert_fn(pattern)
            assert "quoted text" in exc.value.internal_details

    @pytest.mark.parametrize(
        ("pattern", "detail"),
        [
            (r"(?x )(a+) +b", "extended mode"),
            (r"(?x :(a+) +b)", "extended mode"),
            (r"(?i x)a", "extended mode"),
            (r"(? i)a", "white space"),
            (r"(?i :a)", "white space"),
        ],
    )
    def test_flag_space_reason(self, pattern: str, detail: str) -> None:
        for convert_fn in (convert_re2_to_re2_native, convert_re2_to_posix, convert_re2_to_mysql):
            with pytest.raises(InvalidRegexPatternError) as exc:
                convert_fn(pattern)
            assert detail in exc.value.internal_details

    @pytest.mark.parametrize("dialect", REGEX_DIALECTS)
    @pytest.mark.parametrize("pattern", [r"\\Q", r"(?:a b)", r"(?i)abc", r"(?:ab)+"])
    def test_accepted(self, dialect: str, pattern: str) -> None:
        _convert(dialect, "default", f'name.matches(r"{pattern}")')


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
        accessor = f'timestamp("{literal}").getHours() == 10'
        assert _convert("mysql", "default", cel) == (
            f"created_at = CAST('{literal}' AS {mysql})"
        )
        if sqlite is None:
            for expr in (cel, accessor):
                with pytest.raises(UnsupportedDialectFeatureError):
                    _convert("sqlite", "default", expr)
            return
        # In a comparison of two timestamps SQLite compares julianday() of
        # the literal as it is written (SPEC.md, "Timestamp comparisons on
        # SQLite"); elsewhere the literal keeps its form.
        assert _convert("sqlite", "default", cel) == (
            f"julianday(created_at) = julianday('{literal}')"
        )
        form = (
            f"datetime('{literal}')"
            if sqlite == "datetime"
            else f"strftime('%Y-%m-%d %H:%M:%f', '{literal}')"
        )
        assert _convert("sqlite", "default", accessor) == (
            f"CAST(strftime('%H', {form}) AS INTEGER) = 10"
        )

    def test_parameterized_binds_the_literal(self) -> None:
        cel = 'created_at == timestamp("2024-03-08T15:25:07.123Z")'
        assert _convert_parameterized("mysql", "default", cel) == (
            "created_at = CAST(? AS DATETIME(6))",
            ["2024-03-08T15:25:07.123Z"],
        )
        assert _convert_parameterized("sqlite", "default", cel) == (
            "julianday(created_at) = julianday(?)",
            ["2024-03-08T15:25:07.123Z"],
        )

    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            ("updated_at < created_at", "julianday(updated_at) < julianday(created_at)"),
            (
                'timestamp("2024-03-08T15:25:07.500Z") + duration("1s") '
                '== timestamp("2024-03-08T15:25:08.500Z")',
                "julianday('2024-03-08T15:25:07.500Z', '+1 seconds') "
                "= julianday('2024-03-08T15:25:08.500Z')",
            ),
            # The durations of a chain are modifiers of one julianday().
            (
                'created_at < timestamp("2024-01-01T00:19:59.600Z") - duration("1h") '
                '- duration("-1h")',
                "julianday(created_at) < "
                "julianday('2024-01-01T00:19:59.600Z', '-1 hours', '+1 hours')",
            ),
            (
                'created_at < timestamp("2023-12-31T00:20:00.600Z") - interval(1, DAY)',
                "julianday(created_at) < julianday('2023-12-31T00:20:00.600Z', '-'||1||' days')",
            ),
            (
                'timestamp("2024-03-08T15:25:07.500Z") - interval(age, SECOND) > created_at',
                "julianday('2024-03-08T15:25:07.500Z', -(age)||' seconds') "
                "> julianday(created_at)",
            ),
            # A duration on the left of + is a modifier too.
            (
                'duration("1h") + created_at > updated_at - duration("2ms")',
                "julianday(created_at, '+1 hours') > julianday(updated_at, '-0.002 seconds')",
            ),
            # timestamp(x) of a string that is not a literal is julianday(x):
            # julianday(datetime(x)) would drop a fraction of a second.
            (
                'timestamp(name) + duration("1s") > created_at',
                "julianday(name, '+1 seconds') > julianday(created_at)",
            ),
            # The null-safe forms apply to the two julianday() values.
            (
                "created_at != updated_at",
                "julianday(created_at) IS NOT julianday(updated_at)",
            ),
            (
                "[created_at].exists(t, t > created_at)",
                "EXISTS (SELECT 1 FROM json_each(json_array(created_at)) AS t "
                "WHERE julianday(t.value) > julianday(created_at))",
            ),
        ],
    )
    def test_sqlite_compares_julian_days(self, cel: str, expected: str) -> None:
        assert _convert("sqlite", "default", cel) == expected

    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            # Outside a comparison, arithmetic on a literal with a fraction
            # keeps it on SQLite, where datetime() would drop it.
            (
                '(timestamp("2024-03-08T15:25:07.500Z") + duration("1s")).getMilliseconds() '
                "== 500",
                f"CAST(substr(strftime('%f', strftime({F}, strftime({F}, "
                "'2024-03-08T15:25:07.500Z'), '+1 seconds')), 4) AS INTEGER) = 500",
            ),
            # A duration of milliseconds ('+0.5 seconds') or an interval whose
            # quantity may have a fraction can land on a whole second, which
            # strftime writes as .000: the .000 is taken off.
            (
                '(timestamp("2024-03-08T15:25:07.500Z") + duration("500ms")).getSeconds() == 8',
                f"CAST(strftime('%S', replace(strftime({F}, strftime({F}, "
                "'2024-03-08T15:25:07.500Z'), '+0.5 seconds'), '.000', '')) AS INTEGER) = 8",
            ),
            (
                'timestamp("2024-03-08T15:25:07.500Z") + duration("500ms") + duration("1s")',
                f"replace(strftime({F}, replace(strftime({F}, strftime({F}, "
                "'2024-03-08T15:25:07.500Z'), '+0.5 seconds'), '.000', ''), '+1 seconds'), "
                "'.000', '')",
            ),
            # Arithmetic on anything else keeps datetime() (SPEC.md,
            # "Intervals").
            (
                '(created_at + duration("1s")).getHours() == 3',
                "CAST(strftime('%H', datetime(created_at, '+1 seconds')) AS INTEGER) = 3",
            ),
        ],
    )
    def test_sqlite_arithmetic_keeps_the_fraction(self, cel: str, expected: str) -> None:
        assert _convert("sqlite", "default", cel) == expected

    def test_sqlite_arithmetic_parameterized(self) -> None:
        cel = (
            'timestamp("2024-03-08T15:25:07.500Z") + duration("1s") '
            '== timestamp("2024-03-08T15:25:08.500Z")'
        )
        assert _convert_parameterized("sqlite", "default", cel) == (
            "julianday(?, '+1 seconds') = julianday(?)",
            ["2024-03-08T15:25:07.500Z", "2024-03-08T15:25:08.500Z"],
        )
        cel = 'created_at < timestamp("2023-12-31T00:20:00.600Z") + interval(1, DAY)'
        assert _convert_parameterized("sqlite", "default", cel) == (
            "julianday(created_at) < julianday(?, (?)||' days')",
            ["2023-12-31T00:20:00.600Z", 1],
        )
        # Outside a comparison a bound interval quantity may have a fraction.
        cel = '(timestamp("2023-12-31T00:20:00.600Z") + interval(1, DAY)).getHours() == 0'
        assert _convert_parameterized("sqlite", "default", cel) == (
            f"CAST(strftime('%H', replace(strftime({F}, strftime({F}, ?), (?)||' days'), "
            "'.000', '')) AS INTEGER) = ?",
            ["2023-12-31T00:20:00.600Z", 1, 0],
        )

    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            # Outside a comparison, arithmetic by a duration with a fraction
            # of a second keeps the fraction on SQLite, where datetime()
            # would add it and drop it (SPEC.md, "Durations").
            (
                '(timestamp("2024-03-08T15:25:07Z") + duration("100ms")).getMilliseconds() '
                "== 100",
                f"CAST(substr(strftime('%f', strftime({F}, "
                "datetime('2024-03-08T15:25:07Z'), '+0.1 seconds')), 4) AS INTEGER) = 100",
            ),
            (
                '(created_at - duration("1500ms")).getMilliseconds() == 500',
                f"CAST(substr(strftime('%f', strftime({F}, created_at, '-1.5 seconds')), 4) "
                "AS INTEGER) = 500",
            ),
            (
                '(created_at - duration("-250ms") + duration("1h")).getHours() == 1',
                f"CAST(strftime('%H', strftime({F}, strftime({F}, created_at, "
                "'+0.25 seconds'), '+1 hours')) AS INTEGER) = 1",
            ),
            # A whole duration keeps datetime() on a column (SPEC.md,
            # "Intervals").
            (
                '(created_at + duration("1h")).getMilliseconds() == 0',
                "CAST(substr(strftime('%f', datetime(created_at, '+1 hours')), 4) "
                "AS INTEGER) = 0",
            ),
            # In a comparison the julianday() form is unchanged.
            (
                'created_at + duration("100ms") > updated_at',
                "julianday(created_at, '+0.1 seconds') > julianday(updated_at)",
            ),
        ],
    )
    def test_sqlite_subsecond_arithmetic_keeps_the_fraction(
        self, cel: str, expected: str
    ) -> None:
        assert _convert("sqlite", "default", cel) == expected

    def test_sqlite_subsecond_arithmetic_parameterized(self) -> None:
        cel = '(timestamp("2024-03-08T15:25:07Z") + duration("100ms")).getMilliseconds() == 100'
        assert _convert_parameterized("sqlite", "default", cel) == (
            f"CAST(substr(strftime('%f', strftime({F}, datetime(?), '+0.1 seconds')), 4) "
            "AS INTEGER) = ?",
            ["2024-03-08T15:25:07Z", 100],
        )

    def test_not_a_literal_keeps_its_form(self) -> None:
        cel = "created_at == timestamp(name)"
        assert _convert("mysql", "default", cel) == "created_at = CAST(name AS DATETIME)"
        assert _convert("sqlite", "default", cel) == (
            "julianday(created_at) = julianday(name)"
        )
        # Outside a comparison it keeps datetime(x).
        assert _convert("sqlite", "default", "timestamp(name).getHours() == 8") == (
            "CAST(strftime('%H', datetime(name)) AS INTEGER) = 8"
        )
        assert _convert_parameterized(
            "sqlite", "default", 'timestamp(name) == timestamp("2024-05-01T08:00:07.100Z")'
        ) == ("julianday(name) = julianday(?)", ["2024-05-01T08:00:07.100Z"])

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
