"""The RE2 syntax check (``_re2.re2_syntax_error``, conformance SPEC.md,
"Regular expression safety", rule 9) and the bracket-expression rule for
ICU and Java (rule 8).

Each pattern below was checked against Go's regexp/syntax (Go 1.27,
``syntax.Parse(p, syntax.Perl)``), which the check ports; so were some
900,000 random and generated patterns, with no disagreement.
"""

from __future__ import annotations

import pytest

from pycel2sql import convert
from pycel2sql._errors import InvalidRegexPatternError
from pycel2sql._re2 import re2_syntax_error
from pycel2sql._utils import check_regex_bracket_sets
from pycel2sql.dialect import get_dialect

REGEX_DIALECTS = ("postgresql", "mysql", "duckdb", "bigquery", "spark", "opensearch")

# Patterns Go's regexp/syntax compiles.
RE2 = [
    r"abc",
    r"(?i)abc",
    r"(?:ab)+",
    r"(?P<n>a)",
    r"(?<n>a)",
    r"(?)a",
    r"(?i-s:a)",
    r"a*?b+?c??",
    r"a{2}b{2,}c{2,5}?",
    r"a{,2}",  # not a count: a literal {
    r"a{1000}",
    r"\d\D\s\S\w\W\b\B\A\z",
    r"\pL\p{Greek}\p{greek}\p{Old_Italic}\p{^L}\PL\p{Letter}\p{Any}",
    r"[a-z]",
    r"[]a]",
    r"[^]a]",
    r"[a-]",
    r"[-a]",
    r"[[:alpha:][:^digit:]]",
    r"[a[b]",  # a [ in a bracket expression is a member
    r"[\d\pL\x41-\x{5A}]",
    r"\x41\x{1F600}\101\0\12",  # \12 is an octal escape in RE2
    r"\.\_\-\[\]\{\}",
    r"\a\f\n\r\t\v",
    r"\Q(+\E",
    r"^*",
    r"()*",
    r"a|",
    r"|a",
]

# Patterns it does not, with the reason.
NOT_RE2 = [
    (r"(a)\1", "invalid escape"),  # a backreference
    (r"\8", "invalid escape"),
    (r"\k<n>", "invalid escape"),
    (r"\Z", "invalid escape"),
    (r"\G", "invalid escape"),
    (r"\C", "invalid escape"),
    (r"\e", "invalid escape"),
    (r"\é", "invalid escape"),
    (r"\x4", "invalid escape"),
    (r"\x{}", "invalid escape"),
    (r"\x{110000}", "invalid escape"),
    (r"a\\" + "\\", "trailing backslash"),
    (r"(?=a)", "Perl syntax"),
    (r"(?!a)", "Perl syntax"),
    (r"(?<=a)b", "named capture"),
    (r"(?<!a)b", "named capture"),
    (r"(?>a)", "Perl syntax"),
    (r"(?(1)a|b)", "Perl syntax"),
    (r"(?#c)", "Perl syntax"),
    (r"(?x)a", "Perl syntax"),
    (r"(?i-)a", "Perl syntax"),
    (r"(?P<>a)", "named capture"),
    (r"(?P<n-1>a)", "named capture"),
    (r"(?P=n)", "Perl syntax"),
    (r"a++", "nested repetition"),
    (r"a*+", "nested repetition"),
    (r"a**", "nested repetition"),
    (r"a{2}{3}", "nested repetition"),
    (r"*a", "missing argument"),
    (r"(*a)", "missing argument"),
    (r"a|*", "missing argument"),
    (r"(?i)*", "missing argument"),
    (r"a{1001}", "invalid repeat count"),
    (r"a{3,2}", "invalid repeat count"),
    (r"(a{30}){40}", "invalid repeat count"),
    (r"([a[b]c)]+)+b", "unexpected )"),
    (r"a)", "unexpected )"),
    (r"(a", "missing closing )"),
    (r"[a", "missing closing ]"),
    (r"[]", "missing closing ]"),
    (r"[z-a]", "character class range"),
    (r"[a-\d]", "invalid escape"),
    (r"[[:foo:]]", "character class range"),
    (r"[[:a]b:]", "character class range"),
    (r"\p{Foo}", "character class range"),
    (r"\p{Greek", "character class range"),
    (r"\p", "character class range"),
]


@pytest.mark.parametrize("pattern", RE2)
def test_re2(pattern: str) -> None:
    assert re2_syntax_error(pattern) is None


@pytest.mark.parametrize(("pattern", "reason"), NOT_RE2)
def test_not_re2(pattern: str, reason: str) -> None:
    error = re2_syntax_error(pattern)
    assert error is not None
    assert reason in error


@pytest.mark.parametrize("dialect", REGEX_DIALECTS)
@pytest.mark.parametrize(
    "pattern",
    [
        r"(a)\1",
        r"\12",  # octal in RE2, a backreference in PostgreSQL, ICU and Java
        r"[\1]",
        r"([a[b]c)]+)+b",
        r"(a",
        r"a++",
        r"(?>a)",
        r"a{1001}",
        r"\p{Foo}",
        r"[z-a]",
    ],
)
def test_refused_on_every_dialect(dialect: str, pattern: str) -> None:
    with pytest.raises(InvalidRegexPatternError):
        convert(f'name.matches(r"{pattern}")', dialect=get_dialect(dialect))


@pytest.mark.parametrize("dialect", REGEX_DIALECTS)
@pytest.mark.parametrize("pattern", [r"\\1", r"[\\1]", r"a{2}b", r"^[\[(]", r"a&&b"])
def test_accepted_on_every_dialect(dialect: str, pattern: str) -> None:
    convert(f'name.matches(r"{pattern}")', dialect=get_dialect(dialect))


class TestBracketSets:
    """Rule 8: on MySQL, Spark and OpenSearch a [ inside a bracket expression
    (a POSIX class included) and && are refused; RE2 and PostgreSQL's ARE read
    them as members."""

    REFUSED = [r"^[[(]", r"[[:alpha:]]", r"[a&&b]", r"[^a[]", r"[]a[]", r"[a\]&&b]", r"[a["]
    ACCEPTED = [r"^[\[(]", r"[\[\]]", r"[a&b]", r"[&]&", r"[]a]", r"a&&b", r"\[[a]", r"[a\&&b]"]

    @pytest.mark.parametrize("pattern", REFUSED)
    def test_refused(self, pattern: str) -> None:
        with pytest.raises(InvalidRegexPatternError):
            check_regex_bracket_sets(pattern)
        for dialect in ("mysql", "spark", "opensearch"):
            with pytest.raises(InvalidRegexPatternError):
                convert(f'name.matches(r"{pattern}")', dialect=get_dialect(dialect))

    @pytest.mark.parametrize("pattern", ACCEPTED)
    def test_accepted(self, pattern: str) -> None:
        check_regex_bracket_sets(pattern)

    @pytest.mark.parametrize("pattern", [r"^[[(]", r"[[:alpha:]]", r"[a&&b]"])
    def test_accepted_where_the_engine_reads_a_set(self, pattern: str) -> None:
        for dialect in ("postgresql", "duckdb", "bigquery"):
            convert(f'name.matches(r"{pattern}")', dialect=get_dialect(dialect))
