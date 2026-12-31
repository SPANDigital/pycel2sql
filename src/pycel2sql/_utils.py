"""Validation helpers, escaping, and regex conversion utilities."""

from __future__ import annotations

import math
import re
from decimal import Decimal

from pycel2sql import _reserved_words
from pycel2sql._errors import (
    InvalidFieldNameError,
    InvalidRegexPatternError,
    UnsupportedExpressionError,
)
from pycel2sql._re2 import re2_syntax_error

MAX_POSTGRESQL_IDENTIFIER_LENGTH = 63

FIELD_NAME_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")

# Words a JSON key may not be, kept as they were before the suite published
# its lists (conformance SPEC.md v0.30.0, appendix "Reserved words"). A JSON
# key is not a field name: it is written inside a string or a path, and the
# appendix does not cover it ("JSON keys", a future topic of the suite). The
# reserved words of field names and iteration variables are the dialects'
# lists in ``pycel2sql._reserved_words``.
JSON_KEY_RESERVED_WORDS: frozenset[str] = frozenset({
    "all", "alter", "and", "any", "array", "as", "asc", "between",
    "by", "case", "cast", "check", "column", "constraint", "create",
    "cross", "current", "current_date", "current_time", "current_timestamp",
    "current_user", "default", "delete", "desc", "distinct", "drop",
    "else", "end", "except", "exists", "false", "for", "foreign",
    "from", "full", "grant", "group", "having", "in", "index", "inner",
    "insert", "intersect", "into", "is", "join", "left", "like", "limit",
    "not", "null", "offset", "on", "or", "order", "outer", "primary",
    "references", "right", "select", "session_user", "set", "some",
    "table", "then", "to", "true", "union", "unique", "update", "user",
    "using", "values", "when", "where", "with",
})

# RE2 -> POSIX regex conversion limits
MAX_REGEX_LENGTH = 500
MAX_REGEX_GROUPS = 20
MAX_REGEX_NESTING = 10


def validate_field_name(
    name: str,
    *,
    reserved: frozenset[str] = _reserved_words.POSTGRESQL,
    keyword_label: str = "PostgreSQL",
) -> None:
    """Validate a SQL field/identifier name: not empty, at most 63
    characters, a plain name, and not on ``reserved`` (by default
    PostgreSQL's list, conformance SPEC.md, appendix "Reserved words")."""
    if not name:
        raise InvalidFieldNameError(
            "field name cannot be empty",
            "empty field name provided",
        )
    if len(name) > MAX_POSTGRESQL_IDENTIFIER_LENGTH:
        raise InvalidFieldNameError(
            "field name too long",
            f"field name '{name}' exceeds {MAX_POSTGRESQL_IDENTIFIER_LENGTH} characters",
        )
    if not FIELD_NAME_RE.match(name):
        raise InvalidFieldNameError(
            "invalid field name format",
            f"field name '{name}' contains invalid characters",
        )
    if name.lower() in reserved:
        raise InvalidFieldNameError(
            "field name is a reserved SQL keyword",
            f"field name '{name}' is a reserved {keyword_label} keyword",
        )


def validate_json_key(name: str) -> None:
    """Validate a key of a JSON value or of a map read by a string index
    (``m["key"]``), by the rules it has had since before the suite published
    its reserved-word lists: the field-name rules with
    ``JSON_KEY_RESERVED_WORDS``. Where the key is then written as a column
    (``m.key``), the dialect's field-name rules apply to it as well."""
    validate_field_name(name, reserved=JSON_KEY_RESERVED_WORDS, keyword_label="SQL")


def validate_sql_field_name(
    name: str,
    *,
    reserved: frozenset[str],
    keyword_label: str,
    max_length: int = 0,
) -> None:
    """Validate a field/identifier name against one dialect's rules.

    ``reserved`` is the dialect's reserved-keyword set, ``keyword_label`` names
    the dialect in the (internal) error detail, and ``max_length`` (0 = no limit)
    caps the identifier length. Shared by the dialects whose validation differs
    only in those three parameters (DuckDB, BigQuery, MySQL, SQLite).
    """
    if not name:
        raise InvalidFieldNameError(
            "field name cannot be empty",
            "empty field name provided",
        )
    if max_length and len(name) > max_length:
        raise InvalidFieldNameError(
            "field name too long",
            f"field name '{name}' exceeds {max_length} characters",
        )
    if not FIELD_NAME_RE.match(name):
        raise InvalidFieldNameError(
            "invalid field name format",
            f"field name '{name}' contains invalid characters",
        )
    if name.lower() in reserved:
        raise InvalidFieldNameError(
            "field name is a reserved SQL keyword",
            f"field name '{name}' is a reserved {keyword_label} keyword",
        )


def escape_like_pattern(pattern: str) -> str:
    """Escape the characters that are special inside a LIKE pattern: ``\\ % _``.

    Returns the pattern's value, not SQL text. Quoting it as a string literal
    is the dialect's job (``Dialect.write_string_literal``), because the rules
    for quotes and backslashes inside a literal differ between databases.
    """
    result = pattern.replace("\\", "\\\\")
    result = result.replace("%", "\\%")
    result = result.replace("_", "\\_")
    return result


def escape_json_field_name(field_name: str) -> str:
    """Escape a JSON field name for SQL."""
    return field_name.replace("'", "''")


def escape_string_literal(value: str) -> str:
    """Escape a string for use as a SQL string literal."""
    return value.replace("'", "''")


def format_double(value: float) -> str:
    """The SQL text of a finite double literal (conformance SPEC.md, "Double literals").

    The digits are the shortest that read back as the same double (Python's
    ``repr`` gives them). Zero and magnitudes from 1e-4 up to, not including,
    1e15 are written positionally with a point and at least one digit after
    it (``0.0``, ``-0.0``, ``50000.5``, ``999999999999999.0``); every other
    magnitude in exponent form ``d[.ddd]e[-]X`` with a lower-case ``e``, no
    ``+`` and no leading zeros (``1e15``, ``-1.5e16``, ``9.999e-5``,
    ``5e-324``). The text never depends on how the source spelled the number,
    is never a bare integer, and is the same on every dialect.
    """
    if not math.isfinite(value):
        raise ValueError(f"not a finite double: {value!r}")
    sign = "-" if math.copysign(1.0, value) < 0 else ""
    magnitude = abs(value)
    if magnitude == 0.0:
        return sign + "0.0"
    # repr gives the shortest round-trip digits (at most 17); Decimal splits
    # them into a digit string without trailing zeros and a power of ten,
    # exactly (28-digit context).
    _, digit_tuple, exponent = Decimal(repr(magnitude)).normalize().as_tuple()
    assert isinstance(exponent, int)
    digits = "".join(map(str, digit_tuple))
    point = len(digits) + exponent  # digits before the decimal point
    if 1e-4 <= magnitude < 1e15:
        if point <= 0:
            return f"{sign}0.{'0' * -point}{digits}"
        if point >= len(digits):
            return f"{sign}{digits}{'0' * (point - len(digits))}.0"
        return f"{sign}{digits[:point]}.{digits[point:]}"
    mantissa = digits[0] + ("." + digits[1:] if len(digits) > 1 else "")
    return f"{sign}{mantissa}e{point - 1}"


def validate_no_null_bytes(value: str, context: str = "string literals") -> None:
    """Reject strings containing null bytes."""
    if "\x00" in value:
        raise InvalidFieldNameError(
            f"{context} cannot contain null bytes",
            f"null byte found in {context}: {value!r}",
        )


def _skip_regex_escape(pattern: str, i: int) -> int:
    """The offset just past the escape that begins with the backslash at
    ``pattern[i]``, a braced argument included: ``\\p{Greek}``, ``\\x{41}``."""
    if i + 2 < len(pattern) and pattern[i + 2] == "{" and pattern[i + 1] in "pPx":
        end = pattern.find("}", i + 2)
        if end >= 0:
            return end + 1
    return min(i + 2, len(pattern))


def _regex_bracket_end(pattern: str, start: int) -> int:
    """The offset of the ``]`` that closes the bracket expression opening at
    ``pattern[start]``, or -1 if none does. A ``]`` right after ``[`` or
    ``[^`` is a member, and so are a class such as ``[:alpha:]`` and an
    escaped character."""
    n = len(pattern)
    i = start + 1
    if i < n and pattern[i] == "^":
        i += 1
    if i < n and pattern[i] == "]":
        i += 1
    while i < n:
        ch = pattern[i]
        if ch == "\\":
            i = _skip_regex_escape(pattern, i)
        elif ch == "]":
            return i
        elif pattern.startswith("[:", i):
            end = pattern.find(":]", i + 2)
            i = end + 2 if end >= 0 else i + 1
        else:
            i += 1
    return -1


def mask_regex_literals(pattern: str) -> str:
    """``pattern`` with each piece that matches a character, and holds no
    group, alternation or quantifier, replaced by the single character ``x``.

    The pieces are a bracket expression, from ``[`` to the ``]`` that closes
    it (see ``_regex_bracket_end``), and an escape such as ``\\(`` or ``\\d``,
    with its braces for ``\\p{Greek}`` and ``\\x{41}``. Quoted text,
    ``\\Q...\\E``, is refused before the mask is read
    (``check_regex_quoted_text``), so ``\\Q`` is one more escape here. The
    structural ReDoS checks read the result:
    a ``(``, ``)``, ``|`` or quantifier inside ``[...]`` is a member of the set,
    not syntax, and read as syntax it could close a group early and hide a
    nested quantifier (``([)*a]+)+b`` is ``([...]+)+b``). An unterminated
    bracket expression is left as it stands.
    """
    out: list[str] = []
    i, n = 0, len(pattern)
    while i < n:
        ch = pattern[i]
        if ch == "\\":
            i = _skip_regex_escape(pattern, i)
            out.append("x")
        elif ch == "[":
            end = _regex_bracket_end(pattern, i)
            if end < 0:
                out.append(pattern[i:])
                break
            out.append("x")
            i = end + 1
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def has_nested_quantifier(masked: str) -> bool:
    """Whether a quantified group of ``masked`` (a pattern masked by
    ``mask_regex_literals``) itself holds a quantifier anywhere in it, the
    ``(a+)+`` shape that backtracks catastrophically: ``(a+a)+b`` too.

    The ``?`` of ``(?:`` and ``(?i)`` opens a group and is no quantifier.
    """
    stack: list[bool] = []  # per open group: has it seen a quantifier
    i, n = 0, len(masked)
    while i < n:
        ch = masked[i]
        if ch == "(":
            stack.append(False)
            if masked[i + 1 : i + 2] == "?":
                i += 1
        elif ch == ")":
            if stack:
                inner_quantified = stack.pop()
                if inner_quantified and _quantifier_at(masked, i + 1):
                    return True
                if stack and inner_quantified:
                    stack[-1] = True
        elif stack and _quantifier_at(masked, i):
            stack[-1] = True
        i += 1
    return False


def has_quantified_alternation(masked: str) -> bool:
    """Whether a group of ``masked`` (a pattern masked by
    ``mask_regex_literals``) that holds an alternation, at its own level or in
    a group nested in it, repeats without bound: it is followed by ``*``,
    ``+`` or a ``{n,}`` / ``{n,m}`` repetition.

    ``(a|aa)+b``, ``(a|(?:aa))+b`` and ``(x(a|aa))+b`` each try every way of
    splitting a run of ``a`` among the alternatives. A ``|`` outside every
    group (``a|b+``), an alternation in a group that does not repeat
    (``(?:a|b)c+``) and a bounded repetition (``(a|b){3}``, ``(a|b)?``) are
    not refused. The masking makes a ``|`` in a bracket expression or after a
    backslash an ordinary character.
    """
    stack: list[bool] = []  # per open group: does it hold an alternation
    n = len(masked)
    i = 0
    while i < n:
        ch = masked[i]
        if ch == "\\":
            i += 1
        elif ch == "(":
            stack.append(False)
        elif ch == "|":
            if stack:
                stack[-1] = True
        elif ch == ")" and stack:
            if stack.pop():
                if _unbounded_repeat_at(masked, i + 1):
                    return True
                if stack:
                    stack[-1] = True
        i += 1
    return False


# A well-formed counted repetition: {n}, {n,} or {n,m}, of ASCII digits with
# no spaces and no leading zero on a number of more than one digit.
# check_regex_braces refuses, or lets through as literal text, every other
# brace.
_COUNTED_REPEAT_RE = re.compile(r"\{(?:0|[1-9][0-9]*)(,(?:0|[1-9][0-9]*)?)?\}")

# How a dialect's regex engine reads a { that opens no well-formed counted
# repetition: a { before text that is not a count, such as {x} or
# {red,blue}, or with no closing }.
#
# BRACES_LITERAL is RE2's reading (DuckDB, BigQuery): such a brace is literal
# text. BRACES_LITERAL_BEFORE_NON_DIGIT is PostgreSQL's ARE reading: a {
# followed by a character other than a digit is literal text, and a {
# followed by a digit opens a bound, which must be well formed (a{x} matches
# a{x}; a{2,x} does not compile). BRACES_COUNT_ONLY is the reading of Java
# regular expressions (Spark, OpenSearch) and ICU (MySQL): every { opens a
# counted repetition, and one that is not well formed does not compile
# ("Illegal repetition").
BRACES_LITERAL = "literal"
BRACES_LITERAL_BEFORE_NON_DIGIT = "literal-before-non-digit"
BRACES_COUNT_ONLY = "count-only"

# A brace holding only digits, commas and white space, with a space or a
# number of more than one digit with a leading zero: {01,2}, {1, }, { 3}.
_AMBIGUOUS_COUNT_RE = re.compile(r"\{[0-9,\s]*\}")
_LEADING_ZERO_RE = re.compile(r"(?<![0-9])0[0-9]")

# A flag group: (?flags) standalone or (?flags:...) scoped.
_FLAG_GROUP_RE = re.compile(r"\(\?([A-Za-z-]+)([):])")

# The flag part of any group opening: every letter, - and white space after
# the (?, whatever follows it.
_FLAG_PART_RE = re.compile(r"\(\?([A-Za-z\- \t\n\r\f\v]*)")


def check_regex_quoted_text(pattern: str, error_message: str = "invalid regex pattern") -> None:
    """Refuse quoted text, ``\\Q...\\E``, empty or not, anywhere in
    ``pattern``, a bracket expression included.

    Read as one character, an empty quote hid a quantifier on the group
    before it: ``(a+)\\Q\\E+b`` is ``(a+)+b``. An escaped backslash,
    ``\\\\Q``, is a backslash and then ``Q``, and is not one.

    Raises InvalidRegexPatternError.
    """
    i, n = 0, len(pattern)
    while i < n - 1:
        if pattern[i] == "\\":
            if pattern[i + 1] == "Q":
                raise InvalidRegexPatternError(
                    error_message, "quoted text \\Q...\\E is not supported"
                )
            i += 2
        else:
            i += 1


def check_regex_backreference(pattern: str, error_message: str = "invalid regex pattern") -> None:
    """Refuse a backreference, a backslash and a digit 1 to 9, anywhere in
    ``pattern``, a bracket expression included.

    RE2 has no backreferences: a single digit after a backslash does not
    compile, and ``\\12`` is an octal escape there where PostgreSQL, ICU and
    Java read a backreference. An escaped backslash, ``\\\\1``, is a backslash
    and then ``1``.

    Raises InvalidRegexPatternError.
    """
    i, n = 0, len(pattern)
    while i < n - 1:
        if pattern[i] == "\\":
            if pattern[i + 1] in "123456789":
                raise InvalidRegexPatternError(
                    error_message, f"backreference \\{pattern[i + 1]} is not supported"
                )
            i += 2
        else:
            i += 1


def check_regex_bracket_sets(pattern: str, error_message: str = "invalid regex pattern") -> None:
    """Refuse a bracket expression of ``pattern`` that holds a ``[`` other
    than an escaped ``\\[`` (a POSIX class such as ``[:alpha:]`` included), or
    the two characters ``&&``.

    In RE2 and PostgreSQL's ARE such a ``[`` is a member of the set and
    ``&&`` two members; ICU (MySQL) and Java (Spark, OpenSearch) read ``[`` as
    the start of a nested class and ``&&`` as intersection, so the set ends
    elsewhere or means something else (conformance SPEC.md, "Regular
    expression safety", rule 8). Called for those dialects only. The bracket
    expression is read as ``_regex_bracket_end`` reads it; one with no
    closing ``]`` runs to the end of the pattern.

    Raises InvalidRegexPatternError.
    """
    i, n = 0, len(pattern)
    while i < n:
        ch = pattern[i]
        if ch == "\\":
            i = _skip_regex_escape(pattern, i)
            continue
        if ch != "[":
            i += 1
            continue
        end = _regex_bracket_end(pattern, i)
        if end < 0:
            end = n
        j = i + 1
        if j < end and pattern[j] == "^":
            j += 1
        if j < end and pattern[j] == "]":
            j += 1
        while j < end:
            c = pattern[j]
            if c == "\\":
                j = _skip_regex_escape(pattern, j)
                continue
            if c == "[":
                raise InvalidRegexPatternError(
                    error_message,
                    "a [ inside a bracket expression opens a nested class on this dialect; "
                    "write a literal bracket as \\[",
                )
            if pattern.startswith("&&", j):
                raise InvalidRegexPatternError(
                    error_message,
                    "&& inside a bracket expression is an intersection on this dialect",
                )
            j += 1
        i = end + 1


def check_re2_syntax(pattern: str, error_message: str = "invalid regex pattern") -> None:
    """Refuse a pattern that does not compile as RE2 (``_re2.re2_syntax_error``,
    a port of Go's ``regexp/syntax``), whatever the dialect's engine
    (conformance SPEC.md, "Regular expression safety", rule 9).

    Raises InvalidRegexPatternError.
    """
    error = re2_syntax_error(pattern)
    if error is not None:
        raise InvalidRegexPatternError(
            error_message, f"pattern does not compile as RE2: {error}"
        )


def check_regex_inline_flags(masked: str, error_message: str = "invalid regex pattern") -> None:
    """Refuse an inline flag group of ``masked`` (a pattern masked by
    ``mask_regex_literals``) that the engines read differently.

    Extended mode, ``(?x)`` alone or with other flags, makes Java and
    PostgreSQL ignore white space in the pattern, so ``a{1, }`` is ``a{1,}``
    there and literal text in RE2, which does not have the flag. A flag group
    with white space in it, ``(?x )``, ``(?x :...)``, ``(? i)`` or ``(?i x)``,
    is refused too: Java skips the space once ``x`` is on, so
    ``(?x )(a+) +b`` is ``(a+)+b`` there. The flag part of a group is every
    letter, ``-`` and white space after the ``(?``, so an ``x`` or a space
    anywhere in it is refused whatever follows. A standalone
    flag group such as ``(?i)`` is allowed only at the start of the pattern:
    after an atom RE2 attaches a quantifier that follows the group to the
    atom, so ``(a+)(?i)+b`` is ``(a+)+b``, and PostgreSQL, MySQL and Java
    reject the pattern. Callers take a leading ``(?i)`` off first.

    Raises InvalidRegexPatternError.
    """
    for m in _FLAG_PART_RE.finditer(masked):
        if "x" in m.group(1):
            raise InvalidRegexPatternError(
                error_message, "extended mode (?x) is not supported"
            )
        if any(c in " \t\n\r\f\v" for c in m.group(1)):
            raise InvalidRegexPatternError(
                error_message, "white space in an inline flag group is not supported"
            )
    for m in _FLAG_GROUP_RE.finditer(masked):
        if m.group(2) == ")" and m.start() > 0:
            raise InvalidRegexPatternError(
                error_message,
                "an inline flag group such as (?i) is supported only at the start of the pattern",
            )


def check_regex_braces(
    masked: str, braces: str, error_message: str = "invalid regex pattern"
) -> None:
    """Refuse a ``{`` of ``masked`` (a pattern masked by
    ``mask_regex_literals``) that does not open a well-formed counted
    repetition where the engines disagree on it or the dialect's engine
    rejects it.

    A count with a space or a leading zero, ``{1, }`` or ``{01,2}``, is
    refused on every dialect: RE2 reads it as literal text, and PostgreSQL,
    MySQL and Java as a count or an error. Any other such brace, ``{x}``,
    ``{red,blue}`` or a ``{`` with no closing ``}``, is literal text in RE2
    and is refused where ``braces`` (one of the ``BRACES_*`` modes) says the
    engine rejects it. The masking hides a brace in a bracket expression or
    after a backslash (``\\{``, ``\\p{L}``).

    Raises InvalidRegexPatternError.
    """
    for i, ch in enumerate(masked):
        if ch != "{" or _COUNTED_REPEAT_RE.match(masked, i):
            continue
        m = _AMBIGUOUS_COUNT_RE.match(masked, i)
        if m and any(c.isdigit() for c in m.group()) and (
            any(c.isspace() for c in m.group()) or _LEADING_ZERO_RE.search(m.group())
        ):
            raise InvalidRegexPatternError(
                error_message,
                f"repetition count {m.group()} has a space or a leading zero, which regex "
                "engines read differently; write it as {n}, {n,} or {n,m}",
            )
        if braces == BRACES_LITERAL:
            continue
        if braces == BRACES_LITERAL_BEFORE_NON_DIGIT:
            if masked[i + 1 : i + 2].isdigit():
                raise InvalidRegexPatternError(
                    error_message,
                    "a { followed by a digit must open a repetition count {n}, {n,} or "
                    "{n,m} on this dialect",
                )
            continue
        raise InvalidRegexPatternError(
            error_message,
            "a { must open a repetition count {n}, {n,} or {n,m} on this dialect; "
            "write a literal brace as \\{",
        )


def _quantifier_at(masked: str, i: int) -> bool:
    """Whether ``masked[i:]`` opens with a quantifier: ``*``, ``+``, ``?`` or
    a counted repetition (``{n}``, ``{n,}``, ``{n,m}``)."""
    if masked[i : i + 1] in ("*", "+", "?"):
        return True
    return _COUNTED_REPEAT_RE.match(masked, i) is not None


def _unbounded_repeat_at(masked: str, i: int) -> bool:
    """Whether ``masked[i:]`` opens with ``*``, ``+`` or a counted repetition
    with a comma, ``{n,}`` or ``{n,m}``."""
    if masked[i : i + 1] in ("*", "+"):
        return True
    m = _COUNTED_REPEAT_RE.match(masked, i)
    return m is not None and m.group(1) is not None


# CEL's one-character escapes (cel-spec langdef.md, "String and Bytes Values").
_SIMPLE_ESCAPES = {
    "a": 0x07, "b": 0x08, "f": 0x0C, "n": 0x0A, "r": 0x0D, "t": 0x09, "v": 0x0B,
    "\\": 0x5C, "?": 0x3F, '"': 0x22, "'": 0x27, "`": 0x60,
}
_HEX_DIGITS = frozenset("0123456789abcdefABCDEF")


def decode_bytes_literal(token: str) -> bytes:
    r"""The bytes a CEL bytes literal denotes, from its source text.

    ``token`` is the literal as written, prefix and quotes included, such as
    ``b"\xc3\xab"``, ``br'...'`` or a triple-quoted ``B'''...'''``. As the CEL language
    definition gives it, the value is the UTF-8 encoding of the text, except:

    - ``\xHH`` or ``\XHH``, and three octal digits ``\000`` to ``\377``, are one
      octet each (not a code point);
    - ``\uHHHH`` is the UTF-8 encoding of that code point;
    - ``\a \b \f \n \r \t \v`` are the control characters, and
      ``\\ \? \" \' \``` the character after the backslash.

    A raw literal (``br"..."``) is its text as written. ``\U`` is valid only in
    string literals, and any other backslash is an error.
    """
    body = token[1:]  # the b or B prefix
    raw = body[:1] in ("r", "R")
    if raw:
        body = body[1:]
    quote_len = 3 if body[:3] in ('"""', "'''") else 1
    text = body[quote_len:-quote_len]
    if raw:
        return text.encode("utf-8")

    def invalid(detail: str) -> UnsupportedExpressionError:
        return UnsupportedExpressionError("invalid escape sequence in bytes literal", detail)

    out = bytearray()
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if ch != "\\":
            out += ch.encode("utf-8")
            i += 1
            continue
        nxt = text[i + 1] if i + 1 < n else ""
        if nxt in _SIMPLE_ESCAPES:
            out.append(_SIMPLE_ESCAPES[nxt])
            i += 2
        elif nxt in ("x", "X"):
            digits = text[i + 2 : i + 4]
            if len(digits) != 2 or not set(digits) <= _HEX_DIGITS:
                raise invalid(f"\\{nxt} must be followed by two hexadecimal digits")
            out.append(int(digits, 16))
            i += 4
        elif nxt == "u":
            digits = text[i + 2 : i + 6]
            if len(digits) != 4 or not set(digits) <= _HEX_DIGITS:
                raise invalid("\\u must be followed by four hexadecimal digits")
            code_point = int(digits, 16)
            if 0xD800 <= code_point <= 0xDFFF:
                raise invalid(f"\\u{digits} is a UTF-16 surrogate, not a code point")
            out += chr(code_point).encode("utf-8")
            i += 6
        elif nxt == "U":
            raise invalid("\\U escapes are valid only in string literals")
        elif nxt in "0123":
            digits = text[i + 1 : i + 4]
            if len(digits) != 3 or not all(d in "01234567" for d in digits):
                raise invalid("an octal escape is three octal digits, 000 to 377")
            out.append(int(digits, 8))
            i += 4
        else:
            raise invalid(f"\\{nxt} is not a CEL escape sequence")
    return bytes(out)


_POSIX_CLASS_ESCAPES = {
    "d": "[[:digit:]]",
    "D": "[^[:digit:]]",
    "w": "[[:alnum:]_]",
    "W": "[^[:alnum:]_]",
    "s": "[[:space:]]",
    "S": "[^[:space:]]",
    "b": "\\y",
    "B": "\\Y",
}


def _rewrite_class_escapes_posix(pattern: str) -> str:
    """Rewrite each Perl class escape of an RE2 pattern to its POSIX form.

    The pattern is read from left to right, and three things are copied as
    they stand: any other escape (a backslash and the character after it, so
    ``\\\\d`` stays a backslash and then ``d``); a bracket expression, from
    ``[`` to the ``]`` that closes it, where a ``]`` right after ``[`` or
    ``[^`` is a member and so is a class such as ``[:alpha:]`` (a class escape
    inside one is read by PostgreSQL itself, so ``[\\d-]`` stays); and quoted
    text, from ``\\Q`` to ``\\E`` or the end of the pattern. ``(?:`` is not
    rewritten: PostgreSQL's ARE reads it.
    """
    out: list[str] = []
    i, n = 0, len(pattern)
    while i < n:
        ch = pattern[i]
        if ch == "\\" and i + 1 < n:
            nxt = pattern[i + 1]
            if nxt == "Q":
                end = pattern.find("\\E", i + 2)
                end = n if end < 0 else end + 2
                out.append(pattern[i:end])
                i = end
                continue
            out.append(_POSIX_CLASS_ESCAPES.get(nxt, ch + nxt))
            i += 2
        elif ch == "[":
            j = i + 1
            if j < n and pattern[j] == "^":
                j += 1
            if j < n and pattern[j] == "]":
                j += 1
            while j < n and pattern[j] != "]":
                if pattern[j] == "\\":
                    j += 1
                elif pattern[j] == "[" and pattern[j + 1 : j + 2] == ":":
                    k = pattern.find(":]", j + 2)
                    if k >= 0:
                        j = k + 1
                j += 1
            end = min(j + 1, n)
            out.append(pattern[i:end])
            i = end
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def convert_re2_to_posix(re2_pattern: str) -> tuple[str, bool]:
    """Convert an RE2 regex pattern to PostgreSQL POSIX ARE.

    Only the Perl class escapes outside bracket expressions, escapes and
    quoted text are rewritten (see ``_rewrite_class_escapes_posix``); the
    rest of the pattern, ``(?:`` included, is passed as written.

    Returns (posix_pattern, case_insensitive).
    """
    pattern, case_insensitive = _validate_regex_common(
        re2_pattern, BRACES_LITERAL_BEFORE_NON_DIGIT
    )
    return _rewrite_class_escapes_posix(pattern), case_insensitive


def _validate_regex_common(
    re2_pattern: str, braces: str = BRACES_LITERAL, *, nested_sets: bool = False
) -> tuple[str, bool]:
    """Common RE2 regex validation and (?i) extraction.

    ``braces`` is how the dialect's engine reads a ``{`` that opens no
    counted repetition (``check_regex_braces``). ``nested_sets`` says that
    the engine reads ``[`` and ``&&`` in a bracket expression as a nested
    class and an intersection (ICU, Java; ``check_regex_bracket_sets``).

    Returns (pattern_without_flags, case_insensitive).
    Raises InvalidRegexPatternError on validation failure.
    """
    if len(re2_pattern) > MAX_REGEX_LENGTH:
        raise InvalidRegexPatternError(
            "regex pattern too long",
            f"pattern length {len(re2_pattern)} exceeds limit {MAX_REGEX_LENGTH}",
        )

    validate_no_null_bytes(re2_pattern, "regex patterns")
    check_regex_quoted_text(re2_pattern)
    check_regex_backreference(re2_pattern)

    case_insensitive = False
    pattern = re2_pattern

    if pattern.startswith("(?i)"):
        case_insensitive = True
        pattern = pattern[4:]

    # The structural checks read the pattern with each bracket expression
    # and escape as one ordinary character (mask_regex_literals).
    masked = mask_regex_literals(pattern)

    if re.search(r"\(\?[!=<]", masked):
        raise InvalidRegexPatternError(
            "lookahead/lookbehind not supported",
            f"pattern contains lookahead/lookbehind: {re2_pattern}",
        )
    if re.search(r"\(\?P<", masked):
        raise InvalidRegexPatternError(
            "named captures not supported",
            f"pattern contains named captures: {re2_pattern}",
        )
    check_regex_inline_flags(masked)
    if re.search(r"\(\?[imsx]", masked):
        raise InvalidRegexPatternError(
            "inline flags not supported",
            f"pattern contains inline flags: {re2_pattern}",
        )

    check_regex_braces(masked, braces)
    if nested_sets:
        check_regex_bracket_sets(pattern)

    if has_nested_quantifier(masked):
        raise InvalidRegexPatternError(
            "potential ReDoS: nested quantifiers detected",
            f"pattern has nested quantifiers: {re2_pattern}",
        )
    if has_quantified_alternation(masked):
        raise InvalidRegexPatternError(
            "potential ReDoS: quantified alternation detected",
            f"pattern has quantified alternation: {re2_pattern}",
        )

    depth = 0
    max_depth = 0
    for ch in masked:
        if ch == "(":
            depth += 1
            max_depth = max(max_depth, depth)
        elif ch == ")":
            depth -= 1
    if max_depth > MAX_REGEX_NESTING:
        raise InvalidRegexPatternError(
            "regex nesting too deep",
            f"pattern nesting depth {max_depth} exceeds limit {MAX_REGEX_NESTING}",
        )

    group_count = masked.count("(") - masked.count("(?:")
    if group_count > MAX_REGEX_GROUPS:
        raise InvalidRegexPatternError(
            "too many regex groups",
            f"pattern has {group_count} groups, limit is {MAX_REGEX_GROUPS}",
        )

    check_re2_syntax(re2_pattern)
    return pattern, case_insensitive


def convert_re2_to_re2_native(re2_pattern: str) -> tuple[str, bool]:
    """Convert RE2 pattern for dialects with native RE2 support (DuckDB, BigQuery).

    Only validates and extracts (?i); the pattern, ``(?:`` included, is
    passed as written.
    """
    return _validate_regex_common(re2_pattern)


def convert_re2_to_mysql(re2_pattern: str) -> tuple[str, bool]:
    """Convert RE2 pattern for MySQL (ICU regex engine).

    MySQL 8.0+ ICU reads \\d, \\w, \\s, \\b and ``(?:`` natively, so the
    pattern is only validated and a leading (?i) taken off. ICU rejects a
    ``{`` that opens no counted repetition, and reads ``[`` and ``&&`` in a
    bracket expression as a nested class and an intersection.
    """
    return _validate_regex_common(re2_pattern, BRACES_COUNT_ONLY, nested_sets=True)


_JAVA_REGEX_METACHARACTERS = frozenset("\\^$.|?*+()[]{}")


def quote_java_regex(text: str) -> str:
    """``text`` as a Java regular expression that matches it literally: a
    backslash before each of ``\\^$.|?*+()[]{}``."""
    return "".join("\\" + ch if ch in _JAVA_REGEX_METACHARACTERS else ch for ch in text)
