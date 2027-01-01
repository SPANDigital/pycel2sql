"""OpenSearch SQL dialect implementation.

Ported from cel2sql Go (``dialect/opensearch``). OpenSearch SQL is the query
language of the OpenSearch SQL plugin (``POST _plugins/_sql``). Its grammar is
MySQL-flavoured, but it is a search engine, not a relational database: there
are no array values, no JSON functions, no array-building subqueries and no
user-managed indexes. Object fields are addressed by dot path (``a.b.c``).

The SQL written is what the plugin's current engine runs (the legacy engine
it falls back to is not relied on), as settled against OpenSearch 3.5.0 by
the conformance suite (SPEC.md, "OpenSearch"): ``NOT`` is pushed down to the
leaves, booleans are compared with ``= true``/``= false``, ``exists()`` is a
predicate on the multi-valued field or on ``nested(list.field, list)``,
``REGEXP`` matches the whole string so the pattern is wrapped in
``[\\s\\S]*(?:p)[\\s\\S]*``, and ``LIKE`` (which ignores case) and ``LENGTH``
(which counts bytes) are not used.

``OpenSearchDialect`` does not implement ``IndexAdvisor``: OpenSearch indexes
every mapped field itself, so ``analyze()`` returns no recommendations.
"""

from __future__ import annotations

from io import StringIO

from pycel2sql import _reserved_words
from pycel2sql._errors import UnsupportedDialectFeatureError
from pycel2sql._utils import BRACES_COUNT_ONLY, _validate_regex_common, validate_sql_field_name
from pycel2sql.dialect._base import Dialect, WriteFunc, check_json_path_key, is_json_list_step

# The dialect's reserved words: conformance SPEC.md, appendix "Reserved
# words" (generated into pycel2sql._reserved_words).
_OPENSEARCH_RESERVED = _reserved_words.OPENSEARCH

# The longest name of a field of a mapping (index.mapping.field_name_length.limit).
_MAX_FIELD_NAME_LENGTH = 50_000

# CEL type name -> OpenSearch SQL type name for CAST.
_TYPE_MAP: dict[str, str] = {
    "bool": "BOOLEAN",
    "double": "DOUBLE",
    "int": "LONG",
    "uint": "LONG",
    "string": "STRING",
}


def _unsupported(feature: str) -> UnsupportedDialectFeatureError:
    return UnsupportedDialectFeatureError(
        f"{feature} is not supported in OpenSearch SQL",
        f"OpenSearch SQL has no form for {feature}",
    )


def _is_single_paren_group(s: str) -> bool:
    """Whether ``s`` is exactly one parenthesised group, ignoring parentheses
    inside single-quoted string literals."""
    if len(s) < 2 or s[0] != "(" or s[-1] != ")":
        return False
    depth = 0
    in_string = False
    i = 0
    n = len(s)
    while i < n:
        c = s[i]
        if in_string:
            if c == "'":
                # A doubled quote is an escaped quote inside the literal.
                if i + 1 < n and s[i + 1] == "'":
                    i += 2
                    continue
                in_string = False
        elif c == "'":
            in_string = True
        elif c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0 and i != n - 1:
                # The opening group closed before the end: "(1) || (2, 3)".
                return False
        i += 1
    return depth == 0 and not in_string


# REGEXP is Java's Pattern.matches, which matches the whole string; CEL's
# matches() matches any part of it. [\s\S] is any character, a line break
# included, and the group keeps an alternation (and an inline flag) inside it.
_REGEX_PREFIX = "[\\s\\S]*(?:"
_REGEX_SUFFIX = ")[\\s\\S]*"


def convert_re2_to_opensearch(re2_pattern: str) -> tuple[str, bool]:
    """Validate an RE2 pattern for OpenSearch SQL's ``REGEXP`` and make it
    match any part of the string.

    The SQL plugin evaluates ``REGEXP`` with ``java.util.regex.Pattern``, a
    superset of the safe RE2 subset accepted here: ``\\d``, ``\\w``, ``\\s``,
    ``\\b``, ``(?:...)`` and an inline ``(?i)`` all work unchanged. But it
    matches the whole string, so the pattern ``p`` is returned as
    ``[\\s\\S]*(?:p)[\\s\\S]*``; ``^`` and ``$`` in ``p`` keep their meaning.
    Like Spark, a leading ``(?i)`` stays inline (it applies to the rest of
    the group), so ``case_insensitive`` is always False; the flag is only
    taken off for validation.
    """
    to_validate = re2_pattern[4:] if re2_pattern.startswith("(?i)") else re2_pattern
    # Java rejects a { that opens no counted repetition.
    _validate_regex_common(to_validate, BRACES_COUNT_ONLY, nested_sets=True)
    return _REGEX_PREFIX + re2_pattern + _REGEX_SUFFIX, False


class OpenSearchDialect(Dialect):
    """OpenSearch SQL dialect for CEL-to-SQL conversion."""

    TYPE_MAP = _TYPE_MAP

    def supports_membership_in_conditional_list(self) -> bool:
        # A CASE runs as a script, which reads only the first value of a list
        # field: 'b' IN (CASE ... string_list ...) selects nothing where the
        # list is [a, b] (3.5.0).
        return False

    # --- Literals ---

    def write_string_literal(self, w: StringIO, value: str) -> None:
        # OpenSearch SQL treats a backslash inside a quoted string as an escape
        # character when it is followed by a quote or another backslash. A
        # value ending in a backslash would otherwise swallow the closing
        # quote, so backslashes are doubled before the quote is escaped.
        escaped = value.replace("\\", "\\\\").replace("'", "''")
        w.write(f"'{escaped}'")

    def write_bytes_literal(self, w: StringIO, value: bytes) -> None:
        raise _unsupported("a bytes literal")

    def write_param_placeholder(self, w: StringIO, param_index: int) -> None:
        # Positional, bound through the request's "parameters" array or a
        # JDBC PreparedStatement.
        w.write("?")

    # --- Operators ---

    def write_string_concat(
        self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc
    ) -> None:
        w.write("CONCAT(")
        write_lhs()
        w.write(", ")
        write_rhs()
        w.write(")")

    def write_list_concat(
        self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc
    ) -> None:
        # OpenSearch has no array values; a list is only ever a literal value
        # list on the right of IN, and two of them cannot be joined.
        raise _unsupported("list concatenation")

    def _write_regex(
        self, w: StringIO, write_target: WriteFunc, write_pattern: WriteFunc, negated: bool
    ) -> None:
        # The plugin's REGEXP returns an integer, not a boolean, so a bare
        # REGEXP in WHERE fails with "wrong result type instead of boolean";
        # the comparison makes it a predicate, and its negation is != 1 (a
        # missing field is selected by neither).
        w.write("(")
        write_target()
        w.write(" REGEXP ")
        write_pattern()
        w.write(") != 1" if negated else ") = 1")

    def _write_literal_regex(
        self, w: StringIO, write_target: WriteFunc, pattern: str, negated: bool
    ) -> None:
        # The pattern was wrapped by convert_regex and keeps any inline (?i)
        # flag, which the Java regex engine honours.
        self._write_regex(
            w, write_target, lambda: self.write_string_literal(w, pattern), negated
        )

    def _write_column_regex(
        self, w: StringIO, write_target: WriteFunc, write_pattern: WriteFunc, negated: bool
    ) -> None:
        # A pattern known only when the query runs is wrapped in SQL, as a
        # literal one is by convert_regex.
        def write_wrapped() -> None:
            w.write("CONCAT(")
            self.write_string_literal(w, _REGEX_PREFIX)
            w.write(", ")
            write_pattern()
            w.write(", ")
            self.write_string_literal(w, _REGEX_SUFFIX)
            w.write(")")

        self._write_regex(w, write_target, write_wrapped, negated)

    def write_regex_match(
        self, w: StringIO, write_target: WriteFunc, pattern: str, case_insensitive: bool
    ) -> None:
        self._write_literal_regex(w, write_target, pattern, False)

    def write_negated_regex_match(
        self, w: StringIO, write_target: WriteFunc, pattern: str, case_insensitive: bool
    ) -> None:
        self._write_literal_regex(w, write_target, pattern, True)

    def write_regex_match_expr(
        self, w: StringIO, write_target: WriteFunc, write_pattern: WriteFunc
    ) -> None:
        self._write_column_regex(w, write_target, write_pattern, False)

    def write_negated_regex_match_expr(
        self, w: StringIO, write_target: WriteFunc, write_pattern: WriteFunc
    ) -> None:
        self._write_column_regex(w, write_target, write_pattern, True)

    def write_boolean_field_predicate(self, w: StringIO, write_field: WriteFunc) -> None:
        # The SQL plugin silently ignores a bare boolean column used as a
        # predicate (every document matches) and rejects NOT column, so the
        # comparison is always spelled out.
        write_field()
        w.write(" = true")

    def write_bool_comparison(
        self, w: StringIO, write_expr: WriteFunc, value: bool, *, is_not: bool
    ) -> None:
        # IS TRUE, IS NOT TRUE and IS FALSE run on the legacy engine only.
        # NOT x = true is a must_not query, which, like IS NOT TRUE, selects
        # a document whose x is NULL or missing.
        if is_not:
            w.write("NOT ")
        write_expr()
        w.write(" = true" if value else " = false")

    def write_condition_bool_comparison(
        self, w: StringIO, write_expr: WriteFunc, value: bool, *, is_not: bool
    ) -> None:
        # As on the other dialects, with the literal in lower case. The
        # comparison runs as a script, NULL for a missing field.
        w.write("(")
        write_expr()
        w.write(") != " if is_not else ") = ")
        w.write("true" if value else "false")

    def write_null_safe_ne(self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc) -> None:
        # NOT x = v is a must_not query, which selects a document with no
        # value, as CEL's null != v is true; x != v does not select one.
        w.write("NOT ")
        write_lhs()
        w.write(" = ")
        write_rhs()

    def write_null_safe_eq(self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc) -> None:
        # In the condition of a CASE, which runs as a script, x = v is NULL
        # for a missing field.
        write_lhs()
        w.write(" IS NOT NULL AND ")
        write_lhs()
        w.write(" = ")
        write_rhs()

    def compares_two_columns(self) -> bool:
        # NOT name = mark selects a document with neither field, where CEL's
        # null != null is false, and name = mark misses it (3.5.0).
        return False

    def null_safe_eq_in_case_condition_only(self) -> bool:
        # Under a pushed-down negation x = v and NOT x = v are each other's
        # negation.
        return True

    def literal_list_membership_is_null_safe(self) -> bool:
        # x IN (a, b) is a terms query; its negation is NOT x = a AND NOT x = b.
        return True

    def write_constant_condition(self, w: StringIO, value: bool) -> None:
        # The plugin drops a boolean literal that is a condition: WHERE false
        # selects every row. A comparison of two constants is planned.
        w.write("1 = 1" if value else "1 = 0")

    def pushes_negation_down(self) -> bool:
        # NOT c is a must_not query: it selects every document c does not
        # match, one whose field is missing or null included, where SQL's NOT
        # selects nothing for a NULL operand.
        return True

    def write_like_escape(self, w: StringIO) -> None:
        # The OpenSearch SQL grammar has no ESCAPE clause. LIKE patterns are
        # translated to wildcard queries, which treat a backslash-prefixed % or
        # _ literally.
        pass

    def write_array_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        # OpenSearch has no array values, so the only list a membership test
        # can be written against is a literal one, which
        # write_array_literal_open/close render as a parenthesised value list.
        # Anything else (a list variable, a nested field) has no OpenSearch SQL
        # equivalent, so the array operand is checked after it is written.
        write_elem()
        w.write(" IN ")
        start = w.tell()
        write_array()
        if not _is_single_paren_group(w.getvalue()[start:]):
            raise _unsupported("a membership test against a non-literal list")

    # --- Type Casting ---

    def modulo_operator(self) -> str | None:
        # MOD() has the sign of the divisor here; % that of the dividend.
        return "%"

    def write_json_int(
        self, w: StringIO, write_access: WriteFunc, cel_type_name: str = "int"
    ) -> None:
        # An object sub-field is a long already.
        self.write_json_number(w, write_access)

    def json_uint_type(self) -> str | None:
        # The SQL plugin does not read an unsigned_long field.
        return None

    def json_int_is_one_term(self) -> bool:
        return False

    def write_cast_to_numeric(self, w: StringIO, write_expr: WriteFunc) -> None:
        # Object sub-fields are typed by the index mapping, so a JSON number
        # needs no coercion: write_json_number gives (x.k).
        write_expr()

    def write_epoch_extract(self, w: StringIO, write_expr: WriteFunc) -> None:
        # The plugin's UNIX_TIMESTAMP returns a double.
        w.write("CAST(UNIX_TIMESTAMP(")
        write_expr()
        w.write(") AS LONG)")

    def write_timestamp_from_unix_seconds(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("FROM_UNIXTIME(")
        write_expr()
        w.write(")")

    def write_timestamp_cast(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("CAST(")
        write_expr()
        w.write(" AS TIMESTAMP)")

    # --- Arrays ---

    def write_array_literal_open(self, w: StringIO) -> None:
        # A parenthesised value list, the only list form OpenSearch SQL has
        # (as the right-hand side of IN).
        w.write("(")

    def write_array_literal_close(self, w: StringIO) -> None:
        w.write(")")

    def write_array_length(
        self, w: StringIO, dimension: int, write_expr: WriteFunc
    ) -> None:
        raise _unsupported("array length")

    def write_list_index(
        self, w: StringIO, write_array: WriteFunc, write_index: WriteFunc
    ) -> None:
        raise _unsupported("list indexing")

    def write_list_index_const(
        self, w: StringIO, write_array: WriteFunc, index: int
    ) -> None:
        raise _unsupported("list indexing")

    def write_json_list_index(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], index: int
    ) -> None:
        raise _unsupported("list indexing")

    def write_empty_typed_array(self, w: StringIO, type_name: str) -> None:
        # x IN (NULL) is never true, which matches membership in an empty list.
        w.write("(NULL)")

    # --- JSON ---

    def write_json_field_access(
        self, w: StringIO, write_base: WriteFunc, field_name: str, is_final: bool
    ) -> None:
        # object and flat_object sub-fields are addressed by dot path, whether
        # or not the access is the last step of the path. A dotted path has
        # no list index (conformance SPEC.md, "A chain after a list index").
        if is_json_list_step(field_name):
            raise _unsupported("list indexing")
        check_json_path_key(field_name)
        self.validate_field_name(field_name)
        write_base()
        w.write(f".{field_name}")

    def check_json_list_index(self) -> None:
        raise _unsupported("list indexing")

    def write_json_existence(
        self, w: StringIO, is_jsonb: bool, field_name: str, write_base: WriteFunc
    ) -> None:
        check_json_path_key(field_name)
        # OpenSearch does not index a JSON null, so a key whose value is null
        # cannot be told from a missing one, where CEL's has() is true of it.
        raise _unsupported("has() on a field of a JSON or map value")

    def write_json_path_existence(
        self, w: StringIO, is_jsonb: bool, write_base: WriteFunc, keys: list[str]
    ) -> None:
        raise _unsupported("has() on a field of a JSON or map value")

    def write_json_array_elements(
        self, w: StringIO, is_jsonb: bool, as_text: bool, write_expr: WriteFunc
    ) -> None:
        # The source of a comprehension over a nested field is the field
        # itself: `parent.field AS alias`, which the plugin rewrites to a
        # nested query.
        write_expr()

    def write_json_array_length(
        self, w: StringIO, write_expr: WriteFunc, *, is_jsonb: bool = True
    ) -> None:
        raise _unsupported("array length")

    def write_json_array_membership(
        self, w: StringIO, json_func: str, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        # A multi-valued OpenSearch field is not an array to the SQL plugin:
        # expressions over it only see the first value, so `elem IN field`
        # cannot be expressed faithfully.
        raise _unsupported("a membership test on a multi-value field")

    def write_nested_json_array_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        raise _unsupported("a membership test on a multi-value field")

    # --- Timestamps ---

    def supports_duration_values(self) -> bool:
        return False

    def write_duration(self, w: StringIO, value: int, unit: str) -> None:
        # OpenSearch has no MILLISECOND unit: milliseconds are written in
        # microseconds.
        if unit == "MILLISECOND":
            value *= 1000
            unit = "MICROSECOND"
        w.write(f"INTERVAL {value} {unit}")

    def write_extract(
        self,
        w: StringIO,
        part: str,
        write_expr: WriteFunc,
        write_tz: WriteFunc | None,
    ) -> None:
        # The grammar has no AT TIME ZONE.
        if write_tz is not None:
            raise _unsupported("time zone conversion in date extraction")
        if part == "DOW":
            # DAYOFWEEK is 1 for Sunday; CEL's getDayOfWeek() is 0 for Sunday.
            w.write("DAYOFWEEK(")
            write_expr()
            w.write(") - 1")
            return
        if part == "DOY":
            # 1-based; the converter subtracts one for getDayOfYear().
            w.write("DAYOFYEAR(")
            write_expr()
            w.write(")")
            return
        if part == "MILLISECONDS":
            w.write("FLOOR(MICROSECOND(")
            write_expr()
            w.write(") / 1000)")
            return
        w.write(f"EXTRACT({part} FROM ")
        write_expr()
        w.write(")")

    def write_timestamp_arithmetic(
        self,
        w: StringIO,
        op: str,
        write_ts: WriteFunc,
        write_dur: WriteFunc,
    ) -> None:
        if op == "+":
            w.write("DATE_ADD(")
        elif op == "-":
            w.write("DATE_SUB(")
        else:
            raise _unsupported(f"timestamp arithmetic operator {op!r}")
        write_ts()
        w.write(", ")
        write_dur()
        w.write(")")

    def write_conditional_int_literal(self, w: StringIO, write_literal: WriteFunc) -> None:
        # "All result types of CASE clause must be the same, but found [LONG,
        # INTEGER]": an int column is a LONG, an integer literal an INTEGER.
        w.write("CAST(")
        write_literal()
        w.write(" AS LONG)")

    def write_temporal_arithmetic(
        self,
        w: StringIO,
        op: str,
        kind: str,
        write_value: WriteFunc,
        write_dur: WriteFunc,
    ) -> None:
        # DATE_ADD of a TIME is a TIMESTAMP on the current day, which equals no
        # TIME: the result is cast back (conformance SPEC.md, "Intervals").
        if kind != "time":
            super().write_temporal_arithmetic(w, op, kind, write_value, write_dur)
            return
        w.write("CAST(")
        self.write_timestamp_arithmetic(w, op, write_value, write_dur)
        w.write(" AS TIME)")

    # write_date_arithmetic is the default, write_timestamp_arithmetic: there
    # is no + or - between a DATE, TIME or TIMESTAMP and an INTERVAL ("+
    # function expected {[BYTE,BYTE],...}, but got [DATE,INTERVAL]").

    # --- String Functions ---

    def write_contains(
        self, w: StringIO, write_haystack: WriteFunc, write_needle: WriteFunc
    ) -> None:
        w.write("LOCATE(")
        write_needle()
        w.write(", ")
        write_haystack()
        w.write(") > 0")

    def write_negated_contains(
        self, w: StringIO, write_haystack: WriteFunc, write_needle: WriteFunc
    ) -> None:
        # The inverse comparison: LOCATE of a missing field is NULL, which no
        # comparison selects.
        w.write("LOCATE(")
        write_needle()
        w.write(", ")
        write_haystack()
        w.write(") <= 0")

    def affix_match_uses_like(self) -> bool:
        # LIKE ignores case, on a keyword too (name LIKE 'a%' selects Alice).
        # LOCATE compares exactly and takes its argument as it is.
        return False

    def write_starts_with(
        self, w: StringIO, write_str: WriteFunc, write_prefix: WriteFunc, *, negated: bool
    ) -> None:
        w.write("LOCATE(")
        write_prefix()
        w.write(", ")
        write_str()
        w.write(") != 1" if negated else ") = 1")

    def write_ends_with(
        self, w: StringIO, write_str: WriteFunc, write_suffix: WriteFunc, *, negated: bool
    ) -> None:
        # The suffix is a prefix of the reversed string. REVERSE counts
        # characters.
        w.write("LOCATE(REVERSE(")
        write_suffix()
        w.write("), REVERSE(")
        write_str()
        w.write(")) != 1" if negated else ")) = 1")

    def write_string_length(self, w: StringIO, write_expr: WriteFunc) -> None:
        # LENGTH counts UTF-8 bytes, and there is no CHAR_LENGTH or
        # CHARACTER_LENGTH ("unsupported method: CHAR_LENGTH"). So size() of a
        # string, and lastIndexOf(), which needs the length, are refused.
        raise _unsupported("the length of a string in characters")

    def write_substring_int(
        self, w: StringIO, write_expr: WriteFunc, *, grouped: bool
    ) -> None:
        # SUBSTRING takes INTEGER positions, and a CEL int is a LONG
        # ("substring function expected {[STRING,INTEGER],...}, but got
        # [STRING,LONG]"). The cast also keeps the value in one piece.
        w.write("CAST(")
        write_expr()
        w.write(" AS INT)")

    def casts_index_of_offset_sum(self) -> bool:
        # The branches of a CASE must have one type ("All result types of CASE
        # clause must be the same, but found [LONG, INTEGER]").
        return True

    def write_unary_minus(self, w: StringIO, write_operand: WriteFunc) -> None:
        # Unary minus of anything but a number literal does not parse ("err
        # find condition class com.alibaba.druid.sql.ast.expr.SQLUnaryExpr").
        w.write("0 - ")
        write_operand()

    def write_split(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc
    ) -> None:
        raise _unsupported("split()")

    def write_split_with_limit(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc, limit: int
    ) -> None:
        raise _unsupported("split()")

    def write_split_short(self, w: StringIO, write_str: WriteFunc, limit: int) -> None:
        raise _unsupported("split()")

    def write_join(
        self, w: StringIO, write_array: WriteFunc, write_delim: WriteFunc
    ) -> None:
        raise _unsupported("join()")

    def write_format(
        self, w: StringIO, fmt_string: str, write_args: list[WriteFunc]
    ) -> None:
        # The OpenSearch SQL function list has no FORMAT/printf.
        raise _unsupported("format()")

    # --- Comprehensions ---

    def write_unnest(self, w: StringIO, write_source: WriteFunc) -> None:
        # Unreachable: exists_as_field_predicate() is True, so no comprehension
        # is written as a subquery.
        write_source()

    def write_comprehension_exists(self, w: StringIO, write_body: WriteFunc) -> None:
        # Unreachable; see exists_as_field_predicate. EXISTS (SELECT * FROM
        # parent.field AS x WHERE ...) runs on the legacy engine only.
        raise _unsupported("a subquery over a list")

    def write_comprehension_not_exists(self, w: StringIO, write_body: WriteFunc) -> None:
        # Unreachable; see exists_as_field_predicate.
        raise _unsupported("all()")

    def exists_as_field_predicate(self) -> bool:
        # The plugin has no FROM over a literal list, and EXISTS over a field
        # runs only on the legacy engine, which rejects it over a multi-valued
        # field. A comparison of a multi-valued field with a constant matches
        # a document if any value matches, which is what exists() means.
        return True

    def write_nested_field(
        self, w: StringIO, write_field: WriteFunc, write_list: WriteFunc
    ) -> None:
        # The second argument names the nested field; without it the plugin
        # takes the parent of the field to be the nested field, which fails
        # for a field more than one step down.
        w.write("nested(")
        write_field()
        w.write(", ")
        write_list()
        w.write(")")

    def supports_subquery_expressions(self) -> bool:
        # The plugin allows a subquery only inside an EXISTS or IN predicate,
        # never as a value: exists_one(), map() and filter() are refused.
        return False

    def write_array_subquery_open(self, w: StringIO) -> None:
        # Unreachable: supports_subquery_expressions() is False.
        w.write("(SELECT ")

    def write_array_subquery_expr_close(self, w: StringIO) -> None:
        # Unreachable; see write_array_subquery_open.
        pass

    # --- Regex ---

    def convert_regex(self, re2_pattern: str) -> tuple[str, bool]:
        return convert_re2_to_opensearch(re2_pattern)

    # --- Struct ---

    def write_struct_open(self, w: StringIO) -> None:
        # OpenSearch SQL has no struct constructor.
        w.write("(")

    # --- Validation ---

    def max_identifier_length(self) -> int:
        # index.mapping.field_name_length.limit, whose default is 50,000 on
        # 3.5.0, counted for each segment of a path (conformance SPEC.md,
        # "Limits", "Column names").
        return _MAX_FIELD_NAME_LENGTH

    def reserved_words(self) -> frozenset[str]:
        return _OPENSEARCH_RESERVED

    def reserved_words_label(self) -> str:
        return "OpenSearch SQL"

    def validate_field_name(self, name: str) -> None:
        # Field names in an index mapping may contain other characters, but
        # identifiers are never quoted, so only bare identifiers are accepted.
        validate_sql_field_name(
            name,
            reserved=_OPENSEARCH_RESERVED,
            keyword_label="OpenSearch SQL",
            max_length=_MAX_FIELD_NAME_LENGTH,
        )

    def validate_column_name(self, name: str) -> None:
        self.validate_field_name(name)

    def validate_json_key(self, name: str) -> None:
        # A key is written bare, as a segment of a dotted path, which the
        # grammar reads as an identifier: the field-name rules apply to it
        # (conformance SPEC.md, "Reserved words", "JSON keys").
        self.validate_field_name(name)

    def validate_iteration_variable_name(self, name: str) -> None:
        # Characters and reserved words; no length limit for a name that is
        # not a field of the mapping.
        validate_sql_field_name(
            name,
            reserved=_OPENSEARCH_RESERVED,
            keyword_label="OpenSearch SQL",
        )

    # --- Capabilities ---

    def supports_native_arrays(self) -> bool:
        # OpenSearch has multi-valued fields, not arrays.
        return False

    def supports_jsonb(self) -> bool:
        return False

