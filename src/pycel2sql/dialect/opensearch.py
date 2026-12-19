"""OpenSearch SQL dialect implementation.

Ported from cel2sql Go (``dialect/opensearch``). OpenSearch SQL is the query
language of the OpenSearch SQL plugin (``POST _plugins/_sql``). Its grammar is
MySQL-flavoured, but it is a search engine, not a relational database: there
are no array values, no JSON functions, no array-building subqueries and no
user-managed indexes. Object fields are addressed by dot path (``a.b.c``) and
nested fields are queried PartiQL-style, with
``EXISTS (SELECT * FROM parent.nested AS n WHERE ...)``.

``OpenSearchDialect`` does not implement ``IndexAdvisor``: OpenSearch indexes
every mapped field itself, so ``analyze()`` returns no recommendations.
"""

from __future__ import annotations

from io import StringIO

from pycel2sql._errors import UnsupportedDialectFeatureError
from pycel2sql._utils import _validate_regex_common, validate_sql_field_name
from pycel2sql.dialect._base import Dialect, WriteFunc

# The keywords of the OpenSearch SQL grammar (OpenSearchSQLLexer.g4) that
# cannot be used as a bare identifier. The grammar's keywordsCanBeId rule lets
# function names such as nested, score, query and type-ish words such as host
# or message be used as field names, so those are deliberately absent.
_OPENSEARCH_RESERVED: set[str] = {
    "all", "and", "as", "asc", "between",
    "boolean", "by", "case", "cast", "cross",
    "date", "datetime", "day", "delete", "desc",
    "describe", "distinct", "double", "else", "end",
    "escape", "exists", "false", "first", "float",
    "from", "group", "having", "hour", "in",
    "inner", "int", "integer", "interval", "is",
    "join", "last", "left", "like", "limit",
    "long", "match", "microsecond", "minus", "minute",
    "missing", "month", "natural", "not", "null",
    "nulls", "on", "or", "order", "outer",
    "over", "partition", "quarter", "regexp", "right",
    "second", "select", "show", "string", "then",
    "time", "timestamp", "true", "union", "using",
    "week", "when", "where", "year",
}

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


def convert_re2_to_opensearch(re2_pattern: str) -> tuple[str, bool]:
    """Validate an RE2 pattern for OpenSearch SQL's ``REGEXP``.

    The SQL plugin evaluates ``REGEXP`` with ``java.util.regex.Pattern``, a
    superset of the safe RE2 subset accepted here: ``\\d``, ``\\w``, ``\\s``,
    ``\\b``, ``(?:...)`` and an inline ``(?i)`` all work unchanged, so the
    pattern passes through as-is. Like Spark, a leading ``(?i)`` stays inline
    (the Java engine honours it), so ``case_insensitive`` is always False; the
    flag is only taken off for validation.
    """
    to_validate = re2_pattern[4:] if re2_pattern.startswith("(?i)") else re2_pattern
    _validate_regex_common(to_validate)
    return re2_pattern, False


class OpenSearchDialect(Dialect):
    """OpenSearch SQL dialect for CEL-to-SQL conversion."""

    TYPE_MAP = _TYPE_MAP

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

    def write_regex_match(
        self, w: StringIO, write_target: WriteFunc, pattern: str, case_insensitive: bool
    ) -> None:
        # The plugin's REGEXP returns an integer, not a boolean, so a bare
        # REGEXP in WHERE fails with "wrong result type instead of boolean";
        # the comparison makes it a predicate. The pattern keeps any inline
        # (?i) flag, which the Java regex engine honours.
        w.write("(")
        write_target()
        w.write(" REGEXP ")
        self.write_string_literal(w, pattern)
        w.write(") = 1")

    def write_regex_match_expr(
        self, w: StringIO, write_target: WriteFunc, write_pattern: WriteFunc
    ) -> None:
        w.write("(")
        write_target()
        w.write(" REGEXP ")
        write_pattern()
        w.write(") = 1")

    def write_boolean_field_predicate(self, w: StringIO, write_field: WriteFunc) -> None:
        # The SQL plugin silently ignores a bare boolean column used as a
        # predicate (every document matches) and rejects NOT column, so the
        # comparison is always spelled out.
        write_field()
        w.write(" = true")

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

    def write_cast_to_numeric(self, w: StringIO, write_expr: WriteFunc) -> None:
        # Object sub-fields are typed by the index mapping, so a JSON number
        # needs no coercion: write_json_number gives (x.k).
        write_expr()

    def write_epoch_extract(self, w: StringIO, write_expr: WriteFunc) -> None:
        # The plugin's UNIX_TIMESTAMP returns a double.
        w.write("CAST(UNIX_TIMESTAMP(")
        write_expr()
        w.write(") AS LONG)")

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

    def write_empty_typed_array(self, w: StringIO, type_name: str) -> None:
        # x IN (NULL) is never true, which matches membership in an empty list.
        w.write("(NULL)")

    # --- JSON ---

    def write_json_field_access(
        self, w: StringIO, write_base: WriteFunc, field_name: str, is_final: bool
    ) -> None:
        # object and flat_object sub-fields are addressed by dot path, whether
        # or not the access is the last step of the path.
        self.validate_field_name(field_name)
        write_base()
        w.write(f".{field_name}")

    def write_json_existence(
        self, w: StringIO, is_jsonb: bool, field_name: str, write_base: WriteFunc
    ) -> None:
        # OpenSearch does not tell a missing field from one set to null.
        self.validate_field_name(field_name)
        write_base()
        w.write(f".{field_name} IS NOT NULL")

    def write_json_path_existence(
        self, w: StringIO, is_jsonb: bool, write_base: WriteFunc, keys: list[str]
    ) -> None:
        for key in keys:
            self.validate_field_name(key)
        write_base()
        for key in keys:
            w.write(f".{key}")
        w.write(" IS NOT NULL")

    def write_json_array_elements(
        self, w: StringIO, is_jsonb: bool, as_text: bool, write_expr: WriteFunc
    ) -> None:
        # The source of a comprehension over a nested field is the field
        # itself: `parent.field AS alias`, which the plugin rewrites to a
        # nested query.
        write_expr()

    def write_json_array_length(self, w: StringIO, write_expr: WriteFunc) -> None:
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

    def write_date_arithmetic(
        self,
        w: StringIO,
        op: str,
        write_date: WriteFunc,
        write_dur: WriteFunc,
    ) -> None:
        # A DATE or DATETIME operand keeps the infix form:
        # birthday + INTERVAL 1 MONTH.
        write_date()
        w.write(f" {op} ")
        write_dur()

    # --- String Functions ---

    def write_contains(
        self, w: StringIO, write_haystack: WriteFunc, write_needle: WriteFunc
    ) -> None:
        w.write("LOCATE(")
        write_needle()
        w.write(", ")
        write_haystack()
        w.write(") > 0")

    def write_split(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc
    ) -> None:
        raise _unsupported("split()")

    def write_split_with_limit(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc, limit: int
    ) -> None:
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
        # A nested field is iterated as `parent.field AS alias`, with no table
        # function.
        write_source()

    def write_comprehension_exists(self, w: StringIO, write_body: WriteFunc) -> None:
        # The form the plugin documents for nested fields and rewrites to a
        # nested query.
        w.write("EXISTS (SELECT * FROM ")
        write_body()
        w.write(")")

    def write_comprehension_not_exists(self, w: StringIO, write_body: WriteFunc) -> None:
        # NOT EXISTS itself is accepted, but the body of all() is
        # WHERE NOT (<predicate>), and the plugin's nested-query handler
        # rejects NOT inside the subquery, so the form can never run.
        raise _unsupported("all() (NOT inside a nested subquery)")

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
        # OpenSearch documents no identifier length limit.
        return 0

    def validate_field_name(self, name: str) -> None:
        # Field names in an index mapping may contain other characters, but
        # identifiers are never quoted, so only bare identifiers are accepted.
        validate_sql_field_name(
            name,
            reserved=_OPENSEARCH_RESERVED,
            keyword_label="OpenSearch SQL",
        )

    def validate_column_name(self, name: str) -> None:
        self.validate_field_name(name)

    # --- Capabilities ---

    def supports_native_arrays(self) -> bool:
        # OpenSearch has multi-valued fields, not arrays.
        return False

    def supports_jsonb(self) -> bool:
        return False

