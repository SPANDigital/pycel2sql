"""Apache Spark SQL dialect implementation.

Ported from cel2sql Go (PR #117) and cel2sql4j (PR #10). Spark runs on the JVM
and uses ``java.util.regex.Pattern``, so the regex translator is mostly a
passthrough. Spark has no separate JSONB type — JSON fields are accessed via
``get_json_object``; arrays use the native ``ARRAY<T>`` type with
``array_contains`` / ``size``, and a comprehension is a higher-order function
(``exists``, ``forall``, ``filter``, ``transform``; see
``comprehensions_as_lambdas``).

Spark indexing is storage-layer-specific (Delta Z-order vs Iceberg sort vs
plain Parquet) and not portable as a single set of SQL recommendations. For
this reason ``SparkDialect`` deliberately does NOT implement ``IndexAdvisor``;
``get_index_advisor()`` returns None for Spark, and ``analyze()`` produces an
empty recommendation list.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from io import StringIO

from pycel2sql import _reserved_words
from pycel2sql._errors import (
    InvalidFieldNameError,
    InvalidRegexPatternError,
    UnsupportedDialectFeatureError,
)
from pycel2sql._utils import (
    BRACES_COUNT_ONLY,
    check_re2_syntax,
    check_regex_backreference,
    check_regex_bracket_sets,
    check_regex_braces,
    check_regex_inline_flags,
    check_regex_quoted_text,
    has_nested_quantifier,
    has_quantified_alternation,
    mask_regex_literals,
)
from pycel2sql.dialect._base import (
    check_json_path_key,
    Dialect,
    WriteFunc,
    is_json_list_step,
    json_list_step,
    json_path,
    json_path_has_list_step,
    value_may_be_null,
)

# The dialect's reserved words: conformance SPEC.md, appendix "Reserved
# words" (generated into pycel2sql._reserved_words).
_SPARK_RESERVED = _reserved_words.SPARK

_FIELD_NAME_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")

# CEL type name -> Spark SQL type name.
_TYPE_MAP: dict[str, str] = {
    "bool": "BOOLEAN",
    "bytes": "BINARY",
    "double": "DOUBLE",
    "int": "BIGINT",
    "uint": "BIGINT",
    "string": "STRING",
}

# Lowercased element-type aliases for write_empty_typed_array.
_SPARK_ELEMENT_TYPE_MAP: dict[str, str] = {
    "text": "STRING",
    "string": "STRING",
    "varchar": "STRING",
    "char": "STRING",
    "int": "BIGINT",
    "integer": "BIGINT",
    "bigint": "BIGINT",
    "int64": "BIGINT",
    "long": "BIGINT",
    "double": "DOUBLE",
    "float": "DOUBLE",
    "real": "DOUBLE",
    "float64": "DOUBLE",
    "boolean": "BOOLEAN",
    "bool": "BOOLEAN",
    "bytes": "BINARY",
    "bytea": "BINARY",
    "blob": "BINARY",
    "binary": "BINARY",
}

# Regex limits — same numbers as DuckDB / Postgres regex helpers.
_MAX_PATTERN_LENGTH = 500
_MAX_GROUPS = 20
_MAX_NESTING_DEPTH = 10

_NESTED_QUANTIFIERS_RE = re.compile(r"[*+][*+]")
# Captures the flag-letter set inside a `(?<flags>)` or `(?<flags>:` group.
_INLINE_FLAG_GROUP_RE = re.compile(r"\(\?([a-zA-Z]+)[:)]")


def _spark_element_type(type_name: str) -> str:
    return _SPARK_ELEMENT_TYPE_MAP.get(type_name.lower(), type_name.upper())


def _validate_spark_field_name(name: str) -> None:
    if not name:
        raise InvalidFieldNameError(
            "field name cannot be empty",
            "empty field name provided",
        )
    if not _FIELD_NAME_RE.match(name):
        raise InvalidFieldNameError(
            "invalid field name format",
            f"field name '{name}' must start with a letter or underscore and "
            "contain only alphanumeric characters and underscores",
        )
    if name.lower() in _SPARK_RESERVED:
        raise InvalidFieldNameError(
            "field name is a reserved SQL keyword",
            f"field name '{name}' is a reserved Spark SQL keyword",
        )


def _max_nesting_depth(masked: str) -> int:
    """The deepest group nesting of a pattern masked by mask_regex_literals."""
    max_depth = 0
    current = 0
    for ch in masked:
        if ch == "(":
            current += 1
            max_depth = max(max_depth, current)
        elif ch == ")":
            current -= 1
    return max_depth


def _convert_re2_to_spark(pattern: str) -> tuple[str, bool]:
    """Validate an RE2-style regex pattern and pass it through to Spark.

    Spark uses java.util.regex which handles inline ``(?i)`` natively, so the
    returned ``case_insensitive`` flag is always False — the pattern is emitted
    verbatim and the engine honours any inline flag.
    """
    if len(pattern) > _MAX_PATTERN_LENGTH:
        raise InvalidRegexPatternError(
            "invalid pattern in expression",
            f"pattern length {len(pattern)} exceeds limit of "
            f"{_MAX_PATTERN_LENGTH} characters",
        )
    check_regex_quoted_text(pattern, "invalid pattern in expression")
    check_regex_backreference(pattern, "invalid pattern in expression")
    # ICU and Java read [ and && in a bracket expression as a nested class
    # and an intersection; checked before Python's re reads the pattern,
    # which warns of a nested set.
    check_regex_bracket_sets(pattern, "invalid pattern in expression")
    try:
        re.compile(pattern)
    except re.error as e:
        raise InvalidRegexPatternError(
            "invalid pattern in expression",
            f"regex pattern does not compile: {e}",
        ) from e
    # The structural checks read the pattern with each bracket expression
    # and escape as one ordinary character (mask_regex_literals): a ) inside
    # [...] does not close a group, and ([)*a]+)+b is ([...]+)+b.
    masked = mask_regex_literals(pattern)
    if "(?=" in masked or "(?!" in masked:
        raise InvalidRegexPatternError(
            "invalid pattern in expression",
            "lookahead assertions (?=...), (?!...) are not supported in Spark regex",
        )
    if "(?<=" in masked or "(?<!" in masked:
        raise InvalidRegexPatternError(
            "invalid pattern in expression",
            "lookbehind assertions (?<=...), (?<!...) are not supported in Spark regex",
        )
    if "(?P<" in masked:
        raise InvalidRegexPatternError(
            "invalid pattern in expression",
            "named capture groups (?P<name>...) are not supported in Spark regex",
        )
    # A flag group only at the start (a leading (?i) stays in the pattern),
    # no extended mode, and every { opens a well-formed count: Java rejects
    # any other brace ("Illegal repetition").
    check_regex_inline_flags(
        masked[4:] if masked.startswith("(?i)") else masked, "invalid pattern in expression"
    )
    check_regex_braces(masked, BRACES_COUNT_ONLY, "invalid pattern in expression")
    if _NESTED_QUANTIFIERS_RE.search(masked):
        raise InvalidRegexPatternError(
            "invalid pattern in expression",
            "regex contains catastrophic nested quantifiers that could cause ReDoS",
        )
    if has_nested_quantifier(masked):
        raise InvalidRegexPatternError(
            "invalid regex pattern",
            "regex contains catastrophic nested quantifiers that could cause ReDoS",
        )
    if masked.count("(") > _MAX_GROUPS:
        raise InvalidRegexPatternError(
            "invalid pattern in expression",
            f"regex contains more than {_MAX_GROUPS} capture groups",
        )
    if has_quantified_alternation(masked):
        raise InvalidRegexPatternError(
            "invalid pattern in expression",
            "regex contains quantified alternation that could cause ReDoS",
        )
    if _max_nesting_depth(masked) > _MAX_NESTING_DEPTH:
        raise InvalidRegexPatternError(
            "invalid pattern in expression",
            f"nesting depth exceeds limit of {_MAX_NESTING_DEPTH}",
        )
    # Reject any inline flag group whose flag-letter set contains anything
    # other than `i`. This catches combined groups like `(?im)` / `(?mi)` /
    # `(?ix:...)` that the previous substring-only check missed. The `(?-...)`
    # flag-clear form is rejected too because the regex matches its leading
    # `(?` followed by letters; a literal `(?-i)` (no letters before `-`) is
    # caught by the explicit `(?-` substring check.
    for match in _INLINE_FLAG_GROUP_RE.finditer(masked):
        flags = match.group(1)
        if any(f != "i" for f in flags):
            raise InvalidRegexPatternError(
                "invalid pattern in expression",
                "inline flags other than (?i) are not supported in Spark regex",
            )
    if "(?-" in masked:
        raise InvalidRegexPatternError(
            "invalid pattern in expression",
            "inline flags other than (?i) are not supported in Spark regex",
        )
    check_re2_syntax(pattern, "invalid pattern in expression")
    return pattern, False


# An optionally signed run of digits, as the converter writes an integer literal.
_INTEGER_LITERAL_RE = re.compile(r"-?[0-9]+")


_CORRUPT_RECORD_FIELD = "_corrupt_record"


def struct_schema_options(outermost_field: str) -> str:
    """The third argument of ``from_json`` with a struct schema whose
    outermost field is ``outermost_field``, with its leading comma, or "".
    ``from_json`` takes a field named ``_corrupt_record`` for the column of
    corrupt records and refuses the schema unless it is a nullable STRING, so
    that column is renamed ``-``, no key (conformance SPEC.md, "``has()`` on
    BigQuery and Spark", "``_corrupt_record``"; 3.5.3 and 4.3.0)."""
    if outermost_field == _CORRUPT_RECORD_FIELD:
        return ", map('columnNameOfCorruptRecord', '-')"
    return ""

class SparkDialect(Dialect):
    """Apache Spark SQL dialect for CEL-to-SQL conversion."""

    TYPE_MAP = _TYPE_MAP

    # --- Literals ---

    def write_string_literal(self, w: StringIO, value: str) -> None:
        # Spark SQL treats a backslash inside a quoted string as an escape
        # character unless spark.sql.parser.escapedStringLiterals is set, which
        # it is not by default. The quote is written with a backslash and not
        # by doubling it: before Spark 4.1 two adjacent quotes end one literal
        # and begin another, which silently drops the apostrophe. Backslashes
        # are doubled first, so a value ending in a backslash cannot swallow
        # the closing quote.
        escaped = value.replace("\\", "\\\\").replace("'", "\\'")
        w.write(f"'{escaped}'")

    def write_bytes_literal(self, w: StringIO, value: bytes) -> None:
        hex_str = value.hex().upper()
        w.write(f"X'{hex_str}'")

    def write_param_placeholder(self, w: StringIO, param_index: int) -> None:
        # Spark JDBC uses positional ? placeholders.
        w.write("?")

    # --- Operators ---

    def write_string_concat(
        self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc
    ) -> None:
        # concat() works in all Spark versions; the || operator was added in 3.0+.
        w.write("concat(")
        write_lhs()
        w.write(", ")
        write_rhs()
        w.write(")")

    def write_regex_match(
        self, w: StringIO, write_target: WriteFunc, pattern: str, case_insensitive: bool
    ) -> None:
        # Spark regex uses Java pattern syntax; (?i) inline flag is honoured by
        # the engine, so the case_insensitive flag is always False here (folded
        # into the pattern by _convert_re2_to_spark).
        write_target()
        w.write(" RLIKE ")
        self.write_string_literal(w, pattern)

    def write_regex_match_expr(
        self, w: StringIO, write_target: WriteFunc, write_pattern: WriteFunc
    ) -> None:
        write_target()
        w.write(" RLIKE ")
        write_pattern()

    def write_null_safe_ne(self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc) -> None:
        # <=> is the null-safe equality.
        w.write("NOT (")
        write_lhs()
        w.write(" <=> ")
        write_rhs()
        w.write(")")

    def write_null_safe_eq(self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc) -> None:
        write_lhs()
        w.write(" <=> ")
        write_rhs()

    def write_like_escape(self, w: StringIO) -> None:
        w.write(" ESCAPE '\\\\'")

    def write_array_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        w.write("array_contains(")
        write_array()
        w.write(", ")
        write_elem()
        w.write(")")

    # --- Type Casting ---

    def int_division_operator(self) -> str | None:
        return "div"

    def write_cast_to_numeric(self, w: StringIO, write_expr: WriteFunc) -> None:
        # Spark has no postfix `::TYPE` cast; arithmetic coercion `+ 0` works
        # (same trick MySQL/SQLite use), forcing string→number coercion.
        write_expr()
        w.write(" + 0")

    def write_epoch_extract(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("UNIX_TIMESTAMP(")
        write_expr()
        w.write(")")

    def write_timestamp_cast(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("CAST(")
        write_expr()
        w.write(" AS TIMESTAMP)")

    # --- Arrays ---

    def write_array_literal_open(self, w: StringIO) -> None:
        w.write("array(")

    def write_array_literal_close(self, w: StringIO) -> None:
        w.write(")")

    def write_array_length(
        self, w: StringIO, dimension: int, write_expr: WriteFunc
    ) -> None:
        if dimension > 1:
            raise UnsupportedDialectFeatureError(
                "multi-dimensional array length is not supported in Spark",
                f"Spark dialect does not support multi-dimensional array "
                f"length (dimension={dimension})",
            )
        # array_size(NULL) is NULL whatever the settings (size(NULL) is -1
        # without ANSI mode); COALESCE converts that to 0.
        w.write("COALESCE(array_size(")
        write_expr()
        w.write("), 0)")

    def write_split_length(self, w: StringIO, write_split: WriteFunc) -> None:
        # The length of a list is array_size() (Spark 3.3 or later): NULL for
        # a NULL array whatever the settings, where size() is -1 without ANSI
        # mode (conformance SPEC.md, "NULL list columns").
        w.write("array_size(")
        write_split()
        w.write(")")

    def write_list_index(
        self, w: StringIO, write_array: WriteFunc, write_index: WriteFunc
    ) -> None:
        # get(L, i) counts from 0 and is NULL past the end with and without
        # ANSI mode; L[i] fails the whole query there (INVALID_ARRAY_INDEX).
        # Spark 3.4 or later.
        w.write("get(")
        write_array()
        w.write(", ")
        write_index()
        w.write(")")

    def subscript_is_call(self) -> bool:
        return True

    def write_list_index_const(
        self, w: StringIO, write_array: WriteFunc, index: int
    ) -> None:
        w.write("get(")
        write_array()
        w.write(f", {index})")

    def write_empty_typed_array(self, w: StringIO, type_name: str) -> None:
        w.write(f"CAST(array() AS ARRAY<{_spark_element_type(type_name)}>)")

    # --- JSON ---

    def write_json_field_access(
        self, w: StringIO, write_base: WriteFunc, field_name: str, is_final: bool
    ) -> None:
        check_json_path_key(field_name)
        # Spark's get_json_object always returns a string; the same function is
        # used for both intermediate and final access (no JSON_QUERY equivalent).
        escaped = field_name.replace("'", "''")
        w.write("get_json_object(")
        write_base()
        w.write(f", '$.{escaped}')")

    def write_json_path(
        self, w: StringIO, write_base: WriteFunc, keys: list[str]
    ) -> None:
        # One path, get_json_object(x, '$.a.b'): a nested get_json_object
        # reads the inner string's text as JSON, so a JSON string whose text
        # is an object would have fields (conformance SPEC.md, "JSON lists").
        w.write("get_json_object(")
        write_base()
        w.write(", ")
        self.write_json_path_sql(w, keys)
        w.write(")")

    def write_json_path_concat(self, w: StringIO, segments: list[str | WriteFunc]) -> None:
        # concat() of the parts: get_json_object and variant_get take a
        # computed path (3.5.3 and 4.3.0).
        w.write("concat(")
        for n, segment in enumerate(segments):
            if n:
                w.write(", ")
            if isinstance(segment, str):
                w.write(f"'{segment}'")
            else:
                segment()
        w.write(")")

    def list_index_int_type(self) -> str:
        return "INT"

    def write_json_index_number(
        self,
        w: StringIO,
        write_base: WriteFunc,
        keys: list[str],
        is_jsonb: bool,
        write_text: WriteFunc,
    ) -> None:
        # from_json of a DOUBLE field is NULL for a string, a null and a
        # missing key, where get_json_object reads the string "0" as 0
        # (conformance SPEC.md, "An index into a JSON list").
        if not keys or json_path_has_list_step(keys):
            raise UnsupportedDialectFeatureError(
                "a list index read from a JSON list element is not supported by this dialect",
                "SparkDialect reads an index from JSON only through keys",
            )
        for key in keys:
            check_json_path_key(key)
        schema = "DOUBLE"
        for key in reversed(keys):
            schema = f"STRUCT<`{key}`: {schema}>"
        w.write("from_json(")
        write_base()
        w.write(f", '{schema}'{struct_schema_options(keys[0])})")
        for key in keys:
            w.write(f".`{key}`")

    def write_json_read_null_test(
        self, w: StringIO, is_jsonb: bool, *, missing_is_null: bool = False
    ) -> None:
        w.write("schema_of_variant(NULL) = 'VOID'" if missing_is_null else "is_variant_null(NULL)")

    def write_json_path_as_json(
        self, w: StringIO, write_base: WriteFunc, keys: list[str]
    ) -> None:
        # One path, as in write_json_path; get_json_object gives an object or
        # a list as JSON text.
        self.write_json_path(w, write_base, keys)

    def write_json_list_index(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], index: int
    ) -> None:
        path = json_path(keys)
        w.write("get_json_object(")
        write_base()
        w.write(f", '{path}[{index}]')")

    def json_column_membership_needs_guard(self) -> bool:
        # array_contains(from_json(NULL, ...), x) is NULL.
        return False

    def json_uint_type(self) -> str | None:
        return "DECIMAL(20, 0)"

    def uint_division_operator(self) -> str | None:
        # div of a DECIMAL is a BIGINT, which wraps around above 2^63 - 1
        # with and without ANSI mode.
        raise UnsupportedDialectFeatureError(
            "division of a JSON uint is not supported by Spark dialect",
            "Spark's div of a DECIMAL(20, 0) is a BIGINT, which wraps around above 2^63 - 1",
        )

    def write_json_existence(
        self, w: StringIO, is_jsonb: bool, field_name: str, write_base: WriteFunc
    ) -> None:
        check_json_path_key(field_name)
        self.write_json_path_existence(w, is_jsonb, write_base, [field_name])

    def write_json_path_existence(
        self, w: StringIO, is_jsonb: bool, write_base: WriteFunc, keys: list[str]
    ) -> None:
        # get_json_object gives NULL for a key whose value is JSON null, so the
        # key is looked up among the keys of its parent object (the
        # conformance suite's SPEC.md, "has() on BigQuery and Spark"). For one
        # key the parent is the value itself, and json_object_keys is NULL
        # where it is not an object. For a path the parent is read with
        # from_json from the root, each key before the last a struct field
        # and the parent a map, a list index an ARRAY and get(): NULL wherever
        # the parent is missing or not an object, as CEL fails there (a string
        # holding object text included, which get_json_object would read as
        # an object).
        for key in keys:
            check_json_path_key(key)
        last = keys[-1].replace("'", "''")
        if len(keys) == 1:
            w.write("array_contains(json_object_keys(")
            write_base()
            w.write(f"), '{last}')")
            return
        parent = keys[:-1]
        # After a list index the root is the element at the last index, read
        # with get_json_object and parsed by itself; the form is NULL unless
        # get_json_object finds the parent, which it does only through lists
        # and objects (conformance SPEC.md, "has() on BigQuery and Spark").
        steps = [i for i, key in enumerate(parent) if is_json_list_step(key)]
        element = steps[-1] + 1 if steps else 0
        inside = parent[element:]
        if steps and not inside:
            # The key is read off the list element itself, which Spark has no
            # exact test for: get_json_object gives a string element without
            # its quotes, so the string "{\"b\":null}" would read as an
            # object holding b, where CEL fails.
            raise UnsupportedDialectFeatureError(
                "has() of a key of a JSON list element is not supported by this dialect",
                "SparkDialect has no exact test for a key read directly off a list element",
            )
        schema = "MAP<STRING, STRING>"
        for key in reversed(inside):
            schema = f"STRUCT<`{key}`: {schema}>"
        if steps:
            w.write("CASE WHEN get_json_object(")
            write_base()
            w.write(", ")
            self.write_json_path_sql(w, parent)
            w.write(") IS NOT NULL THEN ")
        w.write("map_contains_key(from_json(")
        if steps:
            w.write("get_json_object(")
            write_base()
            w.write(", ")
            self.write_json_path_sql(w, parent[:element])
            w.write(")")
        else:
            write_base()
        w.write(f", '{schema}'{struct_schema_options(inside[0])})")
        for key in inside:
            w.write(f".`{key}`")
        w.write(f", '{last}')")
        if steps:
            w.write(" END")

    def supports_has_on_json_loop_element(self) -> bool:
        # from_json(..., 'ARRAY<STRING>') gives the string "{\"a\":{}}" and
        # the object {"a":{}} the same text, and a lambda has no path for
        # get_json_object (3.5.3 and 4.3.0).
        return False

    def map_key_membership_is_call(self) -> bool:
        return True

    def write_dyn_json_membership(
        self,
        w: StringIO,
        write_elem: WriteFunc,
        write_base: WriteFunc,
        keys: list[str],
        is_jsonb: bool,
        write_list_form: Callable[[WriteFunc], None],
        *,
        coalesce: bool,
        map_only: bool,
        element_type: str | None = None,
        element_test: str | None = None,
    ) -> None:
        # The value is read with from_json from the root of the path, once
        # as a list and once as a map, each NULL for any other value (3.5.3
        # and 4.3.0); after a list index the root is the element, read with
        # get_json_object under the test that the key after the index is
        # there, as for has() (conformance SPEC.md, "Membership in a dyn
        # value").
        for key in keys:
            check_json_path_key(key)
        steps = [i for i, key in enumerate(keys) if is_json_list_step(key)]
        element = steps[-1] + 1 if steps else 0
        inside = keys[element:]
        if steps and not inside:
            # The value is the list element itself: get_json_object gives a
            # string element holding JSON text as that text, which from_json
            # would read as a list or an object, where CEL fails
            # (key_chains/index_in: the suite gives no Spark form).
            raise UnsupportedDialectFeatureError(
                "membership in a JSON list element is not supported by this dialect",
                "SparkDialect has no exact test for a value read at a trailing list index",
            )

        def write_root() -> None:
            if steps:
                w.write("get_json_object(")
                write_base()
                w.write(", ")
                self.write_json_path_sql(w, keys[:element])
                w.write(")")
            else:
                write_base()

        def write_read(leaf: str) -> None:
            schema = leaf
            for key in reversed(inside):
                schema = f"STRUCT<`{key}`: {schema}>"
            w.write("from_json(")
            write_root()
            options = struct_schema_options(inside[0]) if inside else ""
            w.write(f", '{schema}'{options})")
            for key in inside:
                w.write(f".`{key}`")

        def write_map_test() -> None:
            if value_may_be_null(write_elem):
                # A NULL column is in no map: FALSE, where map_contains_key
                # is NULL; NULL for a value that is not a map.
                w.write("COALESCE(map_contains_key(")
                write_read("MAP<STRING, STRING>")
                w.write(", ")
                write_elem()
                w.write("), CASE WHEN ")
                write_read("MAP<STRING, STRING>")
                w.write(" IS NOT NULL THEN FALSE END)")
                return
            w.write("map_contains_key(")
            write_read("MAP<STRING, STRING>")
            w.write(", ")
            write_elem()
            w.write(")")

        tested = bool(steps and inside)
        if tested:
            w.write("CASE WHEN get_json_object(")
            write_base()
            w.write(", ")
            self.write_json_path_sql(w, keys[: element + 1])
            w.write(") IS NOT NULL THEN ")
        if map_only:
            write_map_test()
        else:
            w.write("CASE WHEN ")
            write_read("ARRAY<STRING>")
            w.write(" IS NOT NULL THEN ")
            if coalesce:
                w.write("COALESCE(")
            w.write("array_contains(")
            write_read("ARRAY<STRING>")
            w.write(", ")
            write_elem()
            w.write(")")
            if coalesce:
                w.write(", FALSE)")
            w.write(" ELSE ")
            write_map_test()
            w.write(" END")
        if tested:
            w.write(" END")

    def json_path_existence_is_case(self, keys: list[str]) -> bool:
        return json_path_has_list_step(keys[:-1])

    def json_list_concat_makes_text_elements(self) -> bool:
        return True

    def json_list_native_element_types(self) -> frozenset[str]:
        return frozenset({"int", "double"})

    def write_json_list_concat_operand(
        self,
        w: StringIO,
        write_array: WriteFunc,
        *,
        is_jsonb: bool,
        element_type: str = "string",
    ) -> None:
        number_type = {"int": "BIGINT", "double": "DOUBLE"}.get(element_type)
        if number_type is None:
            self.write_json_array_as_list(w, write_array)
            return
        w.write("from_json(")
        write_array()
        w.write(f", 'ARRAY<{number_type}>')")

    def write_json_array_elements(
        self, w: StringIO, is_jsonb: bool, as_text: bool, write_expr: WriteFunc
    ) -> None:
        # Element type is fixed to STRING; numeric comparisons coerce via
        # write_cast_to_numeric.
        w.write("EXPLODE(from_json(")
        write_expr()
        w.write(", 'ARRAY<STRING>'))")

    def write_json_array_length(
        self, w: StringIO, write_expr: WriteFunc, *, is_jsonb: bool = True
    ) -> None:
        # array_size(NULL) is NULL, so a missing list is not 0 (size(NULL) is
        # -1 without ANSI mode).
        w.write("array_size(from_json(")
        write_expr()
        w.write(", 'ARRAY<STRING>'))")

    def write_json_null_test(
        self,
        w: StringIO,
        write_base: WriteFunc,
        keys: list[str],
        is_jsonb: bool,
        *,
        missing_is_null: bool = False,
    ) -> None:
        # Spark 4.0 or later. is_variant_null() is true for a JSON null and
        # false for a missing key, where the CASE takes the ELSE, which is
        # NULL there. Where the test must be NULL for a missing key, it is
        # schema_of_variant(...) = 'VOID' (conformance SPEC.md, "Two values
        # that can be null").
        self._write_variant_null_test(
            w, write_base, lambda: self.write_json_path_sql(w, keys), missing_is_null
        )

    def write_json_list_index_null_test(
        self,
        w: StringIO,
        write_base: WriteFunc,
        keys: list[str],
        index: int,
        is_jsonb: bool,
        *,
        missing_is_null: bool = False,
    ) -> None:
        # Spark 4.0 or later, as write_json_null_test.
        full = [*keys, json_list_step(index)]
        self._write_variant_null_test(
            w, write_base, lambda: self.write_json_path_sql(w, full), missing_is_null
        )

    @staticmethod
    def _write_variant_null_test(
        w: StringIO, write_base: WriteFunc, write_path: WriteFunc, missing_is_null: bool
    ) -> None:
        if missing_is_null:
            w.write("schema_of_variant(variant_get(parse_json(")
            write_base()
            w.write("), ")
            write_path()
            w.write(")) = 'VOID'")
        else:
            w.write("is_variant_null(variant_get(parse_json(")
            write_base()
            w.write("), ")
            write_path()
            w.write("))")

    def json_array_membership_needs_coalesce(self) -> bool:
        # array_contains is NULL when the array or the value is NULL, and for
        # an array that holds a NULL and not the value: guarded, then
        # COALESCE(..., FALSE) (conformance SPEC.md, "NULL columns").
        return True

    def write_json_array_membership(
        self, w: StringIO, json_func: str, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        # Now that the converter supplies the candidate element, Spark can build
        # a proper boolean predicate: array_contains(from_json(arr, ...), elem).
        w.write("array_contains(from_json(")
        write_array()
        w.write(", 'ARRAY<STRING>'), ")
        write_elem()
        w.write(")")

    def write_nested_json_array_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        w.write("array_contains(from_json(")
        write_array()
        w.write(", 'ARRAY<STRING>'), ")
        write_elem()
        w.write(")")

    # --- Timestamps ---
    # write_duration: inherits the base `INTERVAL <n> <unit>` default.

    def write_interval(
        self, w: StringIO, write_value: WriteFunc, unit: str
    ) -> None:
        # Spark accepts `INTERVAL <n> <unit>` only when the quantity is a
        # literal; `INTERVAL n HOUR` with a column or expression does not
        # parse. Any other expression is multiplied by a one-unit interval.
        start = w.tell()
        write_value()
        quantity = w.getvalue()[start:]
        w.seek(start)
        w.truncate()
        if _INTEGER_LITERAL_RE.fullmatch(quantity):
            w.write(f"INTERVAL {quantity} {unit}")
        else:
            w.write(f"({quantity}) * INTERVAL 1 {unit}")

    def duration_total_is_integer(self) -> bool:
        return True

    def write_duration_total(
        self, w: StringIO, unit: str, write_duration: WriteFunc, *, compound: bool
    ) -> None:
        # Spark has no length of a day-time interval: the epoch moved by d, in
        # microseconds, is its length, whatever the session time zone.
        w.write("unix_micros(timestamp_micros(0) + ")
        if compound:
            w.write("(")
        write_duration()
        if compound:
            w.write(")")
        w.write(f") div {self._DURATION_MICROS[unit]}")

    def write_extract(
        self,
        w: StringIO,
        part: str,
        write_expr: WriteFunc,
        write_tz: WriteFunc | None,
    ) -> None:
        # Spark has no AT TIME ZONE: the local time in a zone is
        # from_utc_timestamp(x, zone), which assumes a UTC session.
        def write_local() -> None:
            if write_tz is None:
                write_expr()
                return
            w.write("from_utc_timestamp(")
            write_expr()
            w.write(", ")
            write_tz()
            w.write(")")

        # Spark dayofweek() returns 1=Sunday..7=Saturday; CEL convention is
        # 0=Sunday..6=Saturday. Adjust by subtracting 1.
        if part == "DOW":
            w.write("(dayofweek(")
            write_local()
            w.write(") - 1)")
            return
        if part == "SECOND":
            # EXTRACT(SECOND ...) is "the seconds field, including fractional
            # parts" on Spark; second() is the whole second, CEL's getSeconds().
            w.write("second(")
            write_local()
            w.write(")")
            return
        if part == "MILLISECONDS":
            # Spark's EXTRACT has no millisecond field (its fields end at
            # SECOND), and no other form has been run on Spark. Refuse rather
            # than emit SQL that is not known to work.
            raise UnsupportedDialectFeatureError(
                "getMilliseconds() is not supported by Spark dialect",
                "Spark EXTRACT has no millisecond field",
            )
        w.write(f"EXTRACT({part} FROM ")
        write_local()
        w.write(")")

    # write_timestamp_arithmetic: inherits the base infix `<ts> <op> <dur>` default.

    # --- String Functions ---

    def write_contains(
        self, w: StringIO, write_haystack: WriteFunc, write_needle: WriteFunc
    ) -> None:
        # LOCATE(substr, str) returns 1-based position or 0 when not found.
        w.write("LOCATE(")
        write_needle()
        w.write(", ")
        write_haystack()
        w.write(") > 0")

    def write_split(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc
    ) -> None:
        w.write("split(")
        write_str()
        w.write(", ")
        write_delim()
        w.write(")")

    def write_split_with_limit(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc, limit: int
    ) -> None:
        # Spark's split takes the limit itself and keeps the rest of the string
        # in the last piece (a limit of 0 or less there is no limit, so 0 and 1
        # go through write_split_short).
        w.write("split(")
        write_str()
        w.write(", ")
        write_delim()
        w.write(f", {limit})")

    def split_delimiter_is_regex(self) -> bool:
        # Spark's split takes a Java regular expression.
        return True

    def split_with_limit_is_case(self, limit: int) -> bool:
        # A limit of 2 or more is split(s, d, n), a function call.
        return 0 <= limit < 2

    def write_join(
        self, w: StringIO, write_array: WriteFunc, write_delim: WriteFunc
    ) -> None:
        w.write("array_join(")
        write_array()
        w.write(", ")
        write_delim()
        w.write(")")

    def write_format(
        self, w: StringIO, fmt_string: str, write_args: list[WriteFunc]
    ) -> None:
        # Spark's format_string() is its printf-equivalent (supports %s/%d/%f
        # directly).
        w.write("format_string(")
        self.write_string_literal(w, fmt_string)
        for arg in write_args:
            w.write(", ")
            arg()
        w.write(")")

    # --- Comprehensions ---

    # The subquery hooks below (write_unnest, write_json_array_comprehension_
    # source, write_array_subquery_*) are not reached: comprehensions_as_lambdas
    # is True.

    def write_unnest(self, w: StringIO, write_source: WriteFunc) -> None:
        w.write("EXPLODE(")
        write_source()
        w.write(")")

    def write_json_array_comprehension_source(
        self,
        w: StringIO,
        write_array: Callable[[bool], None],
        iter_var: str,
        is_jsonb: bool,
        elements_as_json: bool = False,
    ) -> None:
        # EXPLODE takes an array, not the JSON string get_json_object gives.
        # An element that is an object comes out of ARRAY<STRING> as its JSON
        # text, which get_json_object reads, so elements_as_json changes
        # nothing.
        self.write_json_array_elements(w, is_jsonb, True, lambda: write_array(True))
        w.write(f" AS {iter_var}")

    def comprehensions_as_lambdas(self) -> bool:
        # A subquery over EXPLODE does not run: AS x names the table, not its
        # column, and the subquery cannot see a column of the outer row
        # (conformance SPEC.md, "Comprehensions on Spark").
        return True

    def write_json_array_as_list(self, w: StringIO, write_array: WriteFunc) -> None:
        # An element that is an object comes out of ARRAY<STRING> as its JSON
        # text, which get_json_object reads.
        w.write("from_json(")
        write_array()
        w.write(", 'ARRAY<STRING>')")

    def write_array_subquery_open(self, w: StringIO) -> None:
        # Spark has no ARRAY(SELECT ...) constructor; collect_list() is the
        # closest equivalent.
        w.write("(SELECT collect_list(")

    def write_array_subquery_expr_close(self, w: StringIO) -> None:
        w.write(")")

    # --- Regex ---

    def convert_regex(self, re2_pattern: str) -> tuple[str, bool]:
        return _convert_re2_to_spark(re2_pattern)

    # --- Struct ---

    def write_struct_open(self, w: StringIO) -> None:
        w.write("struct(")

    # write_struct_close: inherits the base `)` default.

    # --- Validation ---

    def max_identifier_length(self) -> int:
        # No limit on a column name (conformance SPEC.md, "Limits", "Column
        # names": 1,000 characters ran on 3.5.3 and 4.3.0), nor on a lambda
        # variable ("Identifier length").
        return 0

    def reserved_words(self) -> frozenset[str]:
        return _SPARK_RESERVED

    def reserved_words_label(self) -> str:
        return "Spark SQL"

    def validate_field_name(self, name: str) -> None:
        _validate_spark_field_name(name)

    # --- Capabilities ---

    def supports_native_arrays(self) -> bool:
        return True

    def supports_jsonb(self) -> bool:
        return False
