"""PostgreSQL dialect implementation."""

from __future__ import annotations

import re
from collections.abc import Callable
from io import StringIO

from pycel2sql._analysis_types import (
    IndexPattern,
    IndexRecommendation,
    IndexType,
    PatternType,
)
from pycel2sql._utils import convert_re2_to_posix, validate_field_name
from pycel2sql.dialect._base import (
    check_json_path_key,
    Dialect,
    WriteFunc,
    is_json_list_step,
    json_list_step_index,
    json_step_writer,
    json_path_has_list_step,
)

# An optionally signed run of digits, as the converter writes an integer literal.
_INTEGER_LITERAL_RE = re.compile(r"-?[0-9]+")

# CEL type name -> PostgreSQL type name
_TYPE_MAP: dict[str, str] = {
    "bool": "BOOLEAN",
    "bytes": "BYTEA",
    "double": "DOUBLE PRECISION",
    "int": "BIGINT",
    "uint": "BIGINT",
    "string": "TEXT",
    "timestamp": "TIMESTAMP WITH TIME ZONE",
}



_NUMBER_ELEMENT_TYPES = frozenset({"int", "double"})
_NUMBER_ARRAY_TYPES = {"int": "BIGINT[]", "double": "DOUBLE PRECISION[]"}


# A key written as a literal: a string literal or a parameter. Any other
# right operand of -> is parenthesized.
_SIMPLE_KEY_RE = re.compile(r"'(?:[^']|'')*'|\$[0-9]+")

class PostgresDialect(Dialect):
    """PostgreSQL dialect for CEL-to-SQL conversion."""

    TYPE_MAP = _TYPE_MAP

    # --- Literals ---
    # write_string_literal: inherits the base default (single-quote escaping).

    def write_bytes_literal(self, w: StringIO, value: bytes) -> None:
        # bytea hex format. Untyped, the literal is text; a bytea operand on
        # the other side of a comparison gives it its type.
        w.write(f"'\\x{value.hex()}'")

    def write_typed_bytes_literal(self, w: StringIO, value: bytes) -> None:
        self.write_bytes_literal(w, value)
        w.write("::bytea")

    def write_param_placeholder(self, w: StringIO, param_index: int) -> None:
        w.write(f"${param_index}")

    # --- Operators ---
    # write_string_concat: inherits the base default (`||`).

    def json_concat_right_operand_needs_parentheses(self) -> bool:
        # || and ->> have the same precedence, left to right: 'x' || j->>'k'
        # is ('x' || j)->>'k', and 'x' fails to parse as JSON.
        return True

    def write_regex_match(
        self, w: StringIO, write_target: WriteFunc, pattern: str, case_insensitive: bool
    ) -> None:
        write_target()
        if case_insensitive:
            w.write(" ~* ")
        else:
            w.write(" ~ ")
        self.write_string_literal(w, pattern)

    def write_regex_match_expr(
        self, w: StringIO, write_target: WriteFunc, write_pattern: WriteFunc
    ) -> None:
        write_target()
        w.write(" ~ ")
        write_pattern()

    def write_like_escape(self, w: StringIO) -> None:
        w.write(" ESCAPE E'\\\\'")

    def write_array_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        write_elem()
        w.write(" = ANY(")
        write_array()
        w.write(")")

    # --- Type Casting ---

    def write_bool_to_int_cast(
        self, w: StringIO, cel_type_name: str, write_expr: WriteFunc
    ) -> None:
        # PostgreSQL casts boolean to integer but not to bigint ("cannot cast
        # type boolean to bigint"). The result is 0 or 1, so INTEGER loses nothing.
        w.write("CAST(")
        write_expr()
        w.write(" AS INTEGER)")

    def write_cast_to_numeric(self, w: StringIO, write_expr: WriteFunc) -> None:
        write_expr()
        w.write("::numeric")

    def accessor_is_integer(self) -> bool:
        # EXTRACT returns numeric.
        return False

    def write_epoch_extract(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("EXTRACT(EPOCH FROM ")
        write_expr()
        w.write(")::bigint")

    def write_timestamp_from_unix_seconds(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("to_timestamp(")
        write_expr()
        w.write(")")

    def write_timestamp_cast(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("CAST(")
        write_expr()
        w.write(" AS TIMESTAMP WITH TIME ZONE)")

    # --- Arrays ---

    def json_list_concat_makes_text_elements(self) -> bool:
        return True

    def json_list_native_element_types(self) -> frozenset[str]:
        return _NUMBER_ELEMENT_TYPES

    def write_json_list_concat_operand(
        self,
        w: StringIO,
        write_array: WriteFunc,
        *,
        is_jsonb: bool,
        element_type: str = "string",
    ) -> None:
        # No jsonb || text[]: the elements as a text[], cast to a number
        # array for a list of numbers. Over a NULL array it is the empty
        # array, so the concatenation's NULL guard covers it.
        array_type = _NUMBER_ARRAY_TYPES.get(element_type)
        if array_type is not None:
            w.write("CAST(")
        w.write("ARRAY(SELECT ")
        self.write_json_array_elements(w, is_jsonb, True, write_array)
        w.write(")")
        if array_type is not None:
            w.write(f" AS {array_type})")

    def write_array_literal_open(self, w: StringIO) -> None:
        w.write("ARRAY[")

    def write_array_literal_close(self, w: StringIO) -> None:
        w.write("]")

    def write_array_length(
        self, w: StringIO, dimension: int, write_expr: WriteFunc
    ) -> None:
        w.write("COALESCE(ARRAY_LENGTH(")
        write_expr()
        w.write(f", {dimension}), 0)")

    def json_array_membership_needs_coalesce(self) -> bool:
        # NULL for a list holding a null and not the value.
        return True

    def write_split_length(self, w: StringIO, write_split: WriteFunc) -> None:
        # CARDINALITY is 0 for an empty array, where ARRAY_LENGTH(a, 1) is NULL.
        w.write("CARDINALITY(")
        write_split()
        w.write(")")

    def write_nested_list_length(self, w: StringIO, write_list: WriteFunc) -> None:
        # CARDINALITY counts every scalar of a multidimensional array, and
        # ARRAY_LENGTH(a, 1) is NULL for an empty one: the first dimension,
        # else CARDINALITY, which is 0 for an empty array and NULL for NULL.
        w.write("COALESCE(ARRAY_LENGTH(")
        write_list()
        w.write(", 1), CARDINALITY(")
        write_list()
        w.write("))")

    def write_list_index(
        self, w: StringIO, write_array: WriteFunc, write_index: WriteFunc
    ) -> None:
        write_array()
        w.write("[")
        write_index()
        w.write(" + 1]")

    def write_list_index_const(
        self, w: StringIO, write_array: WriteFunc, index: int
    ) -> None:
        write_array()
        # Convert 0-based to 1-based
        w.write(f"[{index + 1}]")

    def subscript_needs_parentheses(self) -> bool:
        # ARRAY[1, 2][1] and f(x)[1] are syntax errors; (ARRAY[1, 2])[1] is not.
        return True

    def write_empty_list_branch(self, w: StringIO) -> bool:
        # ARRAY[] has no type ("cannot determine type of empty array"); the
        # untyped literal '{}' takes the array type of the other branches.
        w.write("'{}'")
        return True

    def write_empty_typed_array(self, w: StringIO, type_name: str) -> None:
        w.write(f"ARRAY[]::{type_name}[]")

    # --- JSON ---

    def write_json_field_access(
        self, w: StringIO, write_base: WriteFunc, field_name: str, is_final: bool
    ) -> None:
        check_json_path_key(field_name)
        write_base()
        step = json_list_step_index(field_name)
        if step is not None:
            w.write(f"->>{step}" if is_final else f"->{step}")
            return
        write_index = json_step_writer(field_name)
        if write_index is not None:
            # ->(K), K an int4: jsonb -> bigint does not exist (16 and 17).
            w.write("->>(" if is_final else "->(")
            write_index()
            w.write(")")
            return
        escaped = field_name.replace("'", "''")
        if is_final:
            w.write(f"->>'{escaped}'")
        else:
            w.write(f"->'{escaped}'")

    def json_number_type_test(self) -> str | None:
        return "= 'number'"

    def write_int_list_index_value(self, w: StringIO, write_index: WriteFunc) -> None:
        w.write("CAST(")
        write_index()
        w.write(" AS INTEGER)")

    def write_json_read_null_test(
        self, w: StringIO, is_jsonb: bool, *, missing_is_null: bool = False
    ) -> None:
        w.write("jsonb_typeof(NULL) = 'null'" if is_jsonb else "json_typeof(NULL) = 'null'")

    @staticmethod
    def _read_lists(keys: list[str]) -> list[list[str]]:
        """The paths of the lists a jsonb path indexes where the index is the
        last step or is followed by another index: ``->`` and ``->>`` of
        jsonb with an integer read a scalar as a list of one, where CEL fails
        (conformance SPEC.md, "JSON key chains", "An index reads only a
        list"). A key after an index finds nothing in a scalar."""
        last = len(keys) - 1
        return [
            keys[:i]
            for i, key in enumerate(keys)
            if is_json_list_step(key) and (i == last or is_json_list_step(keys[i + 1]))
        ]

    def _write_array_guarded(
        self,
        w: StringIO,
        write_base: WriteFunc,
        keys: list[str],
        is_jsonb: bool,
        write_read: WriteFunc,
    ) -> None:
        """``CASE WHEN jsonb_typeof(<list>) = 'array' AND ... THEN <read>
        END`` for each list of ``_read_lists``, on jsonb; the read alone
        where there is none, and on json, whose ``->`` gives NULL for a
        scalar."""
        lists = self._read_lists(keys) if is_jsonb else []
        if not lists:
            write_read()
            return
        w.write("CASE WHEN ")
        for n, path in enumerate(lists):
            if n:
                w.write(" AND ")
            w.write("jsonb_typeof(")
            if path:
                Dialect.write_json_path_as_json(self, w, write_base, path)
            else:
                write_base()
            w.write(") = 'array'")
        w.write(" THEN ")
        write_read()
        w.write(" END")

    def write_json_value(
        self,
        w: StringIO,
        write_base: WriteFunc,
        keys: list[str],
        *,
        as_json: bool,
        is_jsonb: bool,
    ) -> None:
        if as_json:
            read = lambda: Dialect.write_json_path_as_json(self, w, write_base, keys)  # noqa: E731
        else:
            read = lambda: Dialect.write_json_path(self, w, write_base, keys)  # noqa: E731
        self._write_array_guarded(w, write_base, keys, is_jsonb, read)

    def _write_json_guarded(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], is_jsonb: bool
    ) -> None:
        """The path ``keys`` as JSON, under the guard of ``_read_lists``."""
        self.write_json_value(w, write_base, keys, as_json=True, is_jsonb=is_jsonb)

    def list_concat_needs_null_guard(self) -> bool:
        # ARRAY['a'] || NULL::text[] is {a} (16 and 17).
        return True

    def json_uint_type(self) -> str | None:
        return "NUMERIC"

    def uint_division_operator(self) -> str | None:
        # / of two NUMERICs keeps the fraction; DIV(a, b) truncates toward
        # zero (16 and 17).
        return None

    def write_json_existence(
        self, w: StringIO, is_jsonb: bool, field_name: str, write_base: WriteFunc
    ) -> None:
        check_json_path_key(field_name)
        # x->'k', on jsonb as on json: x ? 'k' is true where x is a list
        # holding the string k, or that string itself, where CEL fails
        # (conformance SPEC.md, "has() where CEL fails", key_chains/
        # has_one_key). -> gives the JSON value null for a JSON null.
        escaped = field_name.replace("'", "''")
        write_base()
        w.write(f"->'{escaped}' IS NOT NULL")

    def write_json_path_existence(
        self, w: StringIO, is_jsonb: bool, write_base: WriteFunc, keys: list[str]
    ) -> None:
        # The path as JSON: a key whose value is null gives the JSON value
        # null, which is not SQL NULL; ->> would give SQL NULL and miss it.
        if not is_jsonb or json_path_has_list_step(keys):
            # After a list index, a chain of -> too: -> with an integer reads
            # only an array, where jsonb_extract_path reads '0' as a key of an
            # object as well (conformance SPEC.md, "A chain after a list
            # index"). -> takes json and jsonb alike, so a column declared json that is
            # in fact jsonb still works (json_extract_path takes only json).
            self._write_json_guarded(w, write_base, keys, is_jsonb)
            w.write(" IS NOT NULL")
            return
        w.write("jsonb_extract_path(")
        write_base()
        for key in keys:
            check_json_path_key(key)
            # A list index is named as text, which indexes an array. (A path
            # with a list step took the branch above.)
            step = json_list_step_index(key)
            escaped = str(step) if step is not None else key.replace("'", "''")
            w.write(f", '{escaped}'")
        w.write(") IS NOT NULL")

    def write_json_array_elements(
        self, w: StringIO, is_jsonb: bool, as_text: bool, write_expr: WriteFunc
    ) -> None:
        if is_jsonb:
            func = "jsonb_array_elements_text" if as_text else "jsonb_array_elements"
        else:
            func = "json_array_elements_text" if as_text else "json_array_elements"
        w.write(f"{func}(")
        write_expr()
        w.write(")")

    def write_json_array_length(
        self, w: StringIO, write_expr: WriteFunc, *, is_jsonb: bool = True
    ) -> None:
        # The length of an empty JSON array is 0; a missing list stays NULL.
        # A json column takes json_array_length.
        w.write("jsonb_array_length(" if is_jsonb else "json_array_length(")
        write_expr()
        w.write(")")

    def json_has_needs_object_guard(self) -> bool:
        return True

    def write_json_object_test(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], is_jsonb: bool
    ) -> None:
        # No array test: an object is never a scalar read as a list of one.
        w.write("jsonb_typeof(" if is_jsonb else "json_typeof(")
        if keys:
            self.write_json_path_as_json(w, write_base, keys)
        else:
            write_base()
        w.write(") = 'object'")

    def write_json_null_test(
        self,
        w: StringIO,
        write_base: WriteFunc,
        keys: list[str],
        is_jsonb: bool,
        *,
        missing_is_null: bool = False,
    ) -> None:
        w.write("jsonb_typeof(" if is_jsonb else "json_typeof(")
        self._write_json_guarded(w, write_base, keys, is_jsonb)
        w.write(") = 'null'")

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
        w.write("jsonb_typeof(" if is_jsonb else "json_typeof(")
        if keys:
            self.write_json_path_as_json(w, write_base, keys)
        else:
            write_base()
        w.write(f"->{index}) = 'null'")

    def write_json_type(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], is_jsonb: bool
    ) -> None:
        w.write("jsonb_typeof(" if is_jsonb else "json_typeof(")
        if keys:
            self._write_json_guarded(w, write_base, keys, is_jsonb)
        else:
            write_base()
        w.write(")")

    def write_json_key_test(
        self, w: StringIO, write_elem: WriteFunc, write_object: WriteFunc
    ) -> None:
        # x->'k', the key as a value: -> takes any text, where a path would
        # read a dot or a bracket as another step. A parameter is cast to
        # text, as -> also takes an integer.
        # A key that is not a literal is parenthesized: -> binds more
        # tightly than ||, so x->'a' || 'b' would read the key a, and
        # x->tree->>'a' would read tree as the key.
        write_object()
        w.write("->")
        start = w.tell()
        write_elem()
        text = w.getvalue()[start:]
        if _SIMPLE_KEY_RE.fullmatch(text) is None:
            w.seek(start)
            w.truncate()
            w.write(f"({text})::text" if "$" in text else f"({text})")
        elif text.startswith("$"):
            w.write("::text")
        w.write(" IS NOT NULL")

    def write_json_array_membership(
        self, w: StringIO, json_func: str, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        write_elem()
        w.write(f" = ANY(ARRAY(SELECT {json_func}(")
        write_array()
        w.write(")))")

    def write_nested_json_array_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        write_elem()
        w.write(" = ANY(ARRAY(SELECT jsonb_array_elements_text(")
        write_array()
        w.write(")))")

    # --- Timestamps ---

    def write_duration(self, w: StringIO, value: int, unit: str) -> None:
        # PostgreSQL requires the quantity and unit to be quoted. The unquoted
        # form `INTERVAL 1 HOUR`, which MySQL and others accept, is a syntax
        # error here.
        w.write(f"INTERVAL '{value} {unit}'")

    def write_interval(
        self, w: StringIO, write_value: WriteFunc, unit: str
    ) -> None:
        # PostgreSQL has no `INTERVAL <expr> <unit>` form. A whole-number
        # quantity is written as `INTERVAL 'n UNIT'`; any other expression is
        # multiplied by a one-unit interval.
        start = w.tell()
        write_value()
        quantity = w.getvalue()[start:]
        w.seek(start)
        w.truncate()
        if _INTEGER_LITERAL_RE.fullmatch(quantity):
            w.write(f"INTERVAL '{quantity} {unit}'")
        else:
            w.write(f"({quantity}) * INTERVAL '1 {unit}'")

    def write_extract(
        self,
        w: StringIO,
        part: str,
        write_expr: WriteFunc,
        write_tz: WriteFunc | None,
    ) -> None:
        # EXTRACT(SECOND ...) and EXTRACT(MILLISECONDS ...) keep the fraction
        # (7.123 and 7123.0 for 15:25:07.123). CEL's getSeconds() is the whole
        # second and getMilliseconds() the milliseconds within the second.
        if part in ("SECOND", "MILLISECONDS"):
            w.write("FLOOR(")
        w.write(f"EXTRACT({part} FROM ")
        write_expr()
        if write_tz is not None:
            w.write(" AT TIME ZONE ")
            write_tz()
        w.write(")")
        if part == "SECOND":
            w.write(")")
        elif part == "MILLISECONDS":
            w.write(") % 1000")

    # write_timestamp_arithmetic: inherits the base infix `<ts> <op> <dur>` default.

    # --- String Functions ---

    def write_contains(
        self, w: StringIO, write_haystack: WriteFunc, write_needle: WriteFunc
    ) -> None:
        w.write("POSITION(")
        write_needle()
        w.write(" IN ")
        write_haystack()
        w.write(") > 0")

    def write_substring_int(
        self, w: StringIO, write_expr: WriteFunc, *, grouped: bool
    ) -> None:
        # SUBSTRING takes only integer, and a CEL int is bigint (a BIGINT
        # column, or an int bound as int8), which does not convert implicitly:
        # "function substring(text, bigint, bigint) does not exist". The cast
        # also keeps the value in one piece, so no parentheses are needed.
        w.write("CAST(")
        write_expr()
        w.write(" AS INTEGER)")

    def write_split(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc
    ) -> None:
        # regexp_split_to_array with the director ***=, which makes the rest
        # of the pattern a literal string: "".split(d) is [""] and
        # s.split("") the characters of s, as in CEL, where STRING_TO_ARRAY
        # gives {} and {s} (conformance SPEC.md, "Splitting a string"). The
        # delimiter is concatenated, not folded in, so it is written (and
        # bound) as it is elsewhere.
        w.write("regexp_split_to_array(")
        write_str()
        w.write(", '***=' || ")
        write_delim()
        w.write(")")

    def write_split_with_limit(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc, limit: int
    ) -> None:
        # No limit in PostgreSQL: where the split has more than `limit`
        # pieces, keep the first `limit - 1` and join the rest back together
        # with the delimiter as the last.
        def write_whole() -> None:
            self.write_split(w, write_str, write_delim)

        w.write("CASE WHEN CARDINALITY(")
        write_whole()
        w.write(f") > {limit} THEN (")
        write_whole()
        w.write(f")[1:{limit - 1}] || ARRAY_TO_STRING((")
        write_whole()
        w.write(f")[{limit}:], ")
        write_delim()
        w.write(") ELSE ")
        write_whole()
        w.write(" END")

    def write_join(
        self, w: StringIO, write_array: WriteFunc, write_delim: WriteFunc
    ) -> None:
        w.write("ARRAY_TO_STRING(")
        write_array()
        w.write(", ")
        write_delim()
        w.write(", '')")

    def write_format(
        self, w: StringIO, fmt_string: str, write_args: list[WriteFunc]
    ) -> None:
        w.write("FORMAT(")
        self.write_string_literal(w, fmt_string)
        for arg in write_args:
            w.write(", ")
            arg()
        w.write(")")

    # --- Comprehensions ---

    def write_unnest(self, w: StringIO, write_source: WriteFunc) -> None:
        w.write("UNNEST(")
        write_source()
        w.write(")")

    def json_comprehension_alias(self, iter_var: str, *, shadows_variable: bool) -> str:
        return f"{iter_var}({iter_var})" if shadows_variable else iter_var

    def write_json_array_comprehension_source(
        self,
        w: StringIO,
        write_array: Callable[[bool], None],
        iter_var: str,
        is_jsonb: bool,
        elements_as_json: bool = False,
    ) -> None:
        # UNNEST takes no JSON; the elements are taken as text, or as JSON
        # values for an array of objects. The functions follow the column:
        # a jsonb_ function does not take json.
        self.write_json_array_elements(
            w, is_jsonb, not elements_as_json, lambda: write_array(True)
        )
        w.write(f" AS {iter_var}")

    def write_array_subquery_open(self, w: StringIO) -> None:
        w.write("ARRAY(SELECT ")

    def write_array_subquery_expr_close(self, w: StringIO) -> None:
        pass  # No-op for PostgreSQL

    # --- Regex ---

    def convert_regex(self, re2_pattern: str) -> tuple[str, bool]:
        return convert_re2_to_posix(re2_pattern)

    # --- Struct ---

    def write_struct_open(self, w: StringIO) -> None:
        w.write("ROW(")

    # write_struct_close: inherits the base `)` default.

    # --- Validation ---

    def generated_name_max_length(self) -> int | None:
        # NAMEDATALEN - 1 bytes.
        return 63

    def max_identifier_length(self) -> int:
        return 63

    def validate_field_name(self, name: str) -> None:
        validate_field_name(name, reserved=self.reserved_words())

    # --- Capabilities ---

    def supports_native_arrays(self) -> bool:
        return True

    def supports_jsonb(self) -> bool:
        return True

    # --- Index Advisor ---

    def recommend_index(self, pattern: IndexPattern) -> IndexRecommendation | None:
        col = pattern.column
        table = pattern.table_hint or "table_name"

        if pattern.pattern == PatternType.COMPARISON:
            return IndexRecommendation(
                column=col,
                index_type=IndexType.BTREE,
                expression=f"CREATE INDEX idx_{table}_{col} ON {table} ({col})",
                reason=f"BTree index for comparison operations on {col}",
            )
        if pattern.pattern == PatternType.JSON_ACCESS:
            return IndexRecommendation(
                column=col,
                index_type=IndexType.GIN,
                expression=f"CREATE INDEX idx_{table}_{col}_gin ON {table} USING GIN ({col})",
                reason=f"GIN index for JSON access on {col}",
            )
        if pattern.pattern == PatternType.REGEX_MATCH:
            return IndexRecommendation(
                column=col,
                index_type=IndexType.GIN,
                expression=(
                    f"CREATE INDEX idx_{table}_{col}_trgm ON {table} "
                    f"USING GIN ({col} gin_trgm_ops)"
                ),
                reason=f"GIN index with pg_trgm for regex matching on {col}",
            )
        if pattern.pattern == PatternType.ARRAY_MEMBERSHIP:
            return IndexRecommendation(
                column=col,
                index_type=IndexType.GIN,
                expression=f"CREATE INDEX idx_{table}_{col}_gin ON {table} USING GIN ({col})",
                reason=f"GIN index for array membership on {col}",
            )
        if pattern.pattern in (
            PatternType.ARRAY_COMPREHENSION,
            PatternType.JSON_ARRAY_COMPREHENSION,
        ):
            return IndexRecommendation(
                column=col,
                index_type=IndexType.GIN,
                expression=f"CREATE INDEX idx_{table}_{col}_gin ON {table} USING GIN ({col})",
                reason=f"GIN index for comprehension on {col}",
            )
        return None

    def supported_patterns(self) -> list[PatternType]:
        return [
            PatternType.COMPARISON,
            PatternType.JSON_ACCESS,
            PatternType.REGEX_MATCH,
            PatternType.ARRAY_MEMBERSHIP,
            PatternType.ARRAY_COMPREHENSION,
            PatternType.JSON_ARRAY_COMPREHENSION,
        ]

    def write_json_element_text(self, w: StringIO, iter_var: str, is_jsonb: bool) -> None:
        # The element's text, a string without its quotes: r #>> '{}'. The
        # bare jsonb compared with 'x' reads 'x' as JSON and fails.
        w.write(f"({iter_var} #>> '{{}}')")
