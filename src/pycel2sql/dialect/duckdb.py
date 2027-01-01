"""DuckDB dialect implementation."""

from __future__ import annotations

from collections.abc import Callable
from io import StringIO

from pycel2sql import _reserved_words
from pycel2sql._utils import convert_re2_to_re2_native, validate_sql_field_name
from pycel2sql.dialect._base import (
    Dialect,
    WriteFunc,
    check_json_path_key,
    json_list_step_index,
    json_step_writer,
    value_names_columns,
)

# The dialect's reserved words: conformance SPEC.md, appendix "Reserved
# words" (generated into pycel2sql._reserved_words).
_DUCKDB_RESERVED = _reserved_words.DUCKDB

# CEL type name -> DuckDB type name
_TYPE_MAP: dict[str, str] = {
    "bool": "BOOLEAN",
    "bytes": "BLOB",
    "double": "DOUBLE",
    "int": "BIGINT",
    "uint": "UBIGINT",
    "string": "VARCHAR",
    "timestamp": "TIMESTAMPTZ",
}


class DuckDBDialect(Dialect):
    """DuckDB dialect for CEL-to-SQL conversion."""

    TYPE_MAP = _TYPE_MAP

    # --- Literals ---
    # write_string_literal: inherits the base default (single-quote escaping).

    def write_bytes_literal(self, w: StringIO, value: bytes) -> None:
        # A string cast to BLOB reads \xHH as one byte and any other character
        # as itself, so every byte is escaped. Untyped, the literal is text.
        w.write("'" + "".join(f"\\x{byte:02X}" for byte in value) + "'")

    def write_typed_bytes_literal(self, w: StringIO, value: bytes) -> None:
        self.write_bytes_literal(w, value)
        w.write("::BLOB")

    def write_bytes_length(self, w: StringIO, write_expr: WriteFunc) -> None:
        # DuckDB has no LENGTH for BLOB (a binder error on 1.4 to 2.0).
        w.write("octet_length(")
        write_expr()
        w.write(")")

    def write_param_placeholder(self, w: StringIO, param_index: int) -> None:
        w.write(f"${param_index}")

    # --- Operators ---
    # write_string_concat: inherits the base default (`||`).

    def write_regex_match(
        self, w: StringIO, write_target: WriteFunc, pattern: str, case_insensitive: bool
    ) -> None:
        w.write("regexp_matches(")
        write_target()
        w.write(", ")
        self.write_string_literal(w, pattern)
        if case_insensitive:
            w.write(", 'i'")
        w.write(")")

    def write_regex_match_expr(
        self, w: StringIO, write_target: WriteFunc, write_pattern: WriteFunc
    ) -> None:
        # regexp_matches finds the pattern anywhere in the string on every
        # version; ~ matches the whole string before 2.0.
        w.write("regexp_matches(")
        write_target()
        w.write(", ")
        write_pattern()
        w.write(")")

    def write_like_escape(self, w: StringIO) -> None:
        w.write(" ESCAPE '\\'" )

    def write_array_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        write_elem()
        w.write(" = ANY(")
        write_array()
        w.write(")")

    # --- Type Casting ---

    def int_division_operator(self) -> str | None:
        return "//"

    def write_json_element_text(self, w: StringIO, iter_var: str, is_jsonb: bool) -> None:
        # The element's text, a string without its quotes.
        w.write(f"json_extract_string({iter_var}, '$')")

    def write_json_number(self, w: StringIO, write_access: WriteFunc) -> None:
        # A chain is parenthesized already (write_json_path,
        # write_json_list_index), and serves the cast as it is:
        # (nums_doc->'nums'->>0)::DOUBLE (conformance SPEC.md, "JSON lists").
        start = w.tell()
        write_access()
        text = w.getvalue()[start:]
        if not _is_one_parenthesized_group(text):
            w.seek(start)
            w.truncate()
            w.write(f"({text})")
        w.write("::DOUBLE")

    def write_cast_to_numeric(self, w: StringIO, write_expr: WriteFunc) -> None:
        write_expr()
        w.write("::DOUBLE")

    def duration_total_is_integer(self) -> bool:
        return True

    def write_duration_total(
        self, w: StringIO, unit: str, write_duration: WriteFunc, *, compound: bool
    ) -> None:
        # epoch_us is the length of d in whole microseconds, a BIGINT, and //
        # truncates it toward zero. EXTRACT(EPOCH ...) is a DOUBLE, which
        # loses the last digit of 1001 ms (conformance SPEC.md, "Duration
        # accessors").
        w.write("epoch_us(")
        write_duration()
        w.write(f") // {self._DURATION_MICROS[unit]}")

    def write_epoch_extract(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("EXTRACT(EPOCH FROM ")
        write_expr()
        w.write(")::BIGINT")

    def write_timestamp_from_unix_seconds(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("to_timestamp(")
        write_expr()
        w.write(")")

    def write_timestamp_cast(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("CAST(")
        write_expr()
        w.write(" AS TIMESTAMPTZ)")

    # --- Arrays ---

    def write_array_literal_open(self, w: StringIO) -> None:
        w.write("[")

    def write_array_literal_close(self, w: StringIO) -> None:
        w.write("]")

    def list_column_membership_needs_guard(self) -> bool:
        # x = ANY(NULL) is false (1.4.5, 1.5.6 and 2.0.0).
        return True

    def write_array_length(
        self, w: StringIO, dimension: int, write_expr: WriteFunc
    ) -> None:
        w.write("COALESCE(array_length(")
        write_expr()
        w.write("), 0)")

    def write_split_length(self, w: StringIO, write_split: WriteFunc) -> None:
        w.write("array_length(")
        write_split()
        w.write(")")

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
        w.write(f"[{index + 1}]")

    def write_empty_typed_array(self, w: StringIO, type_name: str) -> None:
        w.write(f"[]::{type_name}[]")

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
            # ->(K): 1.4.5 and 1.5.6 do not parse a bare expression there.
            w.write("->>(" if is_final else "->(")
            write_index()
            w.write(")")
            return
        escaped = field_name.replace("'", "''")
        if is_final:
            w.write(f"->>'{escaped}'")
        else:
            w.write(f"->'{escaped}'")

    def write_json_path(
        self, w: StringIO, write_base: WriteFunc, keys: list[str]
    ) -> None:
        # DuckDB 2.0 parses a->'k'->>'j' = 'v' as a->('k'->>('j' = 'v')), so a
        # chain of more than one step is parenthesized. A single step is not:
        # a->>'k' = 'v' reads the same on every version.
        if len(keys) == 1:
            super().write_json_path(w, write_base, keys)
            return
        w.write("(")
        super().write_json_path(w, write_base, keys)
        w.write(")")

    def guards_list_concat_operands_in_place(self) -> bool:
        # ARRAY(SELECT ... FROM UNNEST(NULL)) is [], not NULL.
        return True

    def write_json_list_index(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], index: int
    ) -> None:
        # A chain of two steps or more, parenthesized as in write_json_path.
        if not keys:
            super().write_json_list_index(w, write_base, keys, index)
            return
        w.write("(")
        super().write_json_list_index(w, write_base, keys, index)
        w.write(")")

    def write_json_path_as_json(
        self, w: StringIO, write_base: WriteFunc, keys: list[str]
    ) -> None:
        # Parenthesized from two steps on, as in write_json_path.
        if len(keys) == 1:
            super().write_json_path_as_json(w, write_base, keys)
            return
        w.write("(")
        super().write_json_path_as_json(w, write_base, keys)
        w.write(")")

    def json_comparison_operand_needs_parentheses(self) -> bool:
        # Before 2.0, -> and ->> bind more loosely than an operator to their
        # left (SPEC.md of the conformance suite, "JSON access on DuckDB").
        return True

    def write_json_existence(
        self, w: StringIO, is_jsonb: bool, field_name: str, write_base: WriteFunc
    ) -> None:
        check_json_path_key(field_name)
        escaped = field_name.replace("'", "''")
        w.write("json_exists(")
        write_base()
        w.write(f", '$.{escaped}')")

    def write_json_path_existence(
        self, w: StringIO, is_jsonb: bool, write_base: WriteFunc, keys: list[str]
    ) -> None:
        w.write("json_exists(")
        write_base()
        w.write(", ")
        self.write_json_path_sql(w, keys)
        w.write(")")

    def json_list_concat_makes_text_elements(self) -> bool:
        return True

    def json_key_list_concat_operand_needs_parentheses(self) -> bool:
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
        array_type = {"int": "BIGINT[]", "double": "DOUBLE[]"}.get(element_type, "VARCHAR[]")
        w.write("CAST(")
        write_array()
        w.write(f" AS {array_type})")

    def write_json_array_elements(
        self, w: StringIO, is_jsonb: bool, as_text: bool, write_expr: WriteFunc
    ) -> None:
        w.write("json_each(")
        write_expr()
        w.write(")")

    def write_json_array_length(
        self, w: StringIO, write_expr: WriteFunc, *, is_jsonb: bool = True
    ) -> None:
        # The length of an empty JSON array is 0; a missing list stays NULL.
        w.write("json_array_length(")
        write_expr()
        w.write(")")

    def json_has_needs_object_guard(self) -> bool:
        return True

    def write_json_object_test(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], is_jsonb: bool
    ) -> None:
        w.write("json_type(")
        if keys:
            self.write_json_path_as_json(w, write_base, keys)
        else:
            write_base()
        w.write(") = 'OBJECT'")

    def json_number_type_test(self) -> str | None:
        return "IN ('BIGINT', 'UBIGINT', 'DOUBLE')"

    def write_json_read_null_test(
        self, w: StringIO, is_jsonb: bool, *, missing_is_null: bool = False
    ) -> None:
        w.write("json_type(NULL) = 'NULL'")

    def write_json_null_test(
        self,
        w: StringIO,
        write_base: WriteFunc,
        keys: list[str],
        is_jsonb: bool,
        *,
        missing_is_null: bool = False,
    ) -> None:
        w.write("json_type(")
        self.write_json_path_as_json(w, write_base, keys)
        w.write(") = 'NULL'")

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
        # A function argument: the chain needs no parentheses.
        w.write("json_type(")
        if keys:
            Dialect.write_json_path_as_json(self, w, write_base, keys)
        else:
            write_base()
        w.write(f"->{index}) = 'NULL'")

    def json_type_names(self) -> tuple[str, str]:
        return ("ARRAY", "OBJECT")

    def write_json_type(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], is_jsonb: bool
    ) -> None:
        w.write("json_type(")
        if keys:
            self.write_json_path_as_json(w, write_base, keys)
        else:
            write_base()
        w.write(")")

    def write_json_key_test(
        self, w: StringIO, write_elem: WriteFunc, write_object: WriteFunc
    ) -> None:
        # COALESCE for a value naming a bare column, FALSE for NULL, as the
        # forms of the list branch are.
        coalesce = value_names_columns(write_elem)
        if coalesce:
            w.write("COALESCE(")
        w.write("list_contains(json_keys(")
        write_object()
        w.write("), ")
        write_elem()
        w.write(")")
        if coalesce:
            w.write(", FALSE)")

    def write_json_array_membership(
        self, w: StringIO, json_func: str, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        # json_each's value is JSON: compared with a string, the string is cast
        # to JSON and fails to parse ("Malformed JSON"). Compare the element
        # as text instead.
        if value_names_columns(write_elem):
            # A value naming a bare column (value, key) is written outside
            # the subquery, where json_each's columns would take the name.
            # COALESCE: FALSE for a NULL value, as the EXISTS form is.
            w.write("COALESCE(")
            write_elem()
            w.write(" IN (SELECT json_extract_string(value, '$') FROM json_each(")
            write_array()
            w.write(") WHERE json_extract_string(value, '$') IS NOT NULL), FALSE)")
            return
        w.write("EXISTS (SELECT 1 FROM json_each(")
        write_array()
        w.write(") WHERE json_extract_string(value, '$') = ")
        write_elem()
        w.write(")")

    def write_nested_json_array_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        # json_each's value is JSON: compared with a string, the string is cast
        # to JSON and fails to parse ("Malformed JSON"). Compare the element
        # as text instead.
        if value_names_columns(write_elem):
            # A value naming a bare column (value, key) is written outside
            # the subquery, where json_each's columns would take the name.
            # COALESCE: FALSE for a NULL value, as the EXISTS form is.
            w.write("COALESCE(")
            write_elem()
            w.write(" IN (SELECT json_extract_string(value, '$') FROM json_each(")
            write_array()
            w.write(") WHERE json_extract_string(value, '$') IS NOT NULL), FALSE)")
            return
        w.write("EXISTS (SELECT 1 FROM json_each(")
        write_array()
        w.write(") WHERE json_extract_string(value, '$') = ")
        write_elem()
        w.write(")")

    # --- Timestamps ---

    def write_duration(self, w: StringIO, value: int, unit: str) -> None:
        # `INTERVAL -1 HOUR` is a syntax error in DuckDB; a signed quantity
        # must be parenthesized.
        if value < 0:
            w.write(f"INTERVAL ({value}) {unit}")
        else:
            w.write(f"INTERVAL {value} {unit}")

    def write_interval(
        self, w: StringIO, write_value: WriteFunc, unit: str
    ) -> None:
        # DuckDB accepts an unparenthesized quantity only when it is a literal:
        # `INTERVAL n HOUR` with a column or expression is a syntax error.
        w.write("INTERVAL (")
        write_value()
        w.write(f") {unit}")

    def write_interval_literal(self, w: StringIO, value: str, unit: str) -> None:
        # A non-negative integer literal needs no parentheses.
        w.write(f"INTERVAL {value} {unit}")

    def write_extract(
        self,
        w: StringIO,
        part: str,
        write_expr: WriteFunc,
        write_tz: WriteFunc | None,
    ) -> None:
        w.write(f"EXTRACT({part} FROM ")
        write_expr()
        if write_tz is not None:
            w.write(" AT TIME ZONE ")
            write_tz()
        w.write(")")
        if part == "MILLISECONDS":
            # DuckDB's field includes the seconds (7123 for 15:25:07.123).
            w.write(" % 1000")

    # write_timestamp_arithmetic: inherits the base infix `<ts> <op> <dur>` default.

    # --- String Functions ---

    def write_contains(
        self, w: StringIO, write_haystack: WriteFunc, write_needle: WriteFunc
    ) -> None:
        w.write("CONTAINS(")
        write_haystack()
        w.write(", ")
        write_needle()
        w.write(")")

    def write_split(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc
    ) -> None:
        w.write("STRING_SPLIT(")
        write_str()
        w.write(", ")
        write_delim()
        w.write(")")

    def write_split_with_limit(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc, limit: int
    ) -> None:
        # No limit in DuckDB's STRING_SPLIT: where the split has more than
        # `limit` pieces, keep the first `limit - 1` and join the rest back
        # together with the delimiter as the last.
        def write_whole() -> None:
            self.write_split(w, write_str, write_delim)

        w.write("CASE WHEN array_length(")
        write_whole()
        w.write(f") > {limit} THEN ")
        write_whole()
        w.write(f"[1:{limit - 1}] || [array_to_string(")
        write_whole()
        w.write(f"[{limit}:], ")
        write_delim()
        w.write(")] ELSE ")
        write_whole()
        w.write(" END")

    def write_join(
        self, w: StringIO, write_array: WriteFunc, write_delim: WriteFunc
    ) -> None:
        w.write("ARRAY_TO_STRING(")
        write_array()
        w.write(", ")
        write_delim()
        w.write(")")

    def write_format(
        self, w: StringIO, fmt_string: str, write_args: list[WriteFunc]
    ) -> None:
        w.write("printf(")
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

    def write_comprehension_source(
        self, w: StringIO, write_source: WriteFunc, iter_var: str
    ) -> None:
        # DuckDB's FROM UNNEST(arr) AS a binds a to a STRUCT(unnest ...) row,
        # so a = 'x' is a cast error; the column-alias form binds the value.
        self.write_unnest(w, write_source)
        w.write(f" AS _t({iter_var})")

    def write_json_array_comprehension_source(
        self,
        w: StringIO,
        write_array: Callable[[bool], None],
        iter_var: str,
        is_jsonb: bool,
        elements_as_json: bool = False,
    ) -> None:
        # The JSON array cast to VARCHAR[] is a list of its elements as text,
        # unquoted (1.4.5, 1.5.6, 2.0.0); cast to JSON[], a list of JSON
        # values, for an array of objects. json_each(x) AS t names the row, a
        # struct, and UNNEST of the ->> text fails.
        list_type = "JSON[]" if elements_as_json else "VARCHAR[]"

        def write_list() -> None:
            w.write("CAST(")
            write_array(True)
            w.write(f" AS {list_type})")

        self.write_comprehension_source(w, write_list, iter_var)

    def write_array_subquery_open(self, w: StringIO) -> None:
        w.write("ARRAY(SELECT ")

    def write_array_subquery_expr_close(self, w: StringIO) -> None:
        pass  # No-op for DuckDB

    # --- Regex ---

    def convert_regex(self, re2_pattern: str) -> tuple[str, bool]:
        return convert_re2_to_re2_native(re2_pattern)

    # --- Struct ---

    def write_struct_open(self, w: StringIO) -> None:
        w.write("ROW(")

    # write_struct_close: inherits the base `)` default.

    # --- Validation ---

    def max_identifier_length(self) -> int:
        return 0  # No limit

    def reserved_words(self) -> frozenset[str]:
        return _DUCKDB_RESERVED

    def reserved_words_label(self) -> str:
        return "DuckDB"

    def validate_field_name(self, name: str) -> None:
        validate_sql_field_name(
            name, reserved=_DUCKDB_RESERVED, keyword_label="DuckDB"
        )

    # --- Capabilities ---

    def supports_native_arrays(self) -> bool:
        return True

    def supports_jsonb(self) -> bool:
        return False


def _is_one_parenthesized_group(text: str) -> bool:
    """Whether ``text`` is one pair of parentheses around the rest, outside
    string literals: ``(a->'b'->>0)``, not ``(a) + (b)``."""
    if not (text.startswith("(") and text.endswith(")")):
        return False
    depth = 0
    quoted = False
    for i, ch in enumerate(text):
        if ch == "'":
            quoted = not quoted
        elif quoted:
            continue
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0 and i != len(text) - 1:
                return False
    return depth == 0 and not quoted
