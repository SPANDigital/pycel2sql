"""BigQuery dialect implementation."""

from __future__ import annotations

from collections.abc import Callable
from io import StringIO

from pycel2sql import _reserved_words
from pycel2sql._utils import convert_re2_to_re2_native, validate_sql_field_name
from pycel2sql.dialect._base import (
    check_json_path_key,
    Dialect,
    WriteFunc,
    json_path,
    json_path_has_computed_step,
    json_path_has_list_step,
    json_step_writer,
)


def _escape_path_key(key: str) -> str:
    """A key of a JSON path in a GoogleSQL string literal."""
    return key.replace("\\", "\\\\").replace("'", "\\'")


# The dialect's reserved words: conformance SPEC.md, appendix "Reserved
# words" (generated into pycel2sql._reserved_words).
_BIGQUERY_RESERVED = _reserved_words.BIGQUERY

# CEL type name -> BigQuery type name
_TYPE_MAP: dict[str, str] = {
    "bool": "BOOL",
    "bytes": "BYTES",
    "double": "FLOAT64",
    "int": "INT64",
    "uint": "INT64",
    "string": "STRING",
    "timestamp": "TIMESTAMP",
}

# For ARRAY<TYPE>[] empty typed arrays
_BQ_TYPE_NORMALIZE: dict[str, str] = {
    "text": "STRING",
    "string": "STRING",
    "varchar": "STRING",
    "int": "INT64",
    "integer": "INT64",
    "bigint": "INT64",
    "int64": "INT64",
    "double": "FLOAT64",
    "float": "FLOAT64",
    "real": "FLOAT64",
    "float64": "FLOAT64",
    "boolean": "BOOL",
    "bool": "BOOL",
    "bytes": "BYTES",
    "bytea": "BYTES",
    "blob": "BYTES",
}


class BigQueryDialect(Dialect):
    """BigQuery dialect for CEL-to-SQL conversion."""

    TYPE_MAP = _TYPE_MAP

    # --- Literals ---

    def write_string_literal(self, w: StringIO, value: str) -> None:
        # BigQuery treats a backslash inside a quoted string as an escape
        # character, and rejects a quoted string that contains a raw newline.
        # Backslashes are doubled first, so a value ending in a backslash
        # cannot swallow the closing quote.
        escaped = (
            value.replace("\\", "\\\\")
            .replace("'", "\\'")
            .replace("\n", "\\n")
            .replace("\r", "\\r")
        )
        w.write(f"'{escaped}'")

    def write_bytes_literal(self, w: StringIO, value: bytes) -> None:
        # BigQuery b"..." with octal encoding
        parts = []
        for byte in value:
            parts.append(f"\\{byte:03o}")
        w.write(f'b"{"".join(parts)}"')

    def write_param_placeholder(self, w: StringIO, param_index: int) -> None:
        w.write(f"@p{param_index}")

    # --- Operators ---
    # write_string_concat: inherits the base default (`||`).

    def write_regex_match(
        self, w: StringIO, write_target: WriteFunc, pattern: str, case_insensitive: bool
    ) -> None:
        w.write("REGEXP_CONTAINS(")
        write_target()
        w.write(", ")
        self.write_string_literal(w, f"(?i){pattern}" if case_insensitive else pattern)
        w.write(")")

    def write_regex_match_expr(
        self, w: StringIO, write_target: WriteFunc, write_pattern: WriteFunc
    ) -> None:
        w.write("REGEXP_CONTAINS(")
        write_target()
        w.write(", ")
        write_pattern()
        w.write(")")

    def write_like_escape(self, w: StringIO) -> None:
        pass  # BigQuery uses backslash as default escape

    def write_array_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        write_elem()
        w.write(" IN UNNEST(")
        write_array()
        w.write(")")

    # --- Type Casting ---

    def int_division_operator(self) -> str | None:
        return None

    def write_cast_to_numeric(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("CAST(")
        write_expr()
        w.write(" AS FLOAT64)")

    def write_json_number(self, w: StringIO, write_access: WriteFunc) -> None:
        # GoogleSQL has no :: cast.
        self.write_cast_to_numeric(w, write_access)

    def write_epoch_extract(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("UNIX_SECONDS(")
        write_expr()
        w.write(")")

    def write_timestamp_from_unix_seconds(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("TIMESTAMP_SECONDS(")
        write_expr()
        w.write(")")

    def write_timestamp_cast(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("CAST(")
        write_expr()
        w.write(" AS TIMESTAMP)")

    # --- Arrays ---

    def write_array_literal_open(self, w: StringIO) -> None:
        w.write("[")

    def write_array_literal_close(self, w: StringIO) -> None:
        w.write("]")

    def json_array_membership_needs_coalesce(self) -> bool:
        # NULL for a list holding a null and not the value.
        return True

    def list_columns_can_be_null(self) -> bool:
        # A NULL written to an ARRAY column is read back as an empty array.
        return False

    def write_array_length(
        self, w: StringIO, dimension: int, write_expr: WriteFunc
    ) -> None:
        # A BigQuery table cannot hold a NULL array ("When you write a NULL
        # array to a table, it's converted to an empty array", GoogleSQL data
        # types), so no COALESCE(..., 0) is needed.
        w.write("ARRAY_LENGTH(")
        write_expr()
        w.write(")")

    def write_list_index(
        self, w: StringIO, write_array: WriteFunc, write_index: WriteFunc
    ) -> None:
        write_array()
        w.write("[SAFE_OFFSET(")
        write_index()
        w.write(")]")

    def write_list_index_const(
        self, w: StringIO, write_array: WriteFunc, index: int
    ) -> None:
        write_array()
        w.write(f"[SAFE_OFFSET({index})]")

    def write_empty_typed_array(self, w: StringIO, type_name: str) -> None:
        bq_type = _BQ_TYPE_NORMALIZE.get(type_name.lower(), type_name.upper())
        w.write(f"ARRAY<{bq_type}>[]")

    # --- JSON ---

    def write_json_field_access(
        self, w: StringIO, write_base: WriteFunc, field_name: str, is_final: bool
    ) -> None:
        check_json_path_key(field_name)
        escaped = field_name.replace("\\", "\\\\").replace("'", "\\'")
        if is_final:
            w.write("JSON_VALUE(")
            write_base()
            w.write(f", '$.{escaped}')")
        else:
            w.write("JSON_QUERY(")
            write_base()
            w.write(f", '$.{escaped}')")

    def write_json_list_index(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], index: int
    ) -> None:
        path = json_path(keys, _escape_path_key)
        w.write("JSON_VALUE(")
        write_base()
        w.write(f", '{path}[{index}]')")

    def _rebase_computed(
        self, w: StringIO, write_base: WriteFunc, keys: list[str]
    ) -> tuple[WriteFunc, list[str]]:
        """A path through a computed index read from the element itself:
        ``JSON_QUERY_ARRAY(x, '$.rows')[SAFE_OFFSET(K)]`` and the keys after
        the last computed index, as a JSON path takes no expression
        (conformance SPEC.md, "An index into a JSON list"). SAFE_OFFSET is
        NULL past the end and for a NULL ``K``."""
        last = max(
            (i for i, key in enumerate(keys) if json_step_writer(key) is not None), default=-1
        )
        if last < 0:
            return write_base, keys
        write_index = json_step_writer(keys[last])
        assert write_index is not None
        inner_base, inner_keys = self._rebase_computed(w, write_base, keys[:last])

        def write_element() -> None:
            w.write("JSON_QUERY_ARRAY(")
            inner_base()
            if inner_keys:
                w.write(f", '{json_path(inner_keys, _escape_path_key)}'")
            w.write(")[SAFE_OFFSET(")
            write_index()
            w.write(")]")

        return write_element, keys[last + 1 :]

    def write_json_path(
        self, w: StringIO, write_base: WriteFunc, keys: list[str]
    ) -> None:
        # A path with a list index in it is one path, as JSON_VALUE(doc,
        # '$.labels[0]') is (conformance SPEC.md, "A chain after a list
        # index"); one without is a JSON_QUERY per key.
        rebased = json_path_has_computed_step(keys)
        write_base, keys = self._rebase_computed(w, write_base, keys)
        if not keys:
            w.write("JSON_VALUE(")
            write_base()
            w.write(")")
            return
        if not rebased and not json_path_has_list_step(keys):
            super().write_json_path(w, write_base, keys)
            return
        w.write("JSON_VALUE(")
        write_base()
        w.write(f", '{json_path(keys, _escape_path_key)}')")

    def write_json_path_as_json(
        self, w: StringIO, write_base: WriteFunc, keys: list[str]
    ) -> None:
        rebased = json_path_has_computed_step(keys)
        write_base, keys = self._rebase_computed(w, write_base, keys)
        if not keys:
            write_base()
            return
        if not rebased and not json_path_has_list_step(keys):
            super().write_json_path_as_json(w, write_base, keys)
            return
        w.write("JSON_QUERY(")
        write_base()
        w.write(f", '{json_path(keys, _escape_path_key)}')")

    def supports_lists_of_lists(self) -> bool:
        # GoogleSQL has no ARRAY<ARRAY<...>>.
        return False

    def json_uint_type(self) -> str | None:
        return "NUMERIC"

    def write_uint_literal(self, w: StringIO, value: int) -> None:
        # An INT64 literal stops at 2^63 - 1; above it, a NUMERIC literal.
        if value > 2**63 - 1:
            w.write(f"NUMERIC '{value}'")
        else:
            w.write(str(value))

    def write_json_existence(
        self, w: StringIO, is_jsonb: bool, field_name: str, write_base: WriteFunc
    ) -> None:
        check_json_path_key(field_name)
        self.write_json_path_existence(w, is_jsonb, write_base, [field_name])

    def write_json_path_existence(
        self, w: StringIO, is_jsonb: bool, write_base: WriteFunc, keys: list[str]
    ) -> None:
        # On a JSON value JSON_QUERY gives the JSON value null for a key whose
        # value is JSON null, and SQL NULL only for a missing key; JSON_VALUE
        # gives SQL NULL for both (the conformance suite's SPEC.md, "has() on
        # BigQuery and Spark"). The form assumes a JSON column.
        write_base, keys = self._rebase_computed(w, write_base, keys)
        if not keys:
            write_base()
            w.write(" IS NOT NULL")
            return
        path = json_path(keys, _escape_path_key)
        w.write("JSON_QUERY(")
        write_base()
        w.write(f", '{path}') IS NOT NULL")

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
        # JSON_VALUE_ARRAY gives an ARRAY<STRING>; each element cast for a
        # list of numbers.
        number_type = {"int": "INT64", "double": "FLOAT64"}.get(element_type)
        if number_type is not None:
            w.write(f"ARRAY(SELECT CAST(e AS {number_type}) FROM UNNEST(")
        w.write("JSON_VALUE_ARRAY(")
        write_array()
        w.write(")")
        if number_type is not None:
            w.write(") AS e)")

    def write_json_array_elements(
        self, w: StringIO, is_jsonb: bool, as_text: bool, write_expr: WriteFunc
    ) -> None:
        w.write("UNNEST(JSON_QUERY_ARRAY(")
        write_expr()
        w.write("))")

    def write_json_array_length(
        self, w: StringIO, write_expr: WriteFunc, *, is_jsonb: bool = True
    ) -> None:
        w.write("ARRAY_LENGTH(JSON_QUERY_ARRAY(")
        write_expr()
        w.write("))")

    def json_has_needs_object_guard(self) -> bool:
        return True

    def write_json_object_test(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], is_jsonb: bool
    ) -> None:
        # JSON_TYPE takes JSON: this assumes a JSON column.
        w.write("JSON_TYPE(")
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
        # JSON_TYPE takes JSON: this assumes a JSON column.
        w.write("JSON_TYPE(")
        self.write_json_path_as_json(w, write_base, keys)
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
        path = json_path(keys, _escape_path_key)
        w.write("JSON_TYPE(JSON_QUERY(")
        write_base()
        w.write(f", '{path}[{index}]')) = 'null'")

    def write_json_type(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], is_jsonb: bool
    ) -> None:
        # JSON_TYPE takes JSON: this assumes a JSON column.
        w.write("JSON_TYPE(")
        if keys:
            self.write_json_path_as_json(w, write_base, keys)
        else:
            write_base()
        w.write(")")

    def list_index_int_type(self) -> str:
        return "INT64"

    def json_number_type_test(self) -> str | None:
        return "= 'number'"

    def write_json_read_null_test(
        self, w: StringIO, is_jsonb: bool, *, missing_is_null: bool = False
    ) -> None:
        w.write("JSON_TYPE(NULL) = 'null'")

    def write_json_key_test(
        self, w: StringIO, write_elem: WriteFunc, write_object: WriteFunc
    ) -> None:
        # The JSON subscript operator takes the field name as a STRING value,
        # and is SQL NULL where the field is not found or the value is not an
        # object, JSON null for a field holding null. JSON_KEYS quotes a key
        # "containing special characters" (GoogleSQL, JSON functions).
        write_object()
        w.write("[")
        write_elem()
        w.write("] IS NOT NULL")

    def write_json_array_membership(
        self, w: StringIO, json_func: str, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        write_elem()
        w.write(" IN UNNEST(JSON_VALUE_ARRAY(")
        write_array()
        w.write("))")

    def write_nested_json_array_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        write_elem()
        w.write(" IN UNNEST(JSON_VALUE_ARRAY(")
        write_array()
        w.write("))")

    # --- Timestamps ---
    # write_duration / write_interval: inherit the base `INTERVAL <n> <unit>` defaults.

    def concat_membership_needs_guard(self) -> bool:
        # x IN UNNEST(l || ['z']) is false for a NULL l: the concatenation of
        # a NULL array is NULL.
        return True

    def duration_total_is_integer(self) -> bool:
        return True

    def write_duration_total(
        self, w: StringIO, unit: str, write_duration: WriteFunc, *, compound: bool
    ) -> None:
        # The epoch moved by d, in microseconds since the epoch, is the length
        # of d (GoogleSQL TIMESTAMP + INTERVAL).
        w.write("DIV(UNIX_MICROS(TIMESTAMP_MICROS(0) + ")
        if compound:
            w.write("(")
        write_duration()
        if compound:
            w.write(")")
        w.write(f"), {self._DURATION_MICROS[unit]})")

    def write_extract(
        self,
        w: StringIO,
        part: str,
        write_expr: WriteFunc,
        write_tz: WriteFunc | None,
    ) -> None:
        # BigQuery's names: DAYOFWEEK (1 = Sunday, so CEL's value is one less),
        # DAYOFYEAR and MILLISECOND (the milliseconds within the second).
        day_of_week = part == "DOW"
        part = {"DOW": "DAYOFWEEK", "DOY": "DAYOFYEAR", "MILLISECONDS": "MILLISECOND"}.get(
            part, part
        )
        if day_of_week:
            w.write("(")
        w.write(f"EXTRACT({part} FROM ")
        write_expr()
        if write_tz is not None:
            w.write(" AT TIME ZONE ")
            write_tz()
        w.write(")")
        if day_of_week:
            w.write(" - 1)")

    def write_timestamp_arithmetic(
        self,
        w: StringIO,
        op: str,
        write_ts: WriteFunc,
        write_dur: WriteFunc,
    ) -> None:
        if op == "+":
            w.write("TIMESTAMP_ADD(")
            write_ts()
            w.write(", ")
            write_dur()
            w.write(")")
        else:
            w.write("TIMESTAMP_SUB(")
            write_ts()
            w.write(", ")
            write_dur()
            w.write(")")

    def write_timestamp_interval_arithmetic(
        self,
        w: StringIO,
        op: str,
        write_ts: WriteFunc,
        write_interval: WriteFunc,
    ) -> None:
        # TIMESTAMP + INTERVAL and TIMESTAMP - INTERVAL are operators of their
        # own (conformance SPEC.md, "Intervals").
        write_ts()
        w.write(f" {op} ")
        write_interval()

    def write_temporal_arithmetic(
        self,
        w: StringIO,
        op: str,
        kind: str,
        write_value: WriteFunc,
        write_dur: WriteFunc,
    ) -> None:
        # The interval operators take a DATE, DATETIME or TIMESTAMP, not a
        # TIME, and TIMESTAMP_ADD only a TIMESTAMP: a TIME takes TIME_ADD and
        # TIME_SUB (GoogleSQL time functions).
        if kind != "time":
            super().write_temporal_arithmetic(w, op, kind, write_value, write_dur)
            return
        w.write("TIME_ADD(" if op == "+" else "TIME_SUB(")
        write_value()
        w.write(", ")
        write_dur()
        w.write(")")

    def write_timestamp_conditional_move(
        self, w: StringIO, op: str, write_value: WriteFunc, write_case: WriteFunc
    ) -> None:
        # TIMESTAMP_ADD takes only INTERVAL n unit with an INT64 n; a CASE of
        # intervals takes the TIMESTAMP + INTERVAL operator.
        write_value()
        w.write(f" {op} ")
        write_case()

    def write_date_arithmetic(
        self,
        w: StringIO,
        op: str,
        write_date: WriteFunc,
        write_dur: WriteFunc,
    ) -> None:
        # TIMESTAMP_ADD takes only a TIMESTAMP (a DATE is not coerced to one)
        # and units up to DAY. DATE and DATETIME take the + and - operators
        # with any INTERVAL, giving a DATETIME.
        write_date()
        w.write(f" {op} ")
        write_dur()

    # --- String Functions ---

    def write_contains(
        self, w: StringIO, write_haystack: WriteFunc, write_needle: WriteFunc
    ) -> None:
        w.write("STRPOS(")
        write_haystack()
        w.write(", ")
        write_needle()
        w.write(") > 0")

    def write_string_position(
        self, w: StringIO, write_needle: WriteFunc, write_haystack: WriteFunc
    ) -> None:
        # GoogleSQL has no POSITION(x IN y).
        w.write("STRPOS(")
        write_haystack()
        w.write(", ")
        write_needle()
        w.write(")")

    def write_split(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc
    ) -> None:
        w.write("SPLIT(")
        write_str()
        w.write(", ")
        write_delim()
        w.write(")")

    def write_split_with_limit(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc, limit: int
    ) -> None:
        # BigQuery's SPLIT has no limit: where the split has more than `limit`
        # pieces, keep the first `limit - 1` and join the rest back together
        # with the delimiter as the last. ARRAY_SLICE counts from 0 and takes
        # -1 for the last element. A subquery over UNNEST would give an empty
        # array, not NULL, for a NULL string.
        def write_whole() -> None:
            self.write_split(w, write_str, write_delim)

        w.write("CASE WHEN ARRAY_LENGTH(")
        write_whole()
        w.write(f") > {limit} THEN ARRAY_CONCAT(ARRAY_SLICE(")
        write_whole()
        w.write(f", 0, {limit - 2}), [ARRAY_TO_STRING(ARRAY_SLICE(")
        write_whole()
        w.write(f", {limit - 1}, -1), ")
        write_delim()
        w.write(")]) ELSE ")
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

    def write_json_array_comprehension_source(
        self,
        w: StringIO,
        write_array: Callable[[bool], None],
        iter_var: str,
        is_jsonb: bool,
        elements_as_json: bool = False,
    ) -> None:
        # UNNEST takes an ARRAY, not JSON. JSON_VALUE_ARRAY gives the strings;
        # JSON_QUERY_ARRAY gives JSON values, which an array of objects needs.
        func = "JSON_QUERY_ARRAY" if elements_as_json else "JSON_VALUE_ARRAY"
        w.write(f"UNNEST({func}(")
        write_array(True)
        w.write(f")) AS {iter_var}")

    def write_array_subquery_open(self, w: StringIO) -> None:
        w.write("ARRAY(SELECT ")

    def write_array_subquery_expr_close(self, w: StringIO) -> None:
        pass  # No-op for BigQuery

    # --- Regex ---

    def convert_regex(self, re2_pattern: str) -> tuple[str, bool]:
        return convert_re2_to_re2_native(re2_pattern)

    # --- Struct ---

    def write_struct_open(self, w: StringIO) -> None:
        w.write("STRUCT(")

    # write_struct_close: inherits the base `)` default.

    # --- Validation ---

    def generated_name_max_length(self) -> int | None:
        # The documented limit for a column name.
        return 300

    def max_identifier_length(self) -> int:
        return 300

    def reserved_words(self) -> frozenset[str]:
        return _BIGQUERY_RESERVED

    def reserved_words_label(self) -> str:
        return "BigQuery"

    def validate_field_name(self, name: str) -> None:
        validate_sql_field_name(
            name,
            reserved=_BIGQUERY_RESERVED,
            keyword_label="BigQuery",
            max_length=300,
        )

    # --- Capabilities ---

    def supports_native_arrays(self) -> bool:
        return True

    def supports_jsonb(self) -> bool:
        return False

    def write_json_element_text(self, w: StringIO, iter_var: str, is_jsonb: bool) -> None:
        # JSON is not comparable with a STRING: the element's scalar value.
        w.write(f"JSON_VALUE({iter_var})")
