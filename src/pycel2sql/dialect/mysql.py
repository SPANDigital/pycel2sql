"""MySQL dialect implementation."""

from __future__ import annotations

from collections.abc import Callable
from io import StringIO

from pycel2sql import _reserved_words
from pycel2sql._errors import UnsupportedDialectFeatureError
from pycel2sql._utils import convert_re2_to_mysql, validate_sql_field_name
from pycel2sql.dialect._base import (
    check_json_path_key,
    Dialect,
    WriteFunc,
    json_list_step,
    is_json_list_step,
    json_path_has_computed_step,
    json_path,
    value_may_be_null,
)

# The dialect's reserved words: conformance SPEC.md, appendix "Reserved
# words" (generated into pycel2sql._reserved_words).
_MYSQL_RESERVED = _reserved_words.MYSQL

# CEL type name -> MySQL type name
_TYPE_MAP: dict[str, str] = {
    "bool": "UNSIGNED",
    "bytes": "BINARY",
    "double": "DOUBLE",
    "int": "SIGNED",
    "uint": "UNSIGNED",
    "string": "CHAR",
    "timestamp": "DATETIME",
}


class MySQLDialect(Dialect):
    """MySQL dialect for CEL-to-SQL conversion."""

    TYPE_MAP = _TYPE_MAP

    # --- Literals ---

    def write_string_literal(self, w: StringIO, value: str) -> None:
        # MySQL treats a backslash inside a quoted string as an escape character
        # unless the NO_BACKSLASH_ESCAPES SQL mode is on, which it is not by
        # default. Backslashes are doubled before the quote is, so a value
        # ending in a backslash cannot swallow the closing quote.
        escaped = value.replace("\\", "\\\\").replace("'", "''")
        w.write(f"'{escaped}'")

    def write_bytes_literal(self, w: StringIO, value: bytes) -> None:
        w.write(f"X'{value.hex()}'")

    def write_param_placeholder(self, w: StringIO, param_index: int) -> None:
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

    def write_regex_match(
        self, w: StringIO, write_target: WriteFunc, pattern: str, case_insensitive: bool
    ) -> None:
        if case_insensitive:
            # A leading (?i) was taken off the pattern. REGEXP follows the
            # column's collation, so the flag must be passed explicitly:
            # match type 'i' ignores case whatever the collation.
            w.write("REGEXP_LIKE(")
            write_target()
            w.write(", ")
            self.write_string_literal(w, pattern)
            w.write(", 'i')")
            return
        write_target()
        w.write(" REGEXP ")
        self.write_string_literal(w, pattern)

    def write_regex_match_expr(
        self, w: StringIO, write_target: WriteFunc, write_pattern: WriteFunc
    ) -> None:
        write_target()
        w.write(" REGEXP ")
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

    def literal_list_membership_is_null_safe(self) -> bool:
        # JSON_OVERLAPS(JSON_ARRAY(NULL), ...) is false: [null] overlaps no
        # list of values.
        return True

    def write_like_escape(self, w: StringIO) -> None:
        w.write(" ESCAPE '\\\\'")

    def write_like_pattern_concat(
        self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc
    ) -> None:
        # || is logical OR on MySQL.
        self.write_string_concat(w, write_lhs, write_rhs)

    def write_list_concat(
        self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc
    ) -> None:
        # Lists are JSON arrays. CONCAT of two of them is the text '[1][2]',
        # which is not JSON, and || is logical OR.
        w.write("JSON_MERGE_PRESERVE(")
        write_lhs()
        w.write(", ")
        write_rhs()
        w.write(")")

    def write_array_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        # The element is wrapped in a one-element array, so any JSON value of
        # the list can match it, as in the JSON array membership forms below.
        w.write("JSON_OVERLAPS(JSON_ARRAY(")
        write_elem()
        w.write("), ")
        write_array()
        w.write(")")

    def write_json_value_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        # JSON_ARRAY(NULL) is [null], which overlaps no list of strings, so the
        # JSON_OVERLAPS form is false for a missing key, where CEL fails; and
        # its NOT is true. MEMBER OF is NULL for a NULL value.
        write_elem()
        w.write(" MEMBER OF(")
        write_array()
        w.write(")")

    def write_json_value_in_json_array(
        self,
        w: StringIO,
        json_func: str | None,
        write_elem: WriteFunc,
        write_array: WriteFunc,
    ) -> None:
        self.write_json_value_membership(w, write_elem, write_array)

    # --- Type Casting ---

    def write_bool_to_string_cast(
        self,
        w: StringIO,
        write_expr: WriteFunc,
        write_negated: WriteFunc,
        nullable: bool,
    ) -> None:
        # MySQL has no boolean type: TRUE is the integer 1, and a cast to a string
        # gives '1', where CEL's string(true) is "true". A NULL must stay NULL
        # (CEL cannot convert null), so anything but a literal gets a branch
        # for false and no ELSE.
        w.write("CASE WHEN ")
        write_expr()
        if not nullable:
            w.write(" THEN 'true' ELSE 'false' END")
            return
        w.write(" THEN 'true' WHEN ")
        write_negated()
        w.write(" THEN 'false' END")

    def write_string_length(self, w: StringIO, write_expr: WriteFunc) -> None:
        # LENGTH counts bytes on MySQL; CEL's size() counts characters.
        w.write("CHAR_LENGTH(")
        write_expr()
        w.write(")")

    def int_division_operator(self) -> str | None:
        return "DIV"

    def write_cast_to_numeric(self, w: StringIO, write_expr: WriteFunc) -> None:
        write_expr()
        w.write(" + 0")

    def write_epoch_extract(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("UNIX_TIMESTAMP(")
        write_expr()
        w.write(")")

    def write_timestamp_from_unix_seconds(self, w: StringIO, write_expr: WriteFunc) -> None:
        # FROM_UNIXTIME writes the instant in the session's time_zone and is
        # NULL for a negative n; the epoch moved by n seconds is the UTC
        # DATETIME in any session (conformance SPEC.md, "Timestamps from
        # numbers"). n is the INTERVAL quantity, which MySQL reads whole.
        w.write("TIMESTAMP '1970-01-01 00:00:00' + INTERVAL ")
        write_expr()
        w.write(" SECOND")

    def write_timestamp_cast(self, w: StringIO, write_expr: WriteFunc) -> None:
        # CAST(x AS DATETIME) is DATETIME(0), which rounds a fraction in x
        # away; DATETIME(6) keeps it and still equals a whole second stored
        # (conformance SPEC.md, "Timestamp literals").
        w.write("CAST(")
        write_expr()
        w.write(" AS DATETIME(6))")

    def write_timestamp_literal_cast(
        self, w: StringIO, write_expr: WriteFunc, fraction_digits: int
    ) -> None:
        # A literal of a whole second is CAST(s AS DATETIME); one with a
        # fraction DATETIME(6), as any other string is.
        if fraction_digits == 0:
            w.write("CAST(")
            write_expr()
            w.write(" AS DATETIME)")
            return
        self.write_timestamp_cast(w, write_expr)

    # --- Arrays ---

    def write_array_literal_open(self, w: StringIO) -> None:
        w.write("JSON_ARRAY(")

    def write_array_literal_close(self, w: StringIO) -> None:
        w.write(")")

    def write_list_column_length(self, w: StringIO, write_list: WriteFunc) -> None:
        w.write("JSON_LENGTH(")
        write_list()
        w.write(")")

    def write_array_length(
        self, w: StringIO, dimension: int, write_expr: WriteFunc
    ) -> None:
        w.write("COALESCE(JSON_LENGTH(")
        write_expr()
        w.write("), 0)")

    def write_list_index(
        self, w: StringIO, write_array: WriteFunc, write_index: WriteFunc
    ) -> None:
        w.write("JSON_EXTRACT(")
        write_array()
        w.write(", CONCAT('$[', ")
        write_index()
        w.write(", ']'))")

    def write_list_index_const(
        self, w: StringIO, write_array: WriteFunc, index: int
    ) -> None:
        w.write("JSON_EXTRACT(")
        write_array()
        w.write(f", '$[{index}]')")

    def write_text_list_index_const(
        self, w: StringIO, write_array: WriteFunc, index: int, *, column: bool
    ) -> None:
        # JSON_EXTRACT of a string element keeps its quotes: CONCAT gives
        # "a"Alice (conformance SPEC.md, "Indexes into lists of strings on
        # MySQL").
        if column:
            write_array()
            w.write(f"->>'$[{index}]'")
            return
        w.write("JSON_UNQUOTE(")
        self.write_list_index_const(w, write_array, index)
        w.write(")")

    def write_text_list_index(
        self, w: StringIO, write_array: WriteFunc, write_index: WriteFunc
    ) -> None:
        w.write("JSON_UNQUOTE(")
        self.write_list_index(w, write_array, write_index)
        w.write(")")

    def write_empty_typed_array(self, w: StringIO, type_name: str) -> None:
        w.write("JSON_ARRAY()")

    # --- JSON ---

    def write_json_field_access(
        self, w: StringIO, write_base: WriteFunc, field_name: str, is_final: bool
    ) -> None:
        check_json_path_key(field_name)
        write_base()
        escaped = field_name.replace("'", "''")
        if is_final:
            w.write(f"->>'$.{escaped}'")
        else:
            w.write(f"->'$.{escaped}'")

    @staticmethod
    def _indexed_lists(keys: list[str]) -> list[list[str]]:
        """The paths of the lists that a path indexes: MySQL reads ``[0]``
        of a value that is not an array as the value itself, where CEL fails
        (conformance SPEC.md, "A chain after a list index", and from v0.34.0
        "An index reads only a list": a list index that is the last step
        too)."""
        return [
            keys[:i]
            for i, key in enumerate(keys)
            if is_json_list_step(key)
        ]

    def _write_array_tests(
        self, w: StringIO, write_base: WriteFunc, lists: list[list[str]]
    ) -> None:
        """``JSON_TYPE(x->'$.rows') = 'ARRAY'`` for each list, joined by AND."""
        for n, path in enumerate(lists):
            if n:
                w.write(" AND ")
            w.write("JSON_TYPE(")
            if path:
                self._write_extract(w, write_base, path, as_text=False)
            else:
                write_base()
            w.write(") = 'ARRAY'")

    def _write_extract(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], *, as_text: bool
    ) -> None:
        """The value at ``keys``: ``x->'$.a'`` or ``x->>'$.a'``; with a
        computed index, whose path is no literal, which -> does not take,
        ``JSON_EXTRACT(x, CONCAT('$.rows[', K, '].a'))``, in
        ``JSON_UNQUOTE`` for text (conformance SPEC.md, "An index into a
        JSON list")."""
        if not json_path_has_computed_step(keys):
            write_base()
            w.write(f"->>'{json_path(keys)}'" if as_text else f"->'{json_path(keys)}'")
            return
        if as_text:
            w.write("JSON_UNQUOTE(")
        w.write("JSON_EXTRACT(")
        write_base()
        w.write(", ")
        self.write_json_path_sql(w, keys)
        w.write(")")
        if as_text:
            w.write(")")

    def write_json_path_concat(self, w: StringIO, segments: list[str | WriteFunc]) -> None:
        w.write("CONCAT(")
        for n, segment in enumerate(segments):
            if n:
                w.write(", ")
            if isinstance(segment, str):
                w.write(f"'{segment}'")
            else:
                segment()
        w.write(")")

    def list_index_int_type(self) -> str:
        return "SIGNED"

    def json_number_type_test(self) -> str | None:
        return "IN ('INTEGER', 'UNSIGNED INTEGER', 'DOUBLE', 'DECIMAL')"

    def write_json_read_null_test(
        self, w: StringIO, is_jsonb: bool, *, missing_is_null: bool = False
    ) -> None:
        w.write("JSON_TYPE(NULL) = 'NULL'")

    def _write_array_guarded(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], write_read: WriteFunc
    ) -> None:
        """A read of the path ``keys``, made only where each list it indexes
        is an array: ``CASE WHEN JSON_TYPE(x->'$.rows') = 'ARRAY' THEN <read>
        END``, NULL elsewhere; the read alone where it indexes none."""
        lists = self._indexed_lists(keys)
        if not lists:
            write_read()
            return
        w.write("CASE WHEN ")
        self._write_array_tests(w, write_base, lists)
        w.write(" THEN ")
        write_read()
        w.write(" END")

    def write_json_path(
        self, w: StringIO, write_base: WriteFunc, keys: list[str]
    ) -> None:
        # -> and ->> take a column on the left, not an expression, so a nested
        # access is one path: col->>'$.a.b', never col->'$.a'->>'$.b'.
        def read() -> None:
            self._write_extract(w, write_base, keys, as_text=True)

        self._write_array_guarded(w, write_base, keys, read)

    def write_json_list_index(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], index: int
    ) -> None:
        # One path, as in write_json_path: col->>'$.labels[0]'.
        def read() -> None:
            write_base()
            w.write(f"->>'{json_path(keys)}[{index}]'")

        self._write_array_guarded(w, write_base, [*keys, json_list_step(index)], read)

    def _write_json_path_as_json_unguarded(
        self, w: StringIO, write_base: WriteFunc, keys: list[str]
    ) -> None:
        self._write_extract(w, write_base, keys, as_text=False)

    def write_json_path_as_json(
        self, w: StringIO, write_base: WriteFunc, keys: list[str]
    ) -> None:
        # One path, as in write_json_path, with -> so the value stays JSON.
        self._write_array_guarded(
            w,
            write_base,
            keys,
            lambda: self._write_json_path_as_json_unguarded(w, write_base, keys),
        )

    def write_json_existence(
        self, w: StringIO, is_jsonb: bool, field_name: str, write_base: WriteFunc
    ) -> None:
        check_json_path_key(field_name)
        escaped = field_name.replace("'", "''")
        w.write("JSON_CONTAINS_PATH(")
        write_base()
        w.write(f", 'one', '$.{escaped}')")

    def _write_json_path_existence_unguarded(
        self, w: StringIO, write_base: WriteFunc, keys: list[str]
    ) -> None:
        w.write("JSON_CONTAINS_PATH(")
        write_base()
        w.write(", 'one', ")
        self.write_json_path_sql(w, keys)
        w.write(")")

    def write_json_path_existence(
        self, w: StringIO, is_jsonb: bool, write_base: WriteFunc, keys: list[str]
    ) -> None:
        self._write_array_guarded(
            w,
            write_base,
            keys,
            lambda: self._write_json_path_existence_unguarded(w, write_base, keys),
        )

    def json_path_existence_is_case(self, keys: list[str]) -> bool:
        return bool(self._indexed_lists(keys))

    def write_json_has_guarded(
        self,
        w: StringIO,
        write_base: WriteFunc,
        keys: list[str],
        is_jsonb: bool,
        write_form: WriteFunc,
    ) -> None:
        # The test that each indexed list is an array joins the test of the
        # parent, around the bare JSON_CONTAINS_PATH (conformance SPEC.md, "A
        # chain after a list index").
        lists = self._indexed_lists(keys)
        if not lists:
            super().write_json_has_guarded(w, write_base, keys, is_jsonb, write_form)
            return
        w.write("CASE WHEN ")
        self._write_array_tests(w, write_base, lists)
        w.write(" AND ")
        self.write_json_object_test(w, write_base, keys[:-1], is_jsonb)
        w.write(" THEN ")
        self._write_json_path_existence_unguarded(w, write_base, keys)
        w.write(" END")

    def write_json_array_elements(
        self, w: StringIO, is_jsonb: bool, as_text: bool, write_expr: WriteFunc
    ) -> None:
        w.write("JSON_TABLE(")
        write_expr()
        w.write(", '$[*]' COLUMNS(value TEXT PATH '$'))")

    def write_json_array_length(
        self, w: StringIO, write_expr: WriteFunc, *, is_jsonb: bool = True
    ) -> None:
        # The length of an empty JSON array is 0; a missing list stays NULL.
        w.write("JSON_LENGTH(")
        write_expr()
        w.write(")")

    def json_has_needs_object_guard(self) -> bool:
        return True

    def write_json_object_test(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], is_jsonb: bool
    ) -> None:
        # The parent itself, read without the array test: that is written
        # beside it (write_json_has_guarded).
        w.write("JSON_TYPE(")
        if keys:
            self._write_json_path_as_json_unguarded(w, write_base, keys)
        else:
            write_base()
        w.write(") = 'OBJECT'")

    def write_json_null_test(
        self,
        w: StringIO,
        write_base: WriteFunc,
        keys: list[str],
        is_jsonb: bool,
        *,
        missing_is_null: bool = False,
    ) -> None:
        w.write("JSON_TYPE(")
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
        # One path, as in write_json_list_index, with -> so it stays JSON.
        full = [*keys, json_list_step(index)]
        w.write("JSON_TYPE(")
        self._write_array_guarded(
            w,
            write_base,
            full,
            lambda: self._write_json_path_as_json_unguarded(w, write_base, full),
        )
        w.write(") = 'NULL'")

    def json_type_names(self) -> tuple[str, str]:
        return ("ARRAY", "OBJECT")

    def write_json_type(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], is_jsonb: bool
    ) -> None:
        w.write("JSON_TYPE(")
        if keys:
            self.write_json_path_as_json(w, write_base, keys)
        else:
            write_base()
        w.write(")")

    def write_json_key_test(
        self, w: StringIO, write_elem: WriteFunc, write_object: WriteFunc
    ) -> None:
        # JSON_KEYS gives the keys as they are, where a path built from the
        # key would read a dot or a quote in it (8.0 and 8.4).
        if value_may_be_null(write_elem):
            # A NULL column is in no map: FALSE, where MEMBER OF is NULL.
            w.write("COALESCE(")
            write_elem()
            w.write(" MEMBER OF(JSON_KEYS(")
            write_object()
            w.write(")), CASE WHEN ")
            write_object()
            w.write(" IS NOT NULL THEN FALSE END)")
            return
        write_elem()
        w.write(" MEMBER OF(JSON_KEYS(")
        write_object()
        w.write("))")

    def json_array_membership_is_null_safe(self) -> bool:
        # JSON_OVERLAPS and MEMBER OF are NULL for a NULL list or value.
        return True

    def any_of_subquery_needs_truth_test(self) -> bool:
        # 8.0 and 8.4 turn TRUE IN (SELECT ... FROM JSON_TABLE(outer.col ...))
        # into a semijoin that loses the correlation, as they do EXISTS.
        return True

    def write_json_array_membership(
        self, w: StringIO, json_func: str, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        self.write_nested_json_array_membership(w, write_elem, write_array)

    def write_nested_json_array_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        # JSON_OVERLAPS(JSON_ARRAY(NULL), X) is TRUE where X holds a JSON
        # null, as CEL's null in [null] is for a NULL column (8.0 and 8.4).
        w.write("JSON_OVERLAPS(JSON_ARRAY(")
        write_elem()
        w.write("), ")
        write_array()
        w.write(")")

    # --- Timestamps ---
    # write_duration / write_interval: inherit the base `INTERVAL <n> <unit>` defaults.

    def write_timestamp_conditional_move(
        self, w: StringIO, op: str, write_value: WriteFunc, write_case: WriteFunc
    ) -> None:
        # CASE ... THEN INTERVAL 1 HOUR ... is a syntax error: there is no
        # interval value (conformance SPEC.md, "A timestamp moved by a
        # computed duration").
        raise UnsupportedDialectFeatureError(
            "a conditional duration is not supported",
            "MySQL has no interval value for CASE ... THEN INTERVAL ... END",
        )

    def supports_duration_values(self) -> bool:
        return False

    def write_duration(self, w: StringIO, value: int, unit: str) -> None:
        # MySQL has no MILLISECOND unit (INTERVAL 100 MILLISECOND is a syntax
        # error on 8.0 and 8.4): milliseconds are written in microseconds
        # (conformance SPEC.md, "Durations").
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
        def write_local() -> None:
            # MySQL has no AT TIME ZONE. CONVERT_TZ converts from UTC, which is
            # what a DATETIME column is taken to hold. A zone name needs the
            # server's time zone tables; without them CONVERT_TZ returns NULL.
            if write_tz is None:
                write_expr()
                return
            w.write("CONVERT_TZ(")
            write_expr()
            w.write(", '+00:00', ")
            write_tz()
            w.write(")")

        if part == "DOW":
            # DAYOFWEEK is 1 for Sunday; CEL's getDayOfWeek() is 0 for Sunday.
            w.write("DAYOFWEEK(")
            write_local()
            w.write(") - 1")
            return
        if part == "DOY":
            # EXTRACT has no day-of-year unit. DAYOFYEAR is 1-based; the
            # converter subtracts one for CEL's zero-based getDayOfYear().
            w.write("DAYOFYEAR(")
            write_local()
            w.write(")")
            return
        if part == "MILLISECONDS":
            # EXTRACT has no millisecond unit; MICROSECOND is the fraction of
            # the second in microseconds.
            w.write("EXTRACT(MICROSECOND FROM ")
            write_local()
            w.write(") DIV 1000")
            return
        w.write(f"EXTRACT({part} FROM ")
        write_local()
        w.write(")")

    # write_timestamp_arithmetic: inherits the base infix `<ts> <op> <dur>` default.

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
        # MySQL has no function that splits a string into an array. The former
        # JSON_ARRAY(str) ignored the delimiter (always one element), and
        # building JSON text by replacing the delimiter breaks when it occurs
        # inside an escape that JSON_QUOTE writes. So split() is refused.
        raise UnsupportedDialectFeatureError(
            "split() is not supported in MySQL",
            "MySQL has no function that splits a string into an array",
        )

    def write_split_with_limit(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc, limit: int
    ) -> None:
        raise UnsupportedDialectFeatureError(
            "split() is not supported in MySQL",
            "MySQL has no function that splits a string into an array",
        )

    def write_split_short(self, w: StringIO, write_str: WriteFunc, limit: int) -> None:
        raise UnsupportedDialectFeatureError(
            "split() is not supported in MySQL",
            "MySQL has no function that splits a string into an array",
        )

    def write_join(
        self, w: StringIO, write_array: WriteFunc, write_delim: WriteFunc
    ) -> None:
        # JSON_UNQUOTE(list) is the JSON text of the list whatever the
        # delimiter, and GROUP_CONCAT over JSON_TABLE truncates at
        # group_concat_max_len and is NULL for an empty list.
        raise UnsupportedDialectFeatureError(
            "join() is not supported in MySQL",
            "MySQL has no function that joins the elements of a JSON array",
        )

    def write_format(
        self, w: StringIO, fmt_string: str, write_args: list[WriteFunc]
    ) -> None:
        raise UnsupportedDialectFeatureError(
            "format() is not supported in MySQL",
            "MySQL has no equivalent to FORMAT/printf for templated strings",
        )

    # --- Comprehensions ---

    def write_unnest(self, w: StringIO, write_source: WriteFunc) -> None:
        w.write("JSON_TABLE(")
        write_source()
        w.write(", '$[*]' COLUMNS(value TEXT PATH '$'))")

    # write_comprehension_source: inherits the base default, JSON_TABLE(...)
    # AS x. The alias names the row; the element is its value column.

    def write_json_array_comprehension_source(
        self,
        w: StringIO,
        write_array: Callable[[bool], None],
        iter_var: str,
        is_jsonb: bool,
        elements_as_json: bool = False,
    ) -> None:
        # JSON_TABLE reads the array from its text as well as from JSON. A
        # TEXT column is NULL for an element that is an object, so an array of
        # objects gives a JSON column.
        if not elements_as_json:
            self.write_comprehension_source(w, lambda: write_array(False), iter_var)
            return
        w.write("JSON_TABLE(")
        write_array(False)
        w.write(f", '$[*]' COLUMNS(value JSON PATH '$')) AS {iter_var}")

    def write_comprehension_element(self, w: StringIO, iter_var: str) -> None:
        w.write(f"{iter_var}.value")

    def comprehension_result_as_derived_table(self) -> bool:
        # JSON_TABLE((SELECT JSON_ARRAYAGG(...) FROM JSON_TABLE(col, ...)), ...)
        # fails: the subquery does not see the row's columns ("Unknown column
        # 'col' in 'a table function argument'", 8.0 and 8.4).
        return True

    def write_comprehension_exists(self, w: StringIO, write_body: WriteFunc) -> None:
        # Not EXISTS: the MySQL 8.x optimizer turns a correlated EXISTS into a
        # semijoin and loses the correlation to JSON_TABLE, silently matching
        # nothing (works from 9.x). COUNT comparisons are never transformed.
        w.write("(SELECT COUNT(*) FROM ")
        write_body()
        w.write(") > 0")

    def write_comprehension_not_exists(self, w: StringIO, write_body: WriteFunc) -> None:
        w.write("(SELECT COUNT(*) FROM ")
        write_body()
        w.write(") = 0")

    def guards_list_concat_operands_in_place(self) -> bool:
        return True

    def list_concat_is_call(self) -> bool:
        return True

    def write_empty_list_result(
        self, w: StringIO, write_result: WriteFunc
    ) -> None:
        # JSON_ARRAYAGG over no rows is NULL, and JSON_MERGE_PRESERVE with a
        # NULL operand is NULL.
        w.write("COALESCE(")
        write_result()
        w.write(", JSON_ARRAY())")

    def write_array_subquery_open(self, w: StringIO) -> None:
        w.write("(SELECT JSON_ARRAYAGG(")

    def write_array_subquery_expr_close(self, w: StringIO) -> None:
        w.write(")")  # Close JSON_ARRAYAGG(

    # --- Regex ---

    def convert_regex(self, re2_pattern: str) -> tuple[str, bool]:
        return convert_re2_to_mysql(re2_pattern)

    # --- Struct ---

    def write_struct_open(self, w: StringIO) -> None:
        w.write("ROW(")

    # write_struct_close: inherits the base `)` default.

    # --- Validation ---

    def generated_name_max_length(self) -> int | None:
        # The documented limit for an alias (8.0 and 8.4 took longer ones).
        return 256

    def max_identifier_length(self) -> int:
        return 64

    def reserved_words(self) -> frozenset[str]:
        return _MYSQL_RESERVED

    def reserved_words_label(self) -> str:
        return "MySQL"

    def validate_field_name(self, name: str) -> None:
        validate_sql_field_name(
            name,
            reserved=_MYSQL_RESERVED,
            keyword_label="MySQL",
            max_length=64,
        )

    def validate_iteration_variable_name(self, name: str) -> None:
        # An alias, not a column: its length is checked against the alias
        # limit (generated_name_max_length), not the column limit of 64.
        validate_sql_field_name(name, reserved=_MYSQL_RESERVED, keyword_label="MySQL")

    # --- Capabilities ---

    def supports_native_arrays(self) -> bool:
        return False

    def supports_jsonb(self) -> bool:
        return False

    def write_json_element_text(self, w: StringIO, iter_var: str, is_jsonb: bool) -> None:
        # The JSON column's text, a string without its quotes: LIKE on the
        # JSON itself reads "x" with its quotes.
        w.write(f"{iter_var}.value->>'$'")
