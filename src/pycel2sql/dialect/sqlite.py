"""SQLite dialect implementation."""

from __future__ import annotations

import re
from collections.abc import Sequence
from decimal import Decimal
from io import StringIO

from pycel2sql import _reserved_words
from pycel2sql._errors import UnsupportedDialectFeatureError
from pycel2sql._utils import validate_sql_field_name
from pycel2sql.dialect._base import (
    Dialect,
    WriteFunc,
    check_json_path_key,
    json_path,
    value_names_columns,
)

# A literal datetime() modifier as write_duration writes it: '+1 hours'.
_SIGNED_MODIFIER_RE = re.compile(r"'[+-][^']*'")
# An interval of an unsigned integer literal: '+'||2||' days'.
_PLUS_LITERAL_INTERVAL_RE = re.compile(r"'\+'\|\|(\d+)(\|\|' [a-z]+')")
# Any other interval, its quantity in parentheses: (age - 19)||' days'.
_QUANTITY_INTERVAL_RE = re.compile(r"\(.*\)\|\|' [a-z]+'", re.DOTALL)
# The function that applies a modifier to each kind of value.
_MODIFIER_FUNCTIONS = {"date": "date", "time": "time"}
# The form of a timestamp with a fraction of a second: a timestamp literal
# with one, arithmetic on such a value, and arithmetic by a duration with a
# fraction of a second. Arithmetic on a fractional value whose modifier may
# give a whole second takes the .000 off (SQLiteDialect._keep_fraction).
_FRACTIONAL_OPEN = "strftime('%Y-%m-%d %H:%M:%f', "
_ROUNDED_FRACTIONAL_OPEN = "replace(" + _FRACTIONAL_OPEN
_EXACT_FRACTION = "exact"
_ROUNDED_FRACTION = "rounded"
# A literal modifier of a whole number of a unit of a second or more:
# '+1 seconds', '-'||1||' days'. A quantity in parentheses, (q)||' days', may
# have a fraction: interval(1.5, SECOND), or a parameter.
_WHOLE_MODIFIER_RE = re.compile(r"'[+-]\d+ [a-z]+'|'[+-]'\|\|\d+\|\|' [a-z]+'")
# A literal modifier of a duration with a fraction of a second, as
# write_duration writes it: '+0.1 seconds', '-1.5 seconds'.
_FRACTIONAL_SECONDS_MODIFIER_RE = re.compile(r"'[+-]\d+\.\d+ seconds'")


# The power of ten below a second of each unit of a duration under a second.
_SUBSECOND_SCALES = {"millisecond": 3, "microsecond": 6, "nanosecond": 9}


def _check_literal_fraction(fraction_digits: int) -> None:
    """Refuse a timestamp literal with a fraction finer than a millisecond:
    SQLite keeps a timestamp's fraction to milliseconds only."""
    if fraction_digits > 3:
        raise UnsupportedDialectFeatureError(
            "timestamp literal finer than a millisecond is not supported by SQLite",
            "SQLite keeps a timestamp's fraction to milliseconds only",
        )


def _closes_at_end(sql: str) -> bool:
    """Whether the first parenthesis of sql closes at its end. Parentheses in
    quoted text do not count."""
    depth = 0
    in_quote = False
    for i, ch in enumerate(sql):
        if ch == "'":
            in_quote = not in_quote  # '' inside quoted text toggles twice
        elif in_quote:
            continue
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i == len(sql) - 1
    return False


def _fractional_form(sql: str) -> str | None:
    """_EXACT_FRACTION if sql is one strftime('%Y-%m-%d %H:%M:%f', ...) call,
    _ROUNDED_FRACTION if it is one replace(strftime(...), '.000', '') call,
    None otherwise."""
    if sql.startswith(_FRACTIONAL_OPEN) and _closes_at_end(sql):
        return _EXACT_FRACTION
    if sql.startswith(_ROUNDED_FRACTIONAL_OPEN) and _closes_at_end(sql):
        return _ROUNDED_FRACTION
    return None

# The dialect's reserved words: conformance SPEC.md, appendix "Reserved
# words" (generated into pycel2sql._reserved_words).
_SQLITE_RESERVED = _reserved_words.SQLITE

# CEL type name -> SQLite type name
_TYPE_MAP: dict[str, str] = {
    "bool": "INTEGER",
    "bytes": "BLOB",
    "double": "REAL",
    "int": "INTEGER",
    "uint": "INTEGER",
    "string": "TEXT",
    "timestamp": "TEXT",
}

# strftime format map for EXTRACT-style operations
_STRFTIME_MAP: dict[str, str] = {
    "YEAR": "%Y",
    "MONTH": "%m",
    "DAY": "%d",
    "HOUR": "%H",
    "MINUTE": "%M",
    "SECOND": "%S",
    "DOY": "%j",
    "DOW": "%w",
    "MILLISECONDS": "%f",
}


class SQLiteDialect(Dialect):
    """SQLite dialect for CEL-to-SQL conversion."""

    TYPE_MAP = _TYPE_MAP

    # --- Literals ---
    # write_string_literal: inherits the base default (single-quote escaping).

    def write_bytes_literal(self, w: StringIO, value: bytes) -> None:
        w.write(f"X'{value.hex()}'")

    def write_param_placeholder(self, w: StringIO, param_index: int) -> None:
        w.write("?")

    # --- Operators ---
    # write_string_concat: inherits the base default (`||`).

    def write_regex_match(
        self, w: StringIO, write_target: WriteFunc, pattern: str, case_insensitive: bool
    ) -> None:
        raise UnsupportedDialectFeatureError(
            "regex not supported by SQLite dialect",
            "SQLite does not have built-in regex support",
        )

    def write_regex_match_expr(
        self, w: StringIO, write_target: WriteFunc, write_pattern: WriteFunc
    ) -> None:
        raise UnsupportedDialectFeatureError(
            "regex not supported by SQLite dialect",
            "SQLite does not have built-in regex support",
        )

    def write_null_safe_ne(self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc) -> None:
        write_lhs()
        w.write(" IS NOT ")
        write_rhs()

    def write_null_safe_eq(self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc) -> None:
        write_lhs()
        w.write(" IS ")
        write_rhs()

    def write_like_escape(self, w: StringIO) -> None:
        w.write(" ESCAPE '\\'")

    def write_list_concat(
        self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc
    ) -> None:
        # A list is JSON text, and SQLite has no function that joins two JSON
        # arrays: || joins the texts, json_array(1) || json_array(2) is
        # [1][2], which is not JSON.
        raise UnsupportedDialectFeatureError(
            "list concatenation is not supported by SQLite",
            "SQLite has no function that joins two JSON arrays",
        )

    def write_array_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        write_elem()
        w.write(" IN (SELECT value FROM json_each(")
        write_array()
        w.write("))")

    # --- Type Casting ---

    def write_bool_to_string_cast(
        self,
        w: StringIO,
        write_expr: WriteFunc,
        write_negated: WriteFunc,
        nullable: bool,
    ) -> None:
        # SQLite has no boolean type: TRUE is the integer 1, and a cast to a string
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

    def write_cast_to_numeric(self, w: StringIO, write_expr: WriteFunc) -> None:
        write_expr()
        w.write(" + 0")

    def write_epoch_extract(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("CAST(strftime('%s', ")
        write_expr()
        w.write(") AS INTEGER)")

    def write_timestamp_cast(self, w: StringIO, write_expr: WriteFunc) -> None:
        w.write("datetime(")
        write_expr()
        w.write(")")

    def write_timestamp_from_unix_seconds(self, w: StringIO, write_expr: WriteFunc) -> None:
        # datetime(n) reads n as a Julian day number.
        w.write("datetime(")
        write_expr()
        w.write(", 'unixepoch')")

    def write_timestamp_literal_cast(
        self, w: StringIO, write_expr: WriteFunc, fraction_digits: int
    ) -> None:
        # SQLite holds a timestamp as text. datetime() drops a fraction, and
        # strftime's %f keeps milliseconds only (and writes .000 for a whole
        # second, which equals no stored whole second).
        _check_literal_fraction(fraction_digits)
        if fraction_digits == 0:
            self.write_timestamp_cast(w, write_expr)
        else:
            w.write(_FRACTIONAL_OPEN)
            write_expr()
            w.write(")")

    def compares_timestamps_by_julian_day(self) -> bool:
        return True

    def write_timestamp_comparison_operand(
        self,
        w: StringIO,
        write_value: WriteFunc,
        shifts: Sequence[tuple[str, WriteFunc]],
        fraction_digits: int | None,
        *,
        unix_seconds: bool = False,
    ) -> None:
        # Text compares as time only when both sides have the same number of
        # fraction digits ('...07.1' < '...07.100'), and datetime(x, m) drops
        # a fraction: julianday(x[, m...]) is exact to the millisecond for any
        # text julianday() reads, a literal with its T and Z included
        # (conformance SPEC.md, "Timestamp comparisons on SQLite").
        if fraction_digits is not None:
            _check_literal_fraction(fraction_digits)
        w.write("julianday(")
        write_value()
        if unix_seconds:
            # julianday(n) reads n as a Julian day number.
            w.write(", 'unixepoch'")
        for op, write_dur in shifts:
            w.write(", ")
            self._write_modifier(w, op, write_dur)
        w.write(")")

    # --- Arrays ---

    def write_array_literal_open(self, w: StringIO) -> None:
        w.write("json_array(")

    def write_array_literal_close(self, w: StringIO) -> None:
        w.write(")")

    def list_column_membership_needs_guard(self) -> bool:
        # x IN (SELECT value FROM json_each(NULL)) is false.
        return True

    def modulo_operator(self) -> str | None:
        # MOD() returns a REAL, wrong above 2^53 (MOD(9007199254741025, 4) is
        # 0.0); % takes two INTEGERs and keeps the sign of the dividend.
        return "%"

    def write_list_column_length(self, w: StringIO, write_list: WriteFunc) -> None:
        w.write("json_array_length(")
        write_list()
        w.write(")")

    def write_array_length(
        self, w: StringIO, dimension: int, write_expr: WriteFunc
    ) -> None:
        w.write("COALESCE(json_array_length(")
        write_expr()
        w.write("), 0)")

    def write_list_index(
        self, w: StringIO, write_array: WriteFunc, write_index: WriteFunc
    ) -> None:
        w.write("json_extract(")
        write_array()
        # || binds more tightly than every other binary operator on SQLite, so
        # the index is parenthesised: '$[' || i + 1 || ']' would be
        # ('$[' || i) + (1 || ']'), a number and not a JSON path.
        w.write(", '$[' || (")
        write_index()
        w.write(") || ']')")

    def write_list_index_const(
        self, w: StringIO, write_array: WriteFunc, index: int
    ) -> None:
        w.write("json_extract(")
        write_array()
        w.write(f", '$[{index}]')")

    def write_empty_typed_array(self, w: StringIO, type_name: str) -> None:
        w.write("json_array()")

    # --- JSON ---

    def write_json_field_access(
        self, w: StringIO, write_base: WriteFunc, field_name: str, is_final: bool
    ) -> None:
        check_json_path_key(field_name)
        escaped = field_name.replace("'", "''")
        w.write("json_extract(")
        write_base()
        w.write(f", '$.{escaped}')")

    def write_json_path(
        self, w: StringIO, write_base: WriteFunc, keys: list[str]
    ) -> None:
        # One path, json_extract(x, '$.a.b'): a nested json_extract passes the
        # inner string's text to the outer call, which reads it as JSON, so a
        # JSON string whose text is an object would have fields (conformance
        # SPEC.md, "JSON lists").
        w.write("json_extract(")
        write_base()
        w.write(", ")
        self.write_json_path_sql(w, keys)
        w.write(")")

    def write_json_path_as_json(
        self, w: StringIO, write_base: WriteFunc, keys: list[str]
    ) -> None:
        # One path, as in write_json_path; json_extract keeps an object or a
        # list as JSON text.
        self.write_json_path(w, write_base, keys)

    def write_json_list_index(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], index: int
    ) -> None:
        path = json_path(keys)
        w.write("json_extract(")
        write_base()
        w.write(f", '{path}[{index}]')")

    def json_uint_type(self) -> str | None:
        # json_extract gives a REAL above 2^63 - 1.
        return None

    def write_json_existence(
        self, w: StringIO, is_jsonb: bool, field_name: str, write_base: WriteFunc
    ) -> None:
        check_json_path_key(field_name)
        escaped = field_name.replace("'", "''")
        w.write("json_type(")
        write_base()
        w.write(f", '$.{escaped}') IS NOT NULL")

    def write_json_path_existence(
        self, w: StringIO, is_jsonb: bool, write_base: WriteFunc, keys: list[str]
    ) -> None:
        # json_type is 'null' for a JSON null and SQL NULL only for no value.
        w.write("json_type(")
        write_base()
        w.write(", ")
        self.write_json_path_sql(w, keys)
        w.write(") IS NOT NULL")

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
        write_base()
        if keys:
            w.write(", ")
            self.write_json_path_sql(w, keys)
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
        # json_type of the read's one path, which is 'null' for a JSON null
        # and SQL NULL for a missing key: json_type(x, '$.a.b').
        w.write("json_type(")
        write_base()
        w.write(", ")
        self.write_json_path_sql(w, keys)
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
        path = json_path(keys)
        w.write("json_type(")
        write_base()
        w.write(f", '{path}[{index}]') = 'null'")

    def write_json_type(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], is_jsonb: bool
    ) -> None:
        w.write("json_type(")
        write_base()
        if keys:
            w.write(", ")
            self.write_json_path_sql(w, keys)
        w.write(")")

    def json_number_type_test(self) -> str | None:
        return "IN ('integer', 'real')"

    def write_json_index_number(
        self,
        w: StringIO,
        write_base: WriteFunc,
        keys: list[str],
        is_jsonb: bool,
        write_text: WriteFunc,
    ) -> None:
        # json_extract gives a JSON number as a number.
        write_text()

    def write_json_read_null_test(
        self, w: StringIO, is_jsonb: bool, *, missing_is_null: bool = False
    ) -> None:
        w.write("json_type(NULL) = 'null'")

    def write_json_key_test(
        self, w: StringIO, write_elem: WriteFunc, write_object: WriteFunc
    ) -> None:
        if value_names_columns(write_elem):
            self._write_value_outside(w, write_elem, write_object, "key")
            return
        w.write("EXISTS (SELECT 1 FROM json_each(")
        write_object()
        w.write(") WHERE key = ")
        write_elem()
        w.write(")")

    def element_type_expr(self, iter_var: str) -> str | None:
        return f"{iter_var}.type"

    def write_json_array_membership(
        self, w: StringIO, json_func: str, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        if value_names_columns(write_elem):
            self._write_value_outside(w, write_elem, write_array, "value")
            return
        w.write("EXISTS (SELECT 1 FROM json_each(")
        write_array()
        w.write(") WHERE value = ")
        write_elem()
        w.write(")")

    @staticmethod
    def _write_value_outside(
        w: StringIO, write_elem: WriteFunc, write_array: WriteFunc, column: str
    ) -> None:
        """``COALESCE(v IN (SELECT value FROM json_each(x) WHERE value IS NOT
        NULL), FALSE)``: a value that names a bare column (``key``,
        ``value``) is written outside the subquery, where json_each's own
        columns would take the name. FALSE where nothing matches and for a
        NULL value, as the EXISTS form is."""
        w.write("COALESCE(")
        write_elem()
        w.write(f" IN (SELECT {column} FROM json_each(")
        write_array()
        w.write(f") WHERE {column} IS NOT NULL), FALSE)")

    def write_nested_json_array_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        if value_names_columns(write_elem):
            self._write_value_outside(w, write_elem, write_array, "value")
            return
        w.write("EXISTS (SELECT 1 FROM json_each(")
        write_array()
        w.write(") WHERE value = ")
        write_elem()
        w.write(")")

    # --- Timestamps ---

    def duration_resolution_ns(self) -> int:
        # SQLite computes a time to the millisecond: '+0.0015 seconds' adds
        # 2 milliseconds.
        return 1_000_000

    def supports_duration_values(self) -> bool:
        return False

    def write_duration(self, w: StringIO, value: int, unit: str) -> None:
        # SQLite has no interval type: a duration is a datetime() modifier
        # string that opens with an explicit sign, such as '+1 hours'.
        unit_lower = unit.lower()
        # Normalize singular
        if unit_lower.endswith("s"):
            unit_lower = unit_lower[:-1]
        sign = "-" if value < 0 else "+"
        magnitude = abs(value)
        # A duration under a second is a number of seconds with its fraction,
        # in the fewest digits: '+0.1 seconds' (SQLite has no millisecond
        # modifier; conformance SPEC.md, "Durations").
        scale = _SUBSECOND_SCALES.get(unit_lower)
        if scale is not None:
            seconds = format(Decimal(magnitude).scaleb(-scale).normalize(), "f")
            w.write(f"'{sign}{seconds} seconds'")
        else:
            w.write(f"'{sign}{magnitude} {unit_lower}s'")

    @staticmethod
    def _modifier_unit(unit: str) -> str:
        unit_lower = unit.lower()
        if unit_lower.endswith("s"):
            unit_lower = unit_lower[:-1]
        return f"{unit_lower}s"

    def write_interval(
        self, w: StringIO, write_value: WriteFunc, unit: str
    ) -> None:
        # SQLite has no interval type: an interval is a date()/datetime()
        # modifier string. A quantity that is not an unsigned integer literal
        # (a negative number, an expression, a parameter) is in parentheses,
        # with no sign of its own: '+'||-2||' days' is '+-2 days', which
        # date() rejects, and `||` binds more tightly than `-` (the conformance
        # suite's SPEC.md, "Intervals").
        w.write("(")
        write_value()
        w.write(f")||' {self._modifier_unit(unit)}'")

    def write_interval_literal(self, w: StringIO, value: str, unit: str) -> None:
        # An unsigned integer literal follows an explicit '+'.
        w.write(f"'+'||{value}||' {self._modifier_unit(unit)}'")

    def write_extract(
        self,
        w: StringIO,
        part: str,
        write_expr: WriteFunc,
        write_tz: WriteFunc | None,
    ) -> None:
        if write_tz is not None:
            # SQLite has no time zone database. Dropping the argument would
            # silently return the UTC value, so refuse instead.
            raise UnsupportedDialectFeatureError(
                "time zone conversion is not supported by SQLite dialect",
                f"timestamp accessor ({part}) with a time zone argument is not supported by SQLite",
            )
        fmt = _STRFTIME_MAP.get(part)
        if fmt is None:
            w.write(f"EXTRACT({part} FROM ")
            write_expr()
            w.write(")")
            return
        if part == "MILLISECONDS":
            # %f is the seconds with their fraction, "SS.SSS"; the milliseconds
            # are the three digits after the point.
            w.write("CAST(substr(strftime('%f', ")
            write_expr()
            w.write("), 4) AS INTEGER)")
            return
        w.write(f"CAST(strftime('{fmt}', ")
        write_expr()
        w.write(") AS INTEGER)")

    def write_timestamp_arithmetic(
        self,
        w: StringIO,
        op: str,
        write_ts: WriteFunc,
        write_dur: WriteFunc,
    ) -> None:
        self.write_temporal_arithmetic(w, op, "timestamp", write_ts, write_dur)

    def write_date_arithmetic(
        self,
        w: StringIO,
        op: str,
        write_date: WriteFunc,
        write_dur: WriteFunc,
    ) -> None:
        self.write_temporal_arithmetic(w, op, "datetime", write_date, write_dur)

    def write_time_constructor(self, w: StringIO, write_value: WriteFunc) -> None:
        # No TIME type: TIME(s) gives the text of the time, where
        # CAST('08:30:00' AS TIME) is the number 8.
        w.write("TIME(")
        write_value()
        w.write(")")

    def write_temporal_arithmetic(
        self,
        w: StringIO,
        op: str,
        kind: str,
        write_value: WriteFunc,
        write_dur: WriteFunc,
    ) -> None:
        # x + modifier is date(x, m) for a date, time(x, m) for a time and
        # datetime(x, m) for a datetime; x - modifier takes the negated
        # modifier. A timestamp is strftime('%Y-%m-%d %H:%M:%f', x, m)
        # whatever x and m are, one call per move: datetime() drops the
        # fraction x holds as well as one m adds (conformance SPEC.md,
        # "Durations", "Outside a comparison on SQLite"). In a comparison of
        # two timestamps each side is julianday(x, m) instead
        # (write_timestamp_comparison_operand).
        if kind == "timestamp":
            w.write(_FRACTIONAL_OPEN)
            write_value()
            w.write(", ")
            self._write_modifier(w, op, write_dur)
            w.write(")")
            return
        # datetime() drops a fraction of a second, so arithmetic on a
        # datetime written in the fractional form, or by a duration with a
        # fraction of a second, takes that form (see _keep_fraction).
        open_pos = w.tell()
        function = _MODIFIER_FUNCTIONS.get(kind, "datetime")
        w.write(f"{function}(")
        value_start = w.tell()
        write_value()
        value_sql = w.getvalue()[value_start:]
        w.write(", ")
        start = w.tell()
        self._write_modifier(w, op, write_dur)
        w.write(")")
        if function == "datetime":
            self._keep_fraction(w, open_pos, value_start, start, value_sql)

    @staticmethod
    def _write_modifier(w: StringIO, op: str, write_dur: WriteFunc) -> None:
        """The modifier of the duration ``write_dur`` writes, negated for
        ``op`` ``-``."""
        start = w.tell()
        write_dur()
        if op != "-":
            return
        modifier = w.getvalue()[start:]
        w.seek(start)
        w.truncate()
        plus_literal = _PLUS_LITERAL_INTERVAL_RE.fullmatch(modifier)
        if _SIGNED_MODIFIER_RE.fullmatch(modifier):
            # A literal modifier from write_duration: flip its sign.
            flipped = "-" if modifier[1] == "+" else "+"
            w.write(f"'{flipped}{modifier[2:]}")
        elif plus_literal:
            # '+'||1||' months' becomes '-'||1||' months'.
            w.write(f"'-'||{plus_literal.group(1)}{plus_literal.group(2)}")
        elif _QUANTITY_INTERVAL_RE.fullmatch(modifier):
            # (q)||' days' becomes -(q)||' days'; flipping a leading sign
            # of '+'||-2||' days' would give '--2 days'.
            w.write(f"-{modifier}")
        else:
            # A modifier built at run time: replace '+' with '-'.
            w.write(f"REPLACE({modifier}, '+', '-')")

    @staticmethod
    def _keep_fraction(
        w: StringIO, open_pos: int, value_start: int, modifier_start: int, value_sql: str
    ) -> None:
        """Rewrite datetime(x, m), written at open_pos, so that it keeps the
        fraction of a second of an x written in the fractional form.

        x is in that form when it is a timestamp literal with a fraction
        (``strftime('%Y-%m-%d %H:%M:%f', s)``, see
        write_timestamp_literal_cast) or arithmetic on one. The sum is then
        ``strftime('%Y-%m-%d %H:%M:%f', x, m)``, whose text compares as a
        literal with that fraction does. A literal modifier of a whole number
        of seconds or more keeps the literal's fraction; one that may not (a
        duration of milliseconds is '+0.5 seconds', an interval's quantity in
        parentheses may be 1.5 or a parameter) can land on a whole
        second, which strftime writes as .000 and which equals no whole-second
        literal (datetime(s)), so that sum is
        ``replace(strftime(...), '.000', '')``: a timestamp's text holds no
        other '.'.

        Any other x moved by a duration with a fraction of a second, such as
        '+0.1 seconds' (write_duration), which datetime() would add and then
        drop, is ``strftime('%Y-%m-%d %H:%M:%f', x, m)`` (SPEC.md,
        "Durations"). Any other x and m keep datetime(x, m), as the
        conformance suite asserts (SPEC.md, "Intervals"). In a comparison of
        two timestamps each side is julianday(x, m) instead
        (write_timestamp_comparison_operand).
        """
        text = w.getvalue()
        modifier = text[modifier_start:-1]
        rest = text[value_start:]
        form = _fractional_form(value_sql)
        if form is None:
            if _FRACTIONAL_SECONDS_MODIFIER_RE.fullmatch(modifier):
                w.seek(open_pos)
                w.truncate()
                w.write(_FRACTIONAL_OPEN + rest)
            return
        w.seek(open_pos)
        w.truncate()
        if form == _EXACT_FRACTION and _WHOLE_MODIFIER_RE.fullmatch(modifier):
            w.write(_FRACTIONAL_OPEN + rest)
        else:
            w.write(f"{_ROUNDED_FRACTIONAL_OPEN}{rest}, '.000', '')")

    # --- String Functions ---

    def write_contains(
        self, w: StringIO, write_haystack: WriteFunc, write_needle: WriteFunc
    ) -> None:
        w.write("INSTR(")
        write_haystack()
        w.write(", ")
        write_needle()
        w.write(") > 0")

    def write_string_position(
        self, w: StringIO, write_needle: WriteFunc, write_haystack: WriteFunc
    ) -> None:
        # SQLite has no POSITION(x IN y): it reads "IN y" as a table.
        w.write("INSTR(")
        write_haystack()
        w.write(", ")
        write_needle()
        w.write(")")

    def write_reverse(self, w: StringIO, write_expr: WriteFunc) -> None:
        raise UnsupportedDialectFeatureError(
            "reverse() is not supported by SQLite",
            "SQLite has no REVERSE function",
        )

    def write_split(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc
    ) -> None:
        raise UnsupportedDialectFeatureError(
            "split not supported by SQLite dialect",
            "SQLite does not have a native string split function",
        )

    def write_split_with_limit(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc, limit: int
    ) -> None:
        raise UnsupportedDialectFeatureError(
            "split not supported by SQLite dialect",
            "SQLite does not have a native string split function",
        )

    def write_split_short(self, w: StringIO, write_str: WriteFunc, limit: int) -> None:
        raise UnsupportedDialectFeatureError(
            "split not supported by SQLite dialect",
            "SQLite does not have a native string split function",
        )

    def write_join(
        self, w: StringIO, write_array: WriteFunc, write_delim: WriteFunc
    ) -> None:
        raise UnsupportedDialectFeatureError(
            "join not supported by SQLite dialect",
            "SQLite does not have a native array join function",
        )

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
        w.write("json_each(")
        write_source()
        w.write(")")

    # write_comprehension_source: inherits the base default, json_each(...)
    # AS x. json_each is table-valued (rows of key, value, type, ...): the
    # alias names the row, and the element is its value column.

    def element_object_test(self, iter_var: str) -> str | None:
        # json_each gives a string element in value as its bare text, which
        # json_type(r.value, '$.a') parses as JSON: the element's type column
        # tells them apart (3.51).
        return f"{iter_var}.type = 'object'"

    def write_comprehension_element(self, w: StringIO, iter_var: str) -> None:
        w.write(f"{iter_var}.value")

    def write_array_subquery_open(self, w: StringIO) -> None:
        w.write("(SELECT json_group_array(")

    def write_array_subquery_expr_close(self, w: StringIO) -> None:
        w.write(")")  # Close json_group_array(

    # --- Regex ---

    def convert_regex(self, re2_pattern: str) -> tuple[str, bool]:
        raise UnsupportedDialectFeatureError(
            "regex not supported by SQLite dialect",
            "SQLite does not have built-in regex support",
        )

    # --- Struct ---

    def write_struct_open(self, w: StringIO) -> None:
        w.write("json_object(")

    # write_struct_close: inherits the base `)` default.

    # --- Validation ---

    def max_identifier_length(self) -> int:
        return 0  # No limit

    def reserved_words(self) -> frozenset[str]:
        return _SQLITE_RESERVED

    def reserved_words_label(self) -> str:
        return "SQLite"

    def validate_field_name(self, name: str) -> None:
        validate_sql_field_name(
            name, reserved=_SQLITE_RESERVED, keyword_label="SQLite"
        )

    # --- Capabilities ---

    def supports_native_arrays(self) -> bool:
        return False

    def supports_jsonb(self) -> bool:
        return False
