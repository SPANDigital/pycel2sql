"""Abstract base class for SQL dialects."""

from __future__ import annotations

import enum
from abc import ABC, abstractmethod
from collections.abc import Callable, Sequence
from io import StringIO
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from pycel2sql import _reserved_words
from pycel2sql._errors import InvalidArgumentsError, UnsupportedDialectFeatureError
from pycel2sql._utils import validate_json_key_format, validate_sql_field_name

if TYPE_CHECKING:
    from pycel2sql._analysis_types import (
        IndexPattern,
        IndexRecommendation,
        PatternType,
    )


class DialectName(enum.StrEnum):
    POSTGRESQL = "postgresql"
    MYSQL = "mysql"
    SQLITE = "sqlite"
    DUCKDB = "duckdb"
    BIGQUERY = "bigquery"
    SPARK = "spark"
    OPENSEARCH = "opensearch"


WriteFunc = Callable[[], None]


class JsonListStep(str):
    """A list index as a step of a JSON key path. A step is told from a key
    by its type, never by its text: a key is a plain ``str``, checked as a
    plain name wherever it reaches SQL, so a key shaped like a step
    (``"[0]"``) is refused as a key and never read as an index (conformance
    SPEC.md, "Keys that are not plain names", "A chain after a list index").

    ``list_index`` is the index of a literal step. ``write_index`` writes the SQL
    of a computed one, ``K``, an int that is NULL wherever CEL fails on the
    index ("Computed list indexes", "An index into a JSON list"). A step with
    neither reads nothing (a literal index that is negative, a fraction, or
    2^31 or more, "List indexes that read nothing"): the converter writes
    such a read as NULL, and no dialect writes a path through it."""

    list_index: int | None
    write_index: WriteFunc | None

    def __new__(
        cls, text: str, index: int | None = None, write_index: WriteFunc | None = None
    ) -> JsonListStep:
        step = super().__new__(cls, text)
        step.list_index = index
        step.write_index = write_index
        return step


class ValueWriter:
    """A writer of the value a membership test looks for, which says whether
    its SQL may name a column without a table (``key``, ``value``): inside a
    subquery over ``json_each`` such a name is the subquery's own column,
    so a dialect writes the value outside the subquery then (conformance
    SPEC.md, "Membership in a ``dyn`` value")."""

    def __init__(
        self, write: WriteFunc, *, names_columns: bool, may_be_null: bool = False
    ) -> None:
        self._write = write
        self.names_columns = names_columns
        # Whether the value may be SQL NULL, a column's CEL null, which is in
        # no list and no map: membership is FALSE then, on every dialect, as
        # on PostgreSQL. Not a literal; a JSON value has forms of its own.
        self.may_be_null = may_be_null

    def __call__(self) -> None:
        self._write()


def value_names_columns(write_elem: WriteFunc) -> bool:
    """Whether ``write_elem`` may name a bare column (``ValueWriter``). A
    plain function: False."""
    return isinstance(write_elem, ValueWriter) and write_elem.names_columns


def value_may_be_null(write_elem: WriteFunc) -> bool:
    """Whether the value ``write_elem`` writes may be a column's NULL
    (``ValueWriter``). A plain function: False."""
    return isinstance(write_elem, ValueWriter) and write_elem.may_be_null


def json_list_step(index: int) -> JsonListStep:
    """A literal list index as a step of a JSON key path, ``[0]``."""
    if isinstance(index, bool) or not isinstance(index, int) or not 0 <= index <= 2**31 - 1:
        raise ValueError(f"list index {index!r} is not an int from 0 to 2^31 - 1")
    return JsonListStep(f"[{index}]", index)


def json_computed_step(write_index: WriteFunc) -> JsonListStep:
    """A computed list index as a step of a JSON key path: ``write_index``
    writes ``K``."""
    return JsonListStep("[?]", None, write_index)


def json_empty_step() -> JsonListStep:
    """A list index that reads nothing (``JsonListStep``)."""
    return JsonListStep("[-]")


def is_json_list_step(key: str) -> bool:
    """Whether ``key`` is a list step of any kind (``JsonListStep``)."""
    return isinstance(key, JsonListStep)


def json_list_step_index(key: str) -> int | None:
    """The index of a literal list step made by ``json_list_step``, or None
    for a key or a computed step. Told by type, never by text."""
    return key.list_index if isinstance(key, JsonListStep) else None


def json_step_writer(key: str) -> WriteFunc | None:
    """The writer of ``K`` of a computed list step, or None."""
    return key.write_index if isinstance(key, JsonListStep) else None


def json_path_reads_nothing(keys: Sequence[str]) -> bool:
    """Whether a path goes through a list index that reads nothing."""
    return any(
        isinstance(key, JsonListStep) and key.list_index is None and key.write_index is None
        for key in keys
    )


def json_path_has_computed_step(keys: Sequence[str]) -> bool:
    """Whether a path holds a computed list index."""
    return any(json_step_writer(key) is not None for key in keys)


def check_json_path_key(key: str) -> None:
    """Refuse, with ``InvalidFieldNameError``, a step of a JSON path that is
    neither a list step (``JsonListStep``) nor a plain name: the dialects
    write a key inside a SQL string or path, and accept nothing else there,
    whoever calls them (conformance SPEC.md, "Keys that are not plain
    names"). A step that reads nothing is refused too: no path goes through
    it."""
    if isinstance(key, JsonListStep):
        if key.list_index is None and key.write_index is None:
            # The converter writes a read through it as NULL where the
            # suite says so; elsewhere the index is refused, as before
            # v0.34.0.
            raise InvalidArgumentsError(
                "list index out of range",
                "a list index that is negative, a fraction, or 2^31 or more reads nothing",
            )
        return
    validate_json_key_format(key)


def json_path_has_list_step(keys: Sequence[str]) -> bool:
    """Whether a JSON key path holds a list index."""
    return any(is_json_list_step(key) for key in keys)


def _path_segments(
    keys: Sequence[str], escape: Callable[[str], str] | None
) -> list[str | WriteFunc]:
    """The JSON path of ``keys`` as text segments and, between them, the
    writers of computed indexes: ``['$.rows[', K, '].a.b']``."""
    esc = escape or (lambda key: key.replace("'", "''"))
    segments: list[str | WriteFunc] = []
    text = "$"
    for key in keys:
        check_json_path_key(key)
        if isinstance(key, JsonListStep):
            if key.write_index is not None:
                segments.append(text + "[")
                segments.append(key.write_index)
                text = "]"
            else:
                text += f"[{key.list_index}]"
            continue
        text += "." + esc(key)
    segments.append(text)
    return segments


def json_path(keys: Sequence[str], escape: Callable[[str], str] | None = None) -> str:
    """The JSON path ``$.a[0].b`` of ``keys``, list steps included, each key
    escaped by ``escape`` (default: a quote doubled, for a SQL string). A key
    that is neither a list step nor a plain name raises
    ``InvalidFieldNameError``: nothing but a plain name or ``[n]`` reaches
    the SQL string, whoever calls (conformance SPEC.md, "Keys that are not
    plain names"). A computed index has no literal path: ``ValueError``
    (``Dialect.write_json_path_sql`` writes one)."""
    segments = _path_segments(keys, escape)
    if len(segments) != 1:
        raise ValueError("a JSON path with a computed list index is no literal")
    text = segments[0]
    assert isinstance(text, str)
    return text


"""Callback that writes a sub-expression to the shared StringIO buffer."""


class Dialect(ABC):
    """Abstract base class defining the SQL dialect interface.

    All SQL-syntax-specific code lives behind this interface.
    Methods receive a StringIO writer and callback functions for sub-expressions.
    """

    # CEL type name -> SQL type name. Subclasses populate this; consumed by the
    # default ``write_type_name`` below.
    TYPE_MAP: dict[str, str] = {}

    # --- Literals ---

    def write_string_literal(self, w: StringIO, value: str) -> None:
        """Default: single-quoted with ``'`` doubled.

        Correct only where a backslash is an ordinary character inside a quoted
        string (PostgreSQL, SQLite, DuckDB). Dialects that treat a backslash as
        an escape character (MySQL, BigQuery, Spark) MUST override this and
        escape it too: otherwise a value ending in a backslash swallows the
        closing quote and the rest of the value runs on as SQL.

        Every inlined value goes through this method. Dialect code must not
        write quotes around a value by hand.
        """
        escaped = value.replace("'", "''")
        w.write(f"'{escaped}'")

    @abstractmethod
    def write_bytes_literal(self, w: StringIO, value: bytes) -> None:
        """Write ``value`` as a binary literal.

        Used where something else gives the literal its type, such as the other
        operand of a comparison. Where the dialect's form is an untyped string
        (PostgreSQL, DuckDB), override ``write_typed_bytes_literal`` too.
        """

    def write_typed_bytes_literal(self, w: StringIO, value: bytes) -> None:
        """Write ``value`` as a literal that is binary without any context.

        Used where nothing else gives the literal a type, as in ``size(b"...")``.
        Default: ``write_bytes_literal``, for dialects whose form is binary
        already (``X'..'``, ``b"..."``).
        """
        self.write_bytes_literal(w, value)

    @abstractmethod
    def write_param_placeholder(self, w: StringIO, param_index: int) -> None: ...

    # --- Operators ---

    def write_string_concat(
        self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc
    ) -> None:
        """Default: SQL-standard ``||`` concatenation. Override for function-style concat."""
        write_lhs()
        w.write(" || ")
        write_rhs()

    def write_list_concat(
        self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc
    ) -> None:
        """Concatenation of two lists (CEL ``list + list``).

        Default: ``lhs || rhs``, which PostgreSQL, DuckDB, BigQuery and Spark
        define on arrays. Override where lists are not arrays (MySQL's JSON
        arrays: ``JSON_MERGE_PRESERVE``).
        """
        write_lhs()
        w.write(" || ")
        write_rhs()

    def json_concat_right_operand_needs_parentheses(self) -> bool:
        """Whether a JSON access on the right of string concatenation is parenthesized.

        PostgreSQL gives ``||`` and ``->>`` the same precedence, left to right,
        so ``'x' || page->>'title'`` is ``('x' || page)->>'title'``. Default:
        False.
        """
        return False

    def write_like_pattern_concat(
        self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc
    ) -> None:
        """Join the parts of a ``LIKE`` pattern built from an expression, such
        as the escaped prefix of ``startsWith`` and ``'%'``.

        Default: ``lhs || rhs``. Override where ``||`` is not concatenation
        (MySQL, where it is logical OR).
        """
        write_lhs()
        w.write(" || ")
        write_rhs()

    @abstractmethod
    def write_regex_match(
        self, w: StringIO, write_target: WriteFunc, pattern: str, case_insensitive: bool
    ) -> None:
        """``target`` matches the literal ``pattern``, already converted by
        ``convert_regex`` (which validated it and took off a leading ``(?i)``,
        reported as ``case_insensitive``)."""
        ...

    def write_regex_match_expr(
        self, w: StringIO, write_target: WriteFunc, write_pattern: WriteFunc
    ) -> None:
        """``target`` matches a pattern that is not a literal, such as a column.

        The pattern is only known when the query runs, so it is passed to the
        engine unchanged: nothing translates it from RE2, validates it, or
        reads a ``(?i)`` flag in it. Use the operator the dialect uses for a
        literal pattern. Default: raise ``UnsupportedDialectFeatureError``, so a
        dialect written before this hook existed refuses rather than guesses.
        """
        raise UnsupportedDialectFeatureError(
            "matches() with a non-literal pattern is not supported by this dialect",
            f"{type(self).__name__} does not implement write_regex_match_expr",
        )

    def write_boolean_field_predicate(self, w: StringIO, write_field: WriteFunc) -> None:
        """A boolean column used directly as a predicate: the whole condition,
        an operand of ``AND``/``OR``/``NOT``, a ``CASE WHEN`` condition or a
        comprehension's condition.

        Default: the column as is. Override where a bare column is not a
        predicate (OpenSearch, which ignores one: ``column = true``).
        """
        write_field()

    def write_bool_comparison(
        self, w: StringIO, write_expr: WriteFunc, value: bool, *, is_not: bool
    ) -> None:
        """``expr == true/false`` (or ``!=`` with ``is_not``).

        Default: ``expr IS [NOT] TRUE`` / ``expr IS [NOT] FALSE``. Override
        where those forms are not available (OpenSearch: ``expr = true``,
        ``NOT expr = true``).
        """
        write_expr()
        w.write(" IS NOT " if is_not else " IS ")
        w.write("TRUE" if value else "FALSE")

    def write_conditional_int_literal(self, w: StringIO, write_literal: WriteFunc) -> None:
        """An integer literal that is a branch of a conditional whose other
        branch is not an integer literal. Default: the literal. OpenSearch
        overrides it with ``CAST(n AS LONG)``: the branches of a ``CASE`` must
        have one type there, and an int column is a ``LONG`` where a literal
        is an ``INTEGER`` (conformance SPEC.md, "Conditionals")."""
        write_literal()

    def write_condition_bool_comparison(
        self, w: StringIO, write_expr: WriteFunc, value: bool, *, is_not: bool
    ) -> None:
        """A condition that is not a column (a comparison, a function, a
        comprehension) compared with ``true`` or ``false``: ``!=`` wherever it
        is and ``==`` below the top (conformance SPEC.md, "Comparisons with
        true and false"). It must be NULL where the condition is, which ``IS
        [NOT] TRUE`` is not. Default: ``(expr) = TRUE``, ``(expr) != FALSE``;
        the parentheses, since PostgreSQL's comparisons do not associate."""
        w.write("(")
        write_expr()
        w.write(") != " if is_not else ") = ")
        w.write("TRUE" if value else "FALSE")

    def write_null_safe_ne(self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc) -> None:
        """``x != v`` where ``x`` is a column or an element of a list of
        scalars, whose NULL is CEL's ``null``, and ``null != v`` is true
        (conformance SPEC.md, "NULL columns"). Default: ``x IS DISTINCT FROM
        v`` (PostgreSQL, DuckDB, BigQuery)."""
        write_lhs()
        w.write(" IS DISTINCT FROM ")
        write_rhs()

    def write_null_safe_eq(self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc) -> None:
        """``x == v`` below the top of the condition, for ``x`` as in
        ``write_null_safe_ne``: FALSE, not NULL, for a NULL ``x``. Default:
        ``x IS NOT DISTINCT FROM v``."""
        write_lhs()
        w.write(" IS NOT DISTINCT FROM ")
        write_rhs()

    def generated_name_max_length(self) -> int | None:
        """The longest name the dialect takes for a generated iteration
        variable name (conformance SPEC.md, "JSON lists"), in characters (a
        CEL identifier is ASCII, so bytes too): the base of a longer name is
        truncated to leave room for its suffix. None where there is no
        limit. This is the limit for an alias, which can differ from
        ``max_identifier_length``, the check of a field name. Default: None
        (SQLite, DuckDB, Spark and OpenSearch, which took names of 1,000
        characters)."""
        return None

    def compares_two_columns(self) -> bool:
        """Whether ``==`` and ``!=`` of two columns, either of which may be
        NULL, have a form (conformance SPEC.md, "NULL columns"). OpenSearch,
        which cannot tell a missing field from a value on either side, says
        False, and conversion fails. Default: True."""
        return True

    def null_safe_eq_in_case_condition_only(self) -> bool:
        """Whether ``write_null_safe_eq`` is used only in the condition of a
        conditional, rather than wherever ``==`` is below the top. OpenSearch,
        whose pushed-down negation makes ``x = v`` and ``NOT x = v`` each
        other's negation, says True. Default: False."""
        return False

    def literal_list_membership_is_null_safe(self) -> bool:
        """Whether membership of a NULL column in a literal list is already
        false, so that below the top it needs no ``CASE WHEN x IS NULL THEN
        FALSE ELSE ... END`` (conformance SPEC.md, "NULL columns"): MySQL's
        ``JSON_OVERLAPS(JSON_ARRAY(x), ...)``. Default: False."""
        return False

    def supports_membership_in_conditional_list(self) -> bool:
        """Whether ``x in (c ? l1 : l2)`` has a form. False for OpenSearch,
        where a ``CASE`` runs as a script that reads only the first value of
        a list field (conformance SPEC.md, "Limits"). Default: True."""
        return True

    def write_constant_condition(self, w: StringIO, value: bool) -> None:
        """A condition that is constant: a boolean literal that is the whole
        condition or an operand of ``AND``/``OR``/``NOT`` (or a ``CASE WHEN``
        or comprehension condition), and membership in or ``exists()`` over an
        empty list literal (conformance SPEC.md, "Empty lists").

        Default: ``TRUE`` / ``FALSE``. Override where a literal is not a
        condition (OpenSearch drops one: ``1 = 1`` / ``1 = 0``).
        """
        w.write("TRUE" if value else "FALSE")

    def write_negated_regex_match(
        self, w: StringIO, write_target: WriteFunc, pattern: str, case_insensitive: bool
    ) -> None:
        """The negation of ``write_regex_match``, used only where
        ``pushes_negation_down()``. Default: ``NOT`` before the match."""
        w.write("NOT ")
        self.write_regex_match(w, write_target, pattern, case_insensitive)

    def write_negated_regex_match_expr(
        self, w: StringIO, write_target: WriteFunc, write_pattern: WriteFunc
    ) -> None:
        """The negation of ``write_regex_match_expr``, used only where
        ``pushes_negation_down()``. Default: ``NOT`` before the match."""
        w.write("NOT ")
        self.write_regex_match_expr(w, write_target, write_pattern)

    def pushes_negation_down(self) -> bool:
        """Whether ``!`` is written by pushing the negation down to the leaves
        of its operand instead of as ``NOT (...)``.

        Where True, ``NOT (a AND b)`` is ``NOT a OR NOT b``, a comparison takes
        the inverse operator, ``x IN (a, b)`` is ``x != a AND x != b``, ``IS
        NULL`` and ``IS NOT NULL`` swap, a boolean column ``b`` is
        ``write_bool_comparison(b, False)``, and the string and regex
        predicates use their ``write_negated_*`` hooks; any other operand of
        ``!`` raises ``UnsupportedDialectFeatureError``. Default: False.
        OpenSearch's ``NOT`` is a ``must_not`` query, which selects documents
        whose field is missing (conformance SPEC.md, "OpenSearch").
        """
        return False

    @abstractmethod
    def write_like_escape(self, w: StringIO) -> None: ...

    @abstractmethod
    def write_array_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None: ...

    def write_json_value_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        """Membership of a JSON value (a field of a JSON column or a JSON
        variable, read as other comparisons read it) in a list that is not
        held in JSON. The membership must be NULL where the value is (a
        missing key), so that its negation selects nothing either
        (conformance SPEC.md, "A JSON value in a list").

        Default: ``write_array_membership``. MySQL overrides it with
        ``v MEMBER OF(list)``, as its ``JSON_OVERLAPS(JSON_ARRAY(v), ...)`` is
        false, not NULL, for a NULL ``v``.
        """
        self.write_array_membership(w, write_elem, write_array)

    def write_json_value_in_json_array(
        self,
        w: StringIO,
        json_func: str | None,
        write_elem: WriteFunc,
        write_array: WriteFunc,
    ) -> None:
        """Membership of a JSON value (as in ``write_json_value_membership``)
        in a list held in JSON. ``json_func`` is None for a list in a JSON
        variable, which goes through ``write_nested_json_array_membership``;
        otherwise ``write_json_array_membership`` with it. MySQL overrides it
        with ``v MEMBER OF(array)``.
        """
        if json_func is None:
            self.write_nested_json_array_membership(w, write_elem, write_array)
        else:
            self.write_json_array_membership(w, json_func, write_elem, write_array)

    # --- Type Casting ---

    @abstractmethod
    def write_cast_to_numeric(self, w: StringIO, write_expr: WriteFunc) -> None: ...

    def write_json_number(self, w: StringIO, write_access: WriteFunc) -> None:
        """A JSON value whose CEL type is a number, extracted as text, made a number.

        Written the same way wherever it appears (comparison, arithmetic).
        Default: the access in parentheses, then ``write_cast_to_numeric``
        (PostgreSQL ``(x->>'k')::numeric``, MySQL ``(x->>'$.k') + 0``).
        Override where the cast is a function (BigQuery).
        """

        def write_parenthesized() -> None:
            w.write("(")
            write_access()
            w.write(")")

        self.write_cast_to_numeric(w, write_parenthesized)

    def write_json_int(
        self, w: StringIO, write_access: WriteFunc, cel_type_name: str = "int"
    ) -> None:
        """A JSON value whose CEL type is ``cel_type_name`` (``int`` or
        ``uint``), as an operand of integer ``/`` or ``%`` or in the argument
        of ``timestamp()``: cast to the dialect's type for it
        (``CAST(x->>'k' AS BIGINT)``) so that the division truncates
        (conformance SPEC.md, "JSON numbers"). A uint takes the unsigned type
        where there is one (MySQL ``UNSIGNED``, DuckDB ``UBIGINT``), so that
        a value above the largest signed integer keeps its sign. OpenSearch
        keeps ``write_json_number``, a ``long`` already."""
        w.write("CAST(")
        write_access()
        w.write(" AS ")
        self.write_type_name(w, cel_type_name)
        w.write(")")

    def json_uint_type(self) -> str | None:
        """The exact SQL type a JSON uint, a value of a ``map<string,uint>``
        variable up to 2^64 - 1, is cast to wherever it is (conformance
        SPEC.md, "JSON uints"), or None where there is none and a JSON uint
        fails with ``unsupported-dialect-feature``. Default: the type of
        ``uint`` (MySQL ``UNSIGNED``, DuckDB ``UBIGINT``)."""
        return self.TYPE_MAP.get("uint", "UINT")

    def write_json_uint(self, w: StringIO, write_access: WriteFunc) -> None:
        """A JSON uint read as text by ``write_access``, cast to
        ``json_uint_type()``: ``CAST(x->>'$.k' AS UNSIGNED)``."""
        type_name = self.json_uint_type()
        if type_name is None:
            raise UnsupportedDialectFeatureError(
                "a JSON uint is not supported",
                f"{type(self).__name__} has no exact type for a uint above 2^63 - 1",
            )
        w.write("CAST(")
        write_access()
        w.write(f" AS {type_name})")

    def uint_division_operator(self) -> str | None:
        """``int_division_operator`` where an operand is a JSON uint
        (``write_json_uint``). Default: the same."""
        return self.int_division_operator()

    def write_uint_literal(self, w: StringIO, value: int) -> None:
        """A uint literal: its digits."""
        w.write(str(value))

    def json_int_is_one_term(self) -> bool:
        """True if ``write_json_int`` is one term, which takes no parentheses
        of its own as an operand of ``*`` or ``/`` (a cast). False where it is
        ``write_json_number``'s form, which keeps them (OpenSearch)."""
        return True

    # --- Integer division ---

    def accessor_is_integer(self) -> bool:
        """True if the SQL of every timestamp and duration accessor
        (``x.getFullYear()``) has an integer type. False on PostgreSQL, whose
        ``EXTRACT`` returns ``numeric``: there an accessor in an operand of
        integer ``/`` is cast to the integer type, so that the division
        truncates (``EXTRACT(YEAR FROM x) / 100`` would be 20.24)."""
        return True

    def int_division_operator(self) -> str | None:
        """The infix operator of CEL's ``/`` between two ints, which truncates
        toward zero (conformance SPEC.md, "Integer division"); its operands
        are parenthesized as for ``*``. None where it is ``DIV(a, b)``
        (BigQuery). Default ``/``, which truncates two integers on
        PostgreSQL, SQLite and OpenSearch."""
        return "/"

    def modulo_operator(self) -> str | None:
        """The infix operator of CEL's ``%``, with the sign of the dividend.
        None for ``MOD(a, b)`` (the default); ``%`` on OpenSearch, whose
        ``MOD()`` has the sign of the divisor, and on SQLite, whose ``MOD()``
        is a REAL and wrong above 2^53."""
        return None

    def write_type_name(self, w: StringIO, cel_type_name: str) -> None:
        """Default: look up ``TYPE_MAP``, falling back to the upper-cased CEL name."""
        w.write(self.TYPE_MAP.get(cel_type_name, cel_type_name.upper()))

    def write_bool_to_int_cast(
        self, w: StringIO, cel_type_name: str, write_expr: WriteFunc
    ) -> None:
        """``int(x)`` / ``uint(x)`` where ``x`` is known to be boolean.

        Default: the ordinary cast. Override where the dialect's integer type
        cannot be cast from a boolean (PostgreSQL's ``BIGINT``).
        """
        w.write("CAST(")
        write_expr()
        w.write(" AS ")
        self.write_type_name(w, cel_type_name)
        w.write(")")

    def write_bool_to_string_cast(
        self,
        w: StringIO,
        write_expr: WriteFunc,
        write_negated: WriteFunc,
        nullable: bool,
    ) -> None:
        """``string(x)`` where ``x`` is known to be boolean; CEL gives ``"true"`` / ``"false"``.

        ``write_negated`` writes ``NOT x``. ``nullable`` is False only when ``x``
        is a boolean literal, which cannot be NULL.

        Default: the ordinary cast, which gives NULL for NULL. Override where
        the dialect has no boolean type and the cast would give ``'1'`` / ``'0'``
        (MySQL, SQLite); the override must still give NULL for NULL.
        """
        w.write("CAST(")
        write_expr()
        w.write(" AS ")
        self.write_type_name(w, "string")
        w.write(")")

    def write_string_length(self, w: StringIO, write_expr: WriteFunc) -> None:
        """Length of a string in characters, which is what CEL's ``size()`` counts.

        Default: ``LENGTH(expr)``. Override where ``LENGTH`` counts bytes (MySQL).
        Not used for bytes values, whose length is a byte count.
        """
        w.write("LENGTH(")
        write_expr()
        w.write(")")

    def write_bytes_length(self, w: StringIO, write_expr: WriteFunc) -> None:
        """Length of a bytes value in bytes, which is what CEL's ``size()`` counts.

        Default: ``LENGTH(expr)``. Override where ``LENGTH`` takes no binary
        value (DuckDB).
        """
        w.write("LENGTH(")
        write_expr()
        w.write(")")

    @abstractmethod
    def write_epoch_extract(self, w: StringIO, write_expr: WriteFunc) -> None: ...

    @abstractmethod
    def write_timestamp_cast(self, w: StringIO, write_expr: WriteFunc) -> None: ...

    def write_timestamp_from_unix_seconds(self, w: StringIO, write_expr: WriteFunc) -> None:
        """``timestamp(n)`` of an int: the instant ``n`` seconds after the Unix
        epoch (the conformance suite's SPEC.md, "Timestamps from numbers").
        The default is ``write_timestamp_cast``, which reads seconds only on
        Spark; every other dialect overrides it."""
        self.write_timestamp_cast(w, write_expr)

    def write_timestamp_literal_cast(
        self, w: StringIO, write_expr: WriteFunc, fraction_digits: int
    ) -> None:
        """``timestamp(s)`` of a string literal whose fraction of a second has
        ``fraction_digits`` digits, trailing zeros not counted. The default is
        ``write_timestamp_cast``; MySQL and SQLite keep the fraction (the
        conformance suite's SPEC.md, "Timestamp literals")."""
        self.write_timestamp_cast(w, write_expr)

    # --- Arrays ---

    @abstractmethod
    def write_array_literal_open(self, w: StringIO) -> None: ...

    @abstractmethod
    def write_array_literal_close(self, w: StringIO) -> None: ...

    @abstractmethod
    def write_array_length(
        self, w: StringIO, dimension: int, write_expr: WriteFunc
    ) -> None: ...

    def write_split_length(self, w: StringIO, write_split: WriteFunc) -> None:
        """Length of the array a string's split() produces.

        The split of a NULL string is NULL, and so is its length: CEL fails on
        ``null.split(...)``, so no COALESCE(..., 0) goes around it (the
        conformance suite's SPEC.md, "Splitting a string"). The default is the
        array length; dialects whose array length takes a COALESCE override
        this.
        """
        self.write_array_length(w, 1, write_split)

    @abstractmethod
    def write_list_index(
        self, w: StringIO, write_array: WriteFunc, write_index: WriteFunc
    ) -> None: ...

    @abstractmethod
    def write_list_index_const(
        self, w: StringIO, write_array: WriteFunc, index: int
    ) -> None: ...

    def write_text_list_index_const(
        self, w: StringIO, write_array: WriteFunc, index: int, *, column: bool
    ) -> None:
        """An element of a list of strings at an integer literal ``index``,
        read as text. ``column`` says the list is a column. Default: as any
        element (``write_list_index_const``)."""
        self.write_list_index_const(w, write_array, index)

    def write_text_list_index(
        self, w: StringIO, write_array: WriteFunc, write_index: WriteFunc
    ) -> None:
        """An element of a list of strings at a computed index, read as text.
        Default: as any element (``write_list_index``)."""
        self.write_list_index(w, write_array, write_index)

    def write_empty_list_branch(self, w: StringIO) -> bool:
        """Write an empty list literal that is a branch of a conditional whose
        other branch is a list, and return True; or return False to write it
        as any list literal (the default, typed by the other branches on
        MySQL, DuckDB, BigQuery and Spark)."""
        return False

    def subscript_is_call(self) -> bool:
        """Whether a list index is a function call whose list is an argument
        (Spark's ``get(L, i)``), so that the list needs no parentheses of its
        own. Default: False."""
        return False

    def subscript_needs_parentheses(self) -> bool:
        """Whether a subscripted list must be parenthesized unless it is a column.

        PostgreSQL subscripts a column reference directly (``col[1]``) but any
        other expression, such as ``ARRAY[1, 2]``, ``ARRAY(SELECT ...)`` or a
        function call, only in parentheses: ``(ARRAY[1, 2])[1]``. When this is
        True the converter wraps every subscripted operand that is not a column
        reference before passing it to ``write_list_index`` /
        ``write_list_index_const``. Default: False.
        """
        return False

    @abstractmethod
    def write_empty_typed_array(self, w: StringIO, type_name: str) -> None: ...

    # --- JSON ---

    @abstractmethod
    def write_json_field_access(
        self, w: StringIO, write_base: WriteFunc, field_name: str, is_final: bool
    ) -> None: ...

    def check_json_list_index(self) -> None:
        """Refuse a list index into a JSON value where the dialect has none,
        a read that reads nothing included (OpenSearch). Default: accept."""

    def write_json_path_sql(
        self, w: StringIO, keys: Sequence[str], escape: Callable[[str], str] | None = None
    ) -> None:
        """The JSON path of ``keys`` as a SQL string, ``'$.rows[0].a'``; with
        a computed index, the string joined from its parts and ``K``
        (``write_json_path_concat``): ``'$.rows[' || (K) || '].a'``."""
        segments = _path_segments(keys, escape)
        if len(segments) == 1:
            w.write(f"'{segments[0]}'")
            return
        self.write_json_path_concat(w, segments)

    def write_json_path_concat(self, w: StringIO, segments: list[str | WriteFunc]) -> None:
        """A JSON path joined from text and the SQL of computed indexes.
        Default: ``'$.rows[' || (K) || '].a'`` (SQLite, DuckDB), each index
        in parentheses, as ``||`` binds more tightly than every other binary
        operator on SQLite (conformance SPEC.md, "Computed list indexes")."""
        for n, segment in enumerate(segments):
            if n:
                w.write(" || ")
            if isinstance(segment, str):
                w.write(f"'{segment}'")
            else:
                w.write("(")
                segment()
                w.write(")")

    def list_index_int_type(self) -> str:
        """The SQL type a computed index into a JSON list is cast to
        (conformance SPEC.md, "An index into a JSON list"). Default:
        ``INTEGER``."""
        return "INTEGER"

    def json_number_type_test(self) -> str | None:
        """What follows the JSON type of a value (``write_json_type``) to
        test that it is a number: PostgreSQL ``= 'number'``. None where there
        is no test, the number read being NULL for anything else (Spark).
        Default: None."""
        return None

    def write_json_index_number(
        self,
        w: StringIO,
        write_base: WriteFunc,
        keys: list[str],
        is_jsonb: bool,
        write_text: WriteFunc,
    ) -> None:
        """``v`` of an index read from JSON, the JSON number at ``keys`` as a
        number, given ``write_text``, its read as text. Default:
        ``write_json_number``."""
        self.write_json_number(w, write_text)

    def write_int_list_index(self, w: StringIO, write_index: WriteFunc) -> None:
        """``K`` of an index whose CEL type is int: ``CASE WHEN i BETWEEN 0
        AND 2147483647 THEN i END``, NULL where CEL fails on it (conformance
        SPEC.md, "An index into a JSON list")."""
        w.write("CASE WHEN ")
        write_index()
        w.write(" BETWEEN 0 AND 2147483647 THEN ")
        self.write_int_list_index_value(w, write_index)
        w.write(" END")

    def write_int_list_index_value(self, w: StringIO, write_index: WriteFunc) -> None:
        """The ``THEN`` of ``write_int_list_index``. Default: the index."""
        write_index()

    def write_json_number_list_index(
        self,
        w: StringIO,
        write_base: WriteFunc,
        keys: list[str],
        is_jsonb: bool,
        write_text: WriteFunc,
    ) -> None:
        """``K`` of an index read from JSON, the value at ``keys`` of
        ``write_base`` (``write_text``: its read as text): ``CASE WHEN <JSON
        number> THEN CASE WHEN v BETWEEN 0 AND 2147483647 AND v = FLOOR(v)
        THEN CAST(v AS <int>) END END``, NULL for a negative index, a
        fraction, a string or null, as CEL fails there (conformance SPEC.md,
        "An index into a JSON list")."""

        def write_v() -> None:
            self.write_json_index_number(w, write_base, keys, is_jsonb, write_text)

        test = self.json_number_type_test()
        if test is not None:
            w.write("CASE WHEN ")
            self.write_json_type(w, write_base, keys, is_jsonb)
            w.write(f" {test} THEN ")
        w.write("CASE WHEN ")
        write_v()
        w.write(" BETWEEN 0 AND 2147483647 AND ")
        write_v()
        w.write(" = FLOOR(")
        write_v()
        w.write(") THEN CAST(")
        write_v()
        w.write(f" AS {self.list_index_int_type()}) END")
        if test is not None:
            w.write(" END")

    def write_json_read_null_test(
        self, w: StringIO, is_jsonb: bool, *, missing_is_null: bool = False
    ) -> None:
        """The null test of a read that reads nothing, NULL: PostgreSQL
        ``jsonb_typeof(NULL) = 'null'`` (conformance SPEC.md, "List indexes
        that read nothing"). Default: raise, as ``write_json_null_test``."""
        raise UnsupportedDialectFeatureError(
            "comparing a JSON value that may be null is not supported by this dialect",
            f"{type(self).__name__} has no JSON null test",
        )

    def write_json_path(
        self, w: StringIO, write_base: WriteFunc, keys: list[str]
    ) -> None:
        """Access ``keys`` (at least one) in turn inside the JSON value ``write_base``.

        The result is the last value as text. Default: one
        ``write_json_field_access`` per key, the last with ``is_final=True``.
        Override where a chain of single steps is not valid SQL: MySQL allows
        ``->``/``->>`` only after a column, and DuckDB 2.0 parses
        ``a->'k'->>'j' = 'v'`` as ``a->('k'->>('j' = 'v'))``.
        """
        base = write_base
        for key in keys[:-1]:
            def step(prev: WriteFunc = base, k: str = key) -> None:
                self.write_json_field_access(w, prev, k, False)
            base = step
        self.write_json_field_access(w, base, keys[-1], True)

    def write_json_list_index(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], index: int
    ) -> None:
        """Element ``index`` of the list at ``keys`` (none where the JSON
        value is the list itself) inside the JSON value ``write_base``, as text: the index is a step of the path
        (conformance SPEC.md, "JSON lists"). Default: ``->`` for each key and
        ``->>`` for the index, ``doc->'labels'->>0`` (PostgreSQL)."""
        write_base()
        for key in keys:
            check_json_path_key(key)
            step = json_list_step_index(key)
            if step is not None:
                w.write(f"->{step}")
                continue
            escaped = key.replace("'", "''")
            w.write(f"->'{escaped}'")
        w.write(f"->>{index}")

    def write_json_path_as_json(
        self, w: StringIO, write_base: WriteFunc, keys: list[str]
    ) -> None:
        """Access ``keys`` (at least one) inside the JSON value ``write_base``,
        keeping the last value as JSON rather than text.

        Used where the value is a JSON array that a function reads as JSON,
        such as the list of a ``x in doc.labels`` membership test: as text it
        is not an array (``jsonb_array_elements_text(doc->>'labels')`` does not
        exist on PostgreSQL, and BigQuery's ``JSON_VALUE`` of an array is NULL).
        Default: one ``write_json_field_access`` per key, every one with
        ``is_final=False`` (PostgreSQL ``doc->'labels'``, BigQuery
        ``JSON_QUERY(doc, '$.labels')``).
        """
        base = write_base
        for key in keys[:-1]:
            def step(prev: WriteFunc = base, k: str = key) -> None:
                self.write_json_field_access(w, prev, k, False)
            base = step
        self.write_json_field_access(w, base, keys[-1], False)

    def write_json_value(
        self,
        w: StringIO,
        write_base: WriteFunc,
        keys: list[str],
        *,
        as_json: bool,
        is_jsonb: bool,
    ) -> None:
        """Read the path ``keys`` (at least one, list steps included) inside
        the JSON value ``write_base``, as JSON where ``as_json`` and as text
        otherwise; ``is_jsonb`` is False for a PostgreSQL ``json`` value.
        The converter reads every JSON chain through this. Default:
        ``write_json_path_as_json`` or ``write_json_path``."""
        if as_json:
            self.write_json_path_as_json(w, write_base, keys)
        else:
            self.write_json_path(w, write_base, keys)

    def json_comparison_operand_needs_parentheses(self) -> bool:
        """Whether a one-step JSON access is parenthesized as a comparison operand.

        DuckDB before 2.0 parses ``->``/``->>`` with lower precedence than
        whatever stands to their left: ``age > 30 AND page->>'t' = 'x'`` reads
        ``age > 30 AND page`` as the left operand of ``->>``, and
        ``'x' = page->>'t'`` reads as ``('x' = page)->>'t'``. When this is True
        the converter writes such an access in parentheses, except as the left
        operand of a comparison that nothing can precede: the whole condition,
        or the whole of a parenthesized group. Default: False.
        """
        return False

    @abstractmethod
    def write_json_existence(
        self, w: StringIO, is_jsonb: bool, field_name: str, write_base: WriteFunc
    ) -> None: ...

    def write_json_path_existence(
        self, w: StringIO, is_jsonb: bool, write_base: WriteFunc, keys: list[str]
    ) -> None:
        """``has()`` of a path of two or more ``keys`` inside the JSON value
        ``write_base``. A key whose value is JSON null is present.

        Default: the path as text ``IS NOT NULL``, which misses a JSON null.
        Override with a test of the path itself.
        """
        self.write_json_path(w, write_base, keys)
        w.write(" IS NOT NULL")

    def json_has_needs_object_guard(self) -> bool:
        """Whether ``has()`` of a JSON key, away from the top of the
        condition, is guarded by a test that its parent is an object:
        ``CASE WHEN <parent is an object> THEN <has() form> END``, NULL where
        CEL fails (conformance SPEC.md, "JSON key chains", "``has()`` where
        CEL fails"). Default: False, for a dialect whose form is NULL wherever
        the parent is not an object already (Spark) or that has no form
        (OpenSearch). Override with ``write_json_object_test``."""
        return False

    def write_json_has_guarded(
        self,
        w: StringIO,
        write_base: WriteFunc,
        keys: list[str],
        is_jsonb: bool,
        write_form: WriteFunc,
    ) -> None:
        """``has()`` of the path ``keys`` (at least one) inside the JSON value
        ``write_base`` away from the top, where ``json_has_needs_object_guard``:
        ``CASE WHEN <parent is an object> THEN <has() form> END``, the form
        written by ``write_form``. Override where the guard has more to test
        (MySQL, a list index on the way)."""
        w.write("CASE WHEN ")
        self.write_json_object_test(w, write_base, keys[:-1], is_jsonb)
        w.write(" THEN ")
        write_form()
        w.write(" END")

    def supports_has_on_json_loop_element(self) -> bool:
        """Whether ``has()`` of a key of the iteration variable of a
        comprehension over a JSON list can be written. False on Spark, whose
        elements come through ``from_json(..., 'ARRAY<STRING>')``, which
        gives a string holding JSON text and an object alike (conformance
        SPEC.md, "``has()`` on BigQuery and Spark"). Default: True."""
        return True

    def element_type_expr(self, iter_var: str) -> str | None:
        """The JSON type of the iteration variable ``iter_var`` of a
        comprehension over a JSON list, named as ``json_type_names`` says,
        where the element is not JSON the dialect can read again: SQLite
        ``r.type``, as ``json_type(r.value)`` parses a string element's bare
        text. Default: None."""
        return None

    def element_object_test(self, iter_var: str) -> str | None:
        """A condition true where the iteration variable ``iter_var`` of a
        comprehension over a JSON list is an object, written before any
        ``has()`` test on it, at the top too: SQLite's ``json_each`` gives a
        string element as its bare text, which ``json_type(r.value, '$.a')``
        parses, so ``r.type = 'object'`` (conformance SPEC.md, "JSON key
        chains", "``has()`` on a loop element"). ``iter_var`` is an
        identifier the converter has checked. Default: None, no test, where
        an element stays JSON."""
        return None

    def json_path_existence_is_case(self, keys: list[str]) -> bool:
        """Whether ``write_json_path_existence`` of ``keys`` writes a bare
        ``CASE ... END``, which ``NOT`` takes in parentheses. Default: False.
        """
        return False

    def write_json_object_test(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], is_jsonb: bool
    ) -> None:
        """A condition true where the value at ``keys`` (none: the value
        ``write_base`` itself) is a JSON object, and FALSE or NULL where it is
        missing, NULL or of another type: PostgreSQL ``jsonb_typeof(x->'a') =
        'object'``. The value is read as the JSON null test reads it
        (``write_json_null_test``). Default: raise, as no guard is written
        (``json_has_needs_object_guard``)."""
        raise UnsupportedDialectFeatureError(
            "testing that a JSON value is an object is not supported by this dialect",
            f"{type(self).__name__} has no JSON object test",
        )

    def write_json_null_test(
        self,
        w: StringIO,
        write_base: WriteFunc,
        keys: list[str],
        is_jsonb: bool,
        *,
        missing_is_null: bool = False,
    ) -> None:
        """A condition that is true where the value at ``keys`` (at least one)
        inside the JSON value ``write_base`` is JSON null, and NULL where the
        key is missing (conformance SPEC.md, "Missing keys and JSON null"):
        PostgreSQL ``jsonb_typeof(x->'k') = 'null'`` (``json_typeof`` where
        not ``is_jsonb``). The converter writes ``CASE WHEN <test> THEN ...
        ELSE <comparison> END`` around ``==`` of a ``dyn`` JSON value away from
        the top of the condition and around its ``!=``, as SQL gives NULL for
        a JSON null where CEL compares ``null``.

        With ``missing_is_null`` the test must be NULL, not FALSE, for a
        missing key: it is the null test ``N`` of the two-values form
        ``CASE WHEN Na OR Nb THEN Na AND Nb ELSE a = b END`` (SPEC.md, "Two
        values that can be null"). Every form here is NULL there already but
        Spark's ``is_variant_null()``, which is false.

        Default: raise ``UnsupportedDialectFeatureError`` (OpenSearch, which
        does not index a JSON null).
        """
        raise UnsupportedDialectFeatureError(
            "comparing a JSON value that may be null is not supported by this dialect",
            f"{type(self).__name__} has no test for a JSON null",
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
        """As ``write_json_null_test``, for the element ``index`` of the JSON
        list at ``keys`` (none: ``write_base`` is the list) inside the JSON
        value ``write_base``: true where the element is JSON null, and NULL
        where it or the list is missing (conformance SPEC.md, "Missing keys
        and JSON null": an index is a path step like a key). PostgreSQL
        ``jsonb_typeof(slots->0) = 'null'``.

        Default: raise ``UnsupportedDialectFeatureError`` (OpenSearch)."""
        raise UnsupportedDialectFeatureError(
            "comparing a JSON value that may be null is not supported by this dialect",
            f"{type(self).__name__} has no test for a JSON null",
        )

    def any_of_subquery_needs_truth_test(self) -> bool:
        """Whether ``TRUE IN (SELECT p FROM <JSON elements>)`` and ``FALSE NOT
        IN (...)`` (``exists()`` and ``all()`` over a list of objects) are
        written ``(<form>) = TRUE`` everywhere but ``FALSE NOT IN`` at the top
        of the condition, ``TRUE IN`` as the operand of a ``NOT`` at the top,
        and inside the ``CASE`` of a guarded list (conformance SPEC.md,
        "Missing keys and JSON null", v0.14.0).

        MySQL 8.0 and 8.4 make a semijoin of an ``IN`` subquery that is a
        conjunct once NOT is pushed through, and lose the correlation to
        ``JSON_TABLE``, selecting nothing: ``TRUE IN (...)``, ``NOT NOT (TRUE
        IN (...))`` and ``NOT (FALSE NOT IN (...))`` select no row, where ``(TRUE IN
        (...)) = TRUE`` and ``NOT ((FALSE NOT IN (...)) = TRUE)`` select the
        right ones. Default: False."""
        return False

    def json_array_membership_needs_coalesce(self) -> bool:
        """Whether membership in a list read from a JSON key, inside its guard
        below the top, is written ``COALESCE(<form>, FALSE)``: the form is
        NULL for a list that holds a JSON null and not the value (``=
        ANY``, ``IN UNNEST``, ``array_contains``), where CEL gives false
        (conformance SPEC.md, "NULL columns"). Default: False."""
        return False

    def list_columns_can_be_null(self) -> bool:
        """Whether a column of a native list type can be NULL, so that
        ``all()`` and, away from the top, ``exists()`` and ``exists_one()``
        over it are guarded ``CASE WHEN x IS NOT NULL THEN ... END``
        (conformance SPEC.md, "NULL list columns"). Default: True. BigQuery
        stores no NULL array."""
        return True

    def list_column_membership_needs_guard(self) -> bool:
        """Whether membership in a native list column away from the top is
        guarded ``CASE WHEN x IS NOT NULL THEN ... END``, because the form is
        false, not NULL, for a NULL list (SQLite's ``json_each(NULL)``,
        DuckDB's ``= ANY(NULL)``). Default: False."""
        return False

    def concat_membership_needs_guard(self) -> bool:
        """Whether membership in a concatenation of lists away from the top is
        guarded with the NULL test of its lists, because the form is false,
        not NULL, for a NULL list (conformance SPEC.md, "NULL lists in a
        concatenation"). Default: as for a list column."""
        return self.list_column_membership_needs_guard()

    def write_list_column_length(self, w: StringIO, write_list: WriteFunc) -> None:
        """``size()`` of a native list column, NULL for a NULL list, with no
        ``COALESCE(..., 0)`` (conformance SPEC.md, "NULL list columns").
        Default: ``write_split_length``, the bare array length."""
        self.write_split_length(w, write_list)

    def supports_lists_of_lists(self) -> bool:
        """Whether a list may hold lists. False on BigQuery, which has no
        array of arrays: a list of lists fails there with
        ``unsupported-dialect-feature`` (conformance SPEC.md, "Lists of
        lists"). Default: True."""
        return True

    def write_nested_list_length(self, w: StringIO, write_list: WriteFunc) -> None:
        """``size()`` of a list of lists, along its first dimension, NULL for
        a NULL list (as ``write_list_column_length``). Default:
        ``write_list_column_length``, which counts the first dimension on
        every dialect but PostgreSQL."""
        self.write_list_column_length(w, write_list)

    def json_column_membership_needs_guard(self) -> bool:
        """Whether membership in a repeated JSON column away from the top is
        guarded ``CASE WHEN col IS NOT NULL THEN ... END``, because the form
        is false, not NULL, for a NULL column (PostgreSQL's
        ``= ANY(ARRAY(SELECT jsonb_array_elements_text(NULL)))``, BigQuery's
        ``IN UNNEST(JSON_VALUE_ARRAY(NULL))``; conformance SPEC.md, "NULL list
        columns"). Default: True. Not where
        ``json_array_membership_is_null_safe`` holds."""
        return True

    def json_array_membership_is_null_safe(self) -> bool:
        """Whether membership in a list held in JSON is NULL when the list,
        or the JSON value sought, is NULL (MySQL ``JSON_OVERLAPS`` and ``MEMBER
        OF``, Spark ``array_contains``). Where it is not, the converter guards
        membership in a list read from a JSON key away from the top of the
        condition (conformance SPEC.md, "Missing keys and JSON null").
        Default: False."""
        return False

    def json_type_names(self) -> tuple[str, str]:
        """The names ``write_json_type`` gives a JSON array and a JSON object.
        Default: ``('array', 'object')``."""
        return ("array", "object")

    def write_json_type(
        self, w: StringIO, write_base: WriteFunc, keys: list[str], is_jsonb: bool
    ) -> None:
        """The JSON type of the value at ``keys`` (none: ``write_base``
        itself), NULL where it is missing, named as ``json_type_names`` says:
        PostgreSQL ``jsonb_typeof(x->'a')``. Default: raise, where ``in``
        over a ``dyn`` value has no form (OpenSearch)."""
        raise UnsupportedDialectFeatureError(
            "membership in a JSON value is not supported by this dialect",
            f"{type(self).__name__} has no JSON type test",
        )

    def write_json_key_test(
        self, w: StringIO, write_elem: WriteFunc, write_object: WriteFunc
    ) -> None:
        """A condition true where the JSON object ``write_object`` has the key
        ``write_elem`` writes, a key holding JSON null included. The key is a
        value, a literal or a parameter, and never written into a path
        (conformance SPEC.md, "Membership in a ``dyn`` value"). Default:
        raise (OpenSearch)."""
        raise UnsupportedDialectFeatureError(
            "membership in a JSON object is not supported by this dialect",
            f"{type(self).__name__} has no JSON key test",
        )

    def map_key_membership_is_call(self) -> bool:
        """Whether ``write_dyn_json_membership`` of a map writes one function
        call, which needs no parentheses under ``NOT``. Default: False."""
        return False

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
        """``v in x`` for the value ``x`` at ``keys`` (none: ``write_base``
        itself) of CEL type ``dyn``: ``CASE <JSON type of x> WHEN 'array'
        THEN <list form> WHEN 'object' THEN <key test> END``, NULL for any
        other value, as CEL fails there (conformance SPEC.md, "Membership in
        a ``dyn`` value"). ``write_list_form`` writes the membership in a
        JSON list given a writer of the list; with ``coalesce`` it is
        ``COALESCE(<form>, FALSE)``. With ``map_only`` ``x`` is a map held
        in JSON, and only the object branch is written: ``CASE WHEN <x is an
        object> THEN <key test> END``. On a loop element (``write_base``),
        ``element_type`` (``element_type_expr``) takes the place of the JSON
        type of the element itself, and ``element_test``
        (``element_object_test``) guards a read of a path from it."""
        if element_test is not None and keys:
            w.write(f"CASE WHEN {element_test} THEN ")
            self.write_dyn_json_membership(
                w,
                write_elem,
                write_base,
                keys,
                is_jsonb,
                write_list_form,
                coalesce=coalesce,
                map_only=map_only,
            )
            w.write(" END")
            return

        def write_value() -> None:
            if keys:
                self.write_json_value(w, write_base, keys, as_json=True, is_jsonb=is_jsonb)
            else:
                write_base()

        if map_only:
            w.write("CASE WHEN ")
            if element_type is not None and not keys:
                w.write(f"{element_type} = '{self.json_type_names()[1]}'")
            else:
                self.write_json_object_test(w, write_base, keys, is_jsonb)
            w.write(" THEN ")
            self.write_json_key_test(w, write_elem, write_value)
            w.write(" END")
            return
        array_name, object_name = self.json_type_names()
        w.write("CASE ")
        if element_type is not None and not keys:
            w.write(element_type)
        else:
            self.write_json_type(w, write_base, keys, is_jsonb)
        w.write(f" WHEN '{array_name}' THEN ")
        if coalesce:
            w.write("COALESCE(")
        write_list_form(write_value)
        if coalesce:
            w.write(", FALSE)")
        w.write(f" WHEN '{object_name}' THEN ")
        self.write_json_key_test(w, write_elem, write_value)
        w.write(" END")

    @abstractmethod
    def write_json_array_elements(
        self, w: StringIO, is_jsonb: bool, as_text: bool, write_expr: WriteFunc
    ) -> None: ...

    @abstractmethod
    def write_json_array_length(
        self, w: StringIO, write_expr: WriteFunc, *, is_jsonb: bool = True
    ) -> None:
        """The length of the JSON array ``write_expr`` writes, read as JSON;
        NULL for a NULL array. ``is_jsonb`` is False for a PostgreSQL json
        value."""

    @abstractmethod
    def write_json_array_membership(
        self, w: StringIO, json_func: str, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        """Write a JSON array membership test (``elem in arr``) for the IN operator.

        ``write_elem`` emits the candidate element; ``write_array`` emits the
        JSON array expression. The dialect owns the full boolean predicate.
        """
        ...

    @abstractmethod
    def write_nested_json_array_membership(
        self, w: StringIO, write_elem: WriteFunc, write_array: WriteFunc
    ) -> None:
        """Write a nested JSON array membership test for the IN operator."""
        ...

    # --- Timestamps ---

    def compares_timestamps_by_julian_day(self) -> bool:
        """Whether a comparison of two timestamps compares a value of each
        side written by ``write_timestamp_comparison_operand`` rather than
        the timestamps themselves. True for SQLite, which holds a timestamp
        as text (conformance SPEC.md, "Timestamp comparisons on SQLite")."""
        return False

    def write_timestamp_comparison_operand(
        self,
        w: StringIO,
        write_value: WriteFunc,
        shifts: Sequence[tuple[str, WriteFunc]],
        fraction_digits: int | None,
        *,
        unix_seconds: bool = False,
    ) -> None:
        """One side of a comparison of two timestamps where
        ``compares_timestamps_by_julian_day()``: the timestamp ``write_value``
        writes, with each duration of ``shifts`` added (``"+"``) or subtracted
        (``"-"``) in order. ``fraction_digits`` is the number of digits of the
        fraction of a second of a timestamp literal, whose string
        ``write_value`` then writes, and None for any other timestamp.
        ``unix_seconds`` is True when ``write_value`` writes an int, the
        argument of ``timestamp(n)``: seconds after the Unix epoch."""
        raise NotImplementedError(
            f"{type(self).__name__} does not compare timestamps by another value"
        )

    def write_duration(self, w: StringIO, value: int, unit: str) -> None:
        """Default: ``INTERVAL <n> <unit>``. Override where intervals differ (e.g. SQLite)."""
        w.write(f"INTERVAL {value} {unit}")

    def write_interval(
        self, w: StringIO, write_value: WriteFunc, unit: str
    ) -> None:
        """Default: ``INTERVAL <expr> <unit>``. Override where intervals differ (e.g. SQLite)."""
        w.write("INTERVAL ")
        write_value()
        w.write(f" {unit}")

    def write_interval_literal(self, w: StringIO, value: str, unit: str) -> None:
        """An interval whose quantity is a non-negative integer literal, given
        as its digits. Default: as :meth:`write_interval`. Override where a
        literal quantity takes a simpler form (DuckDB)."""

        def write_value() -> None:
            w.write(value)

        self.write_interval(w, write_value, unit)

    @abstractmethod
    def write_extract(
        self,
        w: StringIO,
        part: str,
        write_expr: WriteFunc,
        write_tz: WriteFunc | None,
    ) -> None: ...

    def write_timestamp_arithmetic(
        self,
        w: StringIO,
        op: str,
        write_ts: WriteFunc,
        write_dur: WriteFunc,
    ) -> None:
        """Default: infix ``<ts> <op> <dur>``. Override for function-style (BigQuery)
        or modifier-style (SQLite) arithmetic."""
        write_ts()
        w.write(f" {op} ")
        write_dur()

    def write_timestamp_interval_arithmetic(
        self,
        w: StringIO,
        op: str,
        write_ts: WriteFunc,
        write_interval: WriteFunc,
    ) -> None:
        """A CEL timestamp plus or minus ``interval()`` (the ``sql-datetime``
        environment). Default: ``write_temporal_arithmetic`` of a timestamp.
        BigQuery overrides it with the infix form (conformance SPEC.md,
        "Intervals")."""
        self.write_temporal_arithmetic(w, op, "timestamp", write_ts, write_interval)

    def write_timestamp_difference(
        self, w: StringIO, write_lhs: WriteFunc, write_rhs: WriteFunc
    ) -> None:
        """The difference of two timestamps, a duration. Default: the interval
        ``<lhs> - <rhs>``. Where there is no interval value
        (``supports_duration_values()`` is False) it fails (conformance
        SPEC.md, "Durations outside timestamp arithmetic")."""
        if not self.supports_duration_values():
            raise UnsupportedDialectFeatureError(
                "the difference of two timestamps is not supported",
                f"{type(self).__name__} has no interval value for timestamp - timestamp",
            )
        write_lhs()
        w.write(" - ")
        write_rhs()

    def write_timestamp_conditional_move(
        self, w: StringIO, op: str, write_value: WriteFunc, write_case: WriteFunc
    ) -> None:
        """A timestamp moved by a conditional of durations, ``write_case``
        writing the parenthesized ``CASE`` whose branches are durations
        (conformance SPEC.md, "A timestamp moved by a computed duration").
        Default: as a move by one duration (``write_temporal_arithmetic``).
        BigQuery uses the ``TIMESTAMP + INTERVAL`` operator; MySQL, which has
        no interval value, refuses it."""
        self.write_temporal_arithmetic(w, op, "timestamp", write_value, write_case)

    # Each unit of a duration accessor in seconds, as EXTRACT(EPOCH ...) is.
    _DURATION_SECONDS = {"HOUR": "/ 3600", "MINUTE": "/ 60", "SECOND": "", "MILLISECOND": "* 1000"}
    # Each unit of a duration accessor in microseconds.
    _DURATION_MICROS = {
        "HOUR": 3600000000,
        "MINUTE": 60000000,
        "SECOND": 1000000,
        "MILLISECOND": 1000,
    }

    def write_duration_total(
        self, w: StringIO, unit: str, write_duration: WriteFunc, *, compound: bool
    ) -> None:
        """A duration accessor: the whole number of ``unit`` (``HOUR``,
        ``MINUTE``, ``SECOND``, ``MILLISECOND``) in the duration, truncated
        toward zero (conformance SPEC.md, "Duration accessors"). ``compound``
        says the duration is an operator expression (``updated_at -
        created_at``), to be parenthesized where it is an operand. Default
        (PostgreSQL): ``TRUNC(EXTRACT(EPOCH FROM d) / 60)``. Where
        a duration is no value (``supports_duration_values()`` is False) it
        fails."""
        if not self.supports_duration_values():
            raise UnsupportedDialectFeatureError(
                "a duration accessor is not supported",
                f"{type(self).__name__} has no interval value to read a duration's length from",
            )
        w.write("TRUNC(EXTRACT(EPOCH FROM ")
        write_duration()
        scale = self._DURATION_SECONDS[unit]
        w.write(f") {scale})" if scale else "))")

    def duration_total_is_integer(self) -> bool:
        """True if ``write_duration_total`` has an integer type. False for the
        default ``TRUNC(EXTRACT(EPOCH FROM d))``, a ``numeric`` on
        PostgreSQL: as an operand of integer ``/`` or ``%`` the total is cast
        to the integer type."""
        return False

    def supports_duration_values(self) -> bool:
        """Whether a duration outside timestamp arithmetic (either side of
        ``duration("10s") > duration("9s")``, or ``ts1 - ts2``) is a value
        that compares by length. False for MySQL, SQLite and OpenSearch
        (conformance SPEC.md, "Durations outside timestamp arithmetic").
        Default: True."""
        return True

    def write_date_arithmetic(
        self,
        w: StringIO,
        op: str,
        write_date: WriteFunc,
        write_dur: WriteFunc,
    ) -> None:
        """``<date> <op> <duration or interval>`` where the left operand is a
        DATE or DATETIME, not a TIMESTAMP.

        Default: ``write_timestamp_arithmetic``. Override where the timestamp
        form does not take a date (BigQuery's ``TIMESTAMP_ADD`` takes only a
        TIMESTAMP, and units up to DAY).
        """
        self.write_timestamp_arithmetic(w, op, write_date, write_dur)

    def write_time_constructor(self, w: StringIO, write_value: WriteFunc) -> None:
        """``time(s)`` in the ``sql-datetime`` environment: a SQL TIME.

        Default: ``CAST(s AS TIME)`` (conformance SPEC.md, "Intervals",
        Times). ``TIME('08:30:00')`` does not parse on PostgreSQL or DuckDB,
        and BigQuery's ``TIME()`` takes no string. SQLite, which has no TIME
        type, overrides it with ``TIME(s)``.
        """
        w.write("CAST(")
        write_value()
        w.write(" AS TIME)")

    def write_temporal_arithmetic(
        self,
        w: StringIO,
        op: str,
        kind: str,
        write_value: WriteFunc,
        write_dur: WriteFunc,
    ) -> None:
        """``<value> <op> <duration or interval>``, where ``kind`` is what the
        value is known to be: ``"date"``, ``"datetime"``, ``"time"`` or
        ``"timestamp"`` (anything else).

        Default: ``write_date_arithmetic`` for a date or a datetime and
        ``write_timestamp_arithmetic`` otherwise. Override where each kind
        takes its own form (SQLite's ``date()``, ``datetime()`` and ``time()``).
        """
        if kind in ("date", "datetime"):
            self.write_date_arithmetic(w, op, write_value, write_dur)
        else:
            self.write_timestamp_arithmetic(w, op, write_value, write_dur)

    # --- String Functions ---

    @abstractmethod
    def write_contains(
        self, w: StringIO, write_haystack: WriteFunc, write_needle: WriteFunc
    ) -> None: ...

    def affix_match_uses_like(self) -> bool:
        """Whether ``startsWith``/``endsWith`` are written with ``LIKE``.

        Default: True. Where False (a ``LIKE`` that ignores case, as on
        OpenSearch), the converter calls ``write_starts_with`` and
        ``write_ends_with`` instead.
        """
        return True

    def write_starts_with(
        self, w: StringIO, write_str: WriteFunc, write_prefix: WriteFunc, *, negated: bool
    ) -> None:
        """``str.startsWith(prefix)`` (its negation with ``negated``), where
        ``affix_match_uses_like()`` is False. The prefix is any string
        expression, a literal already escaped as a string literal only."""
        raise UnsupportedDialectFeatureError(
            "startsWith() is not supported by this dialect",
            f"{type(self).__name__} does not implement write_starts_with",
        )

    def write_ends_with(
        self, w: StringIO, write_str: WriteFunc, write_suffix: WriteFunc, *, negated: bool
    ) -> None:
        """``str.endsWith(suffix)``; see ``write_starts_with``."""
        raise UnsupportedDialectFeatureError(
            "endsWith() is not supported by this dialect",
            f"{type(self).__name__} does not implement write_ends_with",
        )

    def write_negated_contains(
        self, w: StringIO, write_haystack: WriteFunc, write_needle: WriteFunc
    ) -> None:
        """The negation of ``write_contains``, used only where
        ``pushes_negation_down()``. Default: ``NOT`` before it."""
        w.write("NOT ")
        self.write_contains(w, write_haystack, write_needle)

    def write_string_position(
        self, w: StringIO, write_needle: WriteFunc, write_haystack: WriteFunc
    ) -> None:
        """The 1-based position of ``needle`` in ``haystack``, 0 if absent.

        Default: ``POSITION(needle IN haystack)``. Override where that syntax
        does not exist (SQLite ``INSTR``, BigQuery ``STRPOS``).
        """
        w.write("POSITION(")
        write_needle()
        w.write(" IN ")
        write_haystack()
        w.write(")")

    def write_substring_int(
        self, w: StringIO, write_expr: WriteFunc, *, grouped: bool
    ) -> None:
        """An int argument of ``SUBSTRING`` that is not an integer literal.

        Used for a non-literal position or length bound of ``substring()``,
        ``charAt()``, ``indexOf()`` and ``lastIndexOf()``. ``grouped`` is true
        where the value is subtracted, so an expression of more than one term
        must be kept in one piece: ``LENGTH(name) - (LENGTH(name) - 2)``.

        Default: the expression, in parentheses when ``grouped``. Override
        where ``SUBSTRING`` does not take the SQL type of a CEL int
        (PostgreSQL, whose ``SUBSTRING`` takes only ``integer``).
        """
        if grouped:
            w.write("(")
        write_expr()
        if grouped:
            w.write(")")

    def casts_index_of_offset_sum(self) -> bool:
        """Whether a non-literal offset of ``indexOf(sub, offset)`` is also
        written with ``write_substring_int`` where it is added back to the
        position, not only as the ``SUBSTRING`` position. Default: False.
        True where the branches of the ``CASE`` must have one type and the
        position is a narrower integer than a CEL int (OpenSearch: ``INTEGER``
        against ``LONG``)."""
        return False

    def write_unary_minus(self, w: StringIO, write_operand: WriteFunc) -> None:
        """``-x`` for an operand that is not a number literal (a negative
        number literal is always written as it is). Default: ``-x``. The
        converter parenthesizes the result as an operand of arithmetic when it
        is more than one term (OpenSearch: ``0 - x``)."""
        w.write("-")
        write_operand()

    def write_reverse(self, w: StringIO, write_expr: WriteFunc) -> None:
        """A string reversed. Default: ``REVERSE(expr)``. Override to raise
        ``UnsupportedDialectFeatureError`` where there is no such function
        (SQLite)."""
        w.write("REVERSE(")
        write_expr()
        w.write(")")

    @abstractmethod
    def write_split(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc
    ) -> None: ...

    @abstractmethod
    def write_split_with_limit(
        self, w: StringIO, write_str: WriteFunc, write_delim: WriteFunc, limit: int
    ) -> None:
        """``s.split(d, n)`` for a literal ``n`` of 2 or more: at most ``n``
        pieces, the last holding the rest of the string (the conformance
        suite's SPEC.md, "Splitting a string"). ``write_str`` and
        ``write_delim`` may be called more than once; each call binds its
        parameters again."""
        ...

    def split_delimiter_is_regex(self) -> bool:
        """Whether the dialect's split takes its delimiter as a regular
        expression (Spark's ``split``). The converter then escapes a literal
        delimiter and refuses one that is not a literal."""
        return False

    def write_split_short(self, w: StringIO, write_str: WriteFunc, limit: int) -> None:
        """``s.split(d, 0)`` (the empty list) or ``s.split(d, 1)`` (the list of
        ``s``), NULL where ``s`` is NULL, as CEL fails on ``null.split()``:
        ``CASE WHEN s IS NOT NULL THEN <list> END``. The delimiter is not
        written. Override to raise where the dialect has no split."""
        w.write("CASE WHEN ")
        write_str()
        w.write(" IS NOT NULL THEN ")
        if limit == 0:
            self.write_empty_typed_array(w, "text")
        else:
            self.write_array_literal_open(w)
            write_str()
            self.write_array_literal_close(w)
        w.write(" END")

    def split_with_limit_is_case(self, limit: int) -> bool:
        """Whether ``s.split(d, limit)`` is written as ``CASE ... END`` here,
        which is parenthesized as the operand of a subscript. Default: for
        every limit of 0 or more."""
        return limit >= 0

    @abstractmethod
    def write_join(
        self, w: StringIO, write_array: WriteFunc, write_delim: WriteFunc
    ) -> None: ...

    @abstractmethod
    def write_format(
        self, w: StringIO, fmt_string: str, write_args: list[WriteFunc]
    ) -> None: ...

    # --- Comprehensions ---

    @abstractmethod
    def write_unnest(self, w: StringIO, write_source: WriteFunc) -> None: ...

    def write_comprehension_source(
        self, w: StringIO, write_source: WriteFunc, iter_var: str
    ) -> None:
        """Write the FROM source of a comprehension subquery, binding iter_var.

        The default binds the unnest alias directly: ``UNNEST(src) AS x``.
        Where the source is table-valued (SQLite json_each, MySQL JSON_TABLE)
        the alias names the row, and ``write_comprehension_element`` refers to
        its value column. DuckDB's UNNEST gives a struct row, so it binds the
        value with a column alias instead.
        """
        self.write_unnest(w, write_source)
        w.write(f" AS {iter_var}")

    def json_comprehension_alias(self, iter_var: str, *, shadows_variable: bool) -> str:
        """The alias of the elements of a JSON array a comprehension ranges
        over, given to ``write_json_array_comprehension_source``. Default:
        the iteration variable. PostgreSQL names the column too where the
        variable hides a variable of the environment (``AS page(page)``):
        its ``jsonb_array_elements_text`` names its column ``value``, and
        ``page`` found the outer row's column."""
        return iter_var

    def write_json_array_comprehension_source(
        self,
        w: StringIO,
        write_array: Callable[[bool], None],
        iter_var: str,
        is_jsonb: bool,
        elements_as_json: bool = False,
    ) -> None:
        """The FROM source of a comprehension over a JSON array, binding iter_var
        to each element: as text, or as a JSON value when ``elements_as_json``
        (an array of objects, whose fields the body reads as from a JSON
        column).

        ``write_array(as_json)`` writes the array: as JSON when ``as_json``,
        otherwise as text. ``is_jsonb`` says whether a PostgreSQL column is
        jsonb rather than json. Default: ``write_comprehension_source`` over the
        array as JSON.
        """
        self.write_comprehension_source(w, lambda: write_array(True), iter_var)

    def write_comprehension_element(self, w: StringIO, iter_var: str) -> None:
        """A reference to the current element of a comprehension.

        Default: the name bound by ``write_comprehension_source``. Override
        where that name is a row (MySQL ``x.value``, SQLite ``x.value``).
        """
        w.write(iter_var)

    def write_json_element_text(self, w: StringIO, iter_var: str, is_jsonb: bool) -> None:
        """The current element of a comprehension over a JSON list, held as
        JSON, read as a scalar: its text, as a key's value read with
        ``write_json_path`` is. Used where the element stands bare as a
        value (a comparison operand, a string function's receiver), not
        where it is read as JSON (a key read from it, membership in it, its
        size). Default: ``write_comprehension_element``, for a dialect whose
        element is already an SQL scalar where it is one (SQLite's
        ``json_each.value``, Spark's string)."""
        self.write_comprehension_element(w, iter_var)

    def comprehension_result_as_derived_table(self) -> bool:
        """Whether a comprehension over the result of ``map()`` or ``filter()``
        reads that result as a derived table rather than as the list it builds.

        MySQL cannot read the list: in ``JSON_TABLE((SELECT JSON_ARRAYAGG(...)
        FROM JSON_TABLE(col, ...)), ...)`` the subquery does not see the row's
        columns ("Unknown column 'col' in 'a table function argument'"). When
        this is True the converter writes ``(SELECT <element> AS value FROM
        <source> AS x [WHERE <filter>]) AS y`` as the source, and refers to
        its elements with ``write_comprehension_element``. Default: False.
        """
        return False

    def write_comprehension_exists(self, w: StringIO, write_body: WriteFunc) -> None:
        """Wrap a comprehension's existential subquery: EXISTS (SELECT 1 FROM <body>)."""
        w.write("EXISTS (SELECT 1 FROM ")
        write_body()
        w.write(")")

    def write_comprehension_not_exists(self, w: StringIO, write_body: WriteFunc) -> None:
        """Negation of write_comprehension_exists: NOT EXISTS (SELECT 1 FROM <body>)."""
        w.write("NOT EXISTS (SELECT 1 FROM ")
        write_body()
        w.write(")")

    def exists_as_field_predicate(self) -> bool:
        """Whether ``exists()`` is written without a subquery, as a predicate
        on the list itself, where the engine has no subquery over a list.

        Where True, ``exists()`` is translated in three shapes only, and
        ``all()`` and any other ``exists()`` raise
        ``UnsupportedDialectFeatureError`` (conformance SPEC.md, "OpenSearch",
        "Comprehensions"):

        - over a list of scalars, a single comparison (``== < <= > >=``) of the
          element with a constant is that comparison on the list, the list
          on the left: ``string_list = 'good'`` (a multi-valued field matches
          when any value does);
        - over a list literal, the ``OR`` of the predicate with each element in
          place of the variable, in parentheses;
        - over a list of objects, a single comparison of a field of the element
          with a constant is that comparison on ``write_nested_field``.

        Default: False.
        """
        return False

    def write_nested_field(
        self, w: StringIO, write_field: WriteFunc, write_list: WriteFunc
    ) -> None:
        """A field of the elements of a list of objects, compared as a whole
        (see ``exists_as_field_predicate``): OpenSearch
        ``nested(list.field, list)``. Default: raise."""
        raise UnsupportedDialectFeatureError(
            "a field of a list of objects is not supported by this dialect",
            f"{type(self).__name__} does not implement write_nested_field",
        )

    def duration_resolution_ns(self) -> int:
        """The finest duration this dialect keeps, in nanoseconds: a duration
        that is not a whole number of it is refused with
        ``UnsupportedDialectFeatureError`` (conformance SPEC.md, "Durations
        finer than a dialect keeps"). Default: a microsecond."""
        return 1_000

    def list_concat_needs_null_guard(self) -> bool:
        """Whether a list concatenation takes a NULL list as an empty one
        (PostgreSQL's ``||``), and so is ``CASE WHEN T(a) AND T(b) THEN a ||
        b END`` (conformance SPEC.md, "NULL lists in a concatenation").
        Default: False; the other dialects' concatenations are NULL for a
        NULL operand."""
        return False

    def guards_list_concat_operands_in_place(self) -> bool:
        """Whether a ``map()`` or ``filter()`` operand of a list
        concatenation (or such a branch of a conditional operand) is guarded
        in place, ``CASE WHEN T(r) THEN <result> END``: its subquery over a
        NULL list is an empty list, which the concatenation does not make
        NULL (MySQL, DuckDB). Default: False."""
        return False

    def list_concat_is_call(self) -> bool:
        """Whether ``write_list_concat`` is a function call, whose operands
        are arguments and take no parentheses of their own (MySQL's
        ``JSON_MERGE_PRESERVE``). Default: False (an infix ``||``)."""
        return False

    def write_empty_list_result(
        self, w: StringIO, write_result: WriteFunc
    ) -> None:
        """The result of ``map()`` or ``filter()`` as an operand of list
        concatenation, where an empty result must be the empty list. Default:
        the result itself, which is the empty list already. MySQL overrides
        it: an empty ``JSON_ARRAYAGG`` is NULL."""
        write_result()

    def comprehensions_as_lambdas(self) -> bool:
        """Whether a comprehension is a higher-order function whose lambda
        takes the iteration variable, rather than a subquery over the
        unnested list (conformance SPEC.md, "Comprehensions on Spark"):
        ``exists(L, x -> p)``, ``forall(L, x -> p)``, ``size(filter(L, x ->
        p)) = 1``, ``transform(L, x -> e)`` and ``filter(L, x -> p)``. A list
        held in JSON is written with ``write_json_array_as_list``. Default:
        False."""
        return False

    def json_list_concat_makes_text_elements(self) -> bool:
        """Whether ``write_json_list_concat_operand`` gives a native list of
        text: then a JSON list whose elements are not strings (or ``dyn``)
        cannot be concatenated and fails with
        ``unsupported-dialect-feature``. False for MySQL, whose lists stay
        JSON arrays; True for PostgreSQL, DuckDB, BigQuery and Spark."""
        return False

    def json_key_list_concat_operand_needs_parentheses(self) -> bool:
        """Whether a list read from a JSON key, as an operand of list
        concatenation, is parenthesized around
        ``write_json_list_concat_operand``. True for DuckDB
        (``(CAST(doc->'labels' AS VARCHAR[])) || ['z']``, conformance
        ``json/json_list_concatenation_membership``)."""
        return False

    def json_list_native_element_types(self) -> frozenset[str]:
        """The CEL element types, besides ``string``, of a JSON list that
        ``write_json_list_concat_operand`` reads as a native array of that
        type, for membership and for a concatenation (conformance SPEC.md,
        "JSON lists", JSON lists of numbers). Default: none, the lists stay
        JSON (MySQL) or the dialect has no native array."""
        return frozenset()

    def write_json_list_concat_operand(
        self,
        w: StringIO,
        write_array: WriteFunc,
        *,
        is_jsonb: bool,
        element_type: str = "string",
    ) -> None:
        """A list held in JSON (``write_array`` writes it as JSON) as an
        operand of list concatenation, converted to the dialect's native list
        so that it joins a native one: of text, or of ``element_type`` where
        it is one of ``json_list_native_element_types``. NULL for a NULL
        array. Default (MySQL, whose lists are JSON arrays): the JSON array
        itself."""
        write_array()

    def write_json_array_as_list(self, w: StringIO, write_array: WriteFunc) -> None:
        """A JSON array as a native list, the argument of a higher-order
        function (see ``comprehensions_as_lambdas``)."""
        raise NotImplementedError

    def supports_subquery_expressions(self) -> bool:
        """Whether a subquery can be used as a value, as ``exists_one()``,
        ``map()`` and ``filter()`` need. When False the converter raises
        ``UnsupportedDialectFeatureError`` for them. Default: True. OpenSearch
        allows a subquery only inside ``EXISTS``.
        """
        return True

    @abstractmethod
    def write_array_subquery_open(self, w: StringIO) -> None: ...

    @abstractmethod
    def write_array_subquery_expr_close(self, w: StringIO) -> None: ...

    # --- Regex ---

    @abstractmethod
    def convert_regex(self, re2_pattern: str) -> tuple[str, bool]: ...

    # --- Struct ---

    @abstractmethod
    def write_struct_open(self, w: StringIO) -> None: ...

    def write_struct_close(self, w: StringIO) -> None:
        """Default: ``)``. Pairs with the dialect-specific ``write_struct_open``."""
        w.write(")")

    # --- Validation ---

    @abstractmethod
    def max_identifier_length(self) -> int:
        """The longest column name the dialect takes, in characters (a plain
        name is ASCII, so bytes too); 0 for none. A field name past it fails
        with invalid-field-name (conformance SPEC.md, "Limits", "Column
        names"). It is not the limit for an alias, which an iteration variable
        meets (``generated_name_max_length``)."""
        ...

    @abstractmethod
    def validate_field_name(self, name: str) -> None: ...

    def reserved_words(self) -> frozenset[str]:
        """The dialect's reserved words, lowercase: a field name or an
        iteration variable on the list fails with invalid-field-name
        (conformance SPEC.md, appendix "Reserved words"). Default:
        PostgreSQL's list."""
        return _reserved_words.POSTGRESQL

    def reserved_words_label(self) -> str:
        """The dialect's name in the (internal) detail of a reserved-word
        error."""
        return "PostgreSQL"

    def validate_column_name(self, name: str) -> None:
        """Validate an identifier or ``table.field`` name written as a column:
        not empty, a plain name, not one of the dialect's reserved words, and
        no longer than its limit for a column name, ``max_identifier_length``
        (conformance SPEC.md, "Limits", "Column names")."""
        validate_sql_field_name(
            name,
            reserved=self.reserved_words(),
            keyword_label=self.reserved_words_label(),
            max_length=self.max_identifier_length(),
        )

    def validate_json_key(self, name: str) -> None:
        """Validate a key of a JSON value or of a map, read as a field, by
        index or under ``has()``. Default: not empty and a plain name, with no
        reserved word and no length limit, since the key is written as data
        inside a quoted string or path (conformance SPEC.md, "Reserved words",
        "JSON keys"). Override where the dialect writes keys bare
        (OpenSearch)."""
        validate_json_key_format(name)

    def validate_iteration_variable_name(self, name: str) -> None:
        """Validate a comprehension's iteration variable by the field-name
        rules (characters and reserved words), where the comprehension binds
        it, whether or not its body reads it and whether or not the SQL
        writes it (conformance SPEC.md, "Limits", "Identifier length"). Its
        length is checked separately, against ``generated_name_max_length``,
        the limit for an alias. Default: ``validate_field_name``; override
        where that also applies a column-name length shorter than the alias
        limit (MySQL, Spark)."""
        self.validate_field_name(name)

    # --- Capabilities ---

    @abstractmethod
    def supports_native_arrays(self) -> bool: ...

    @abstractmethod
    def supports_jsonb(self) -> bool: ...


@runtime_checkable
class IndexAdvisor(Protocol):
    """Protocol for dialects that can recommend indexes."""

    def recommend_index(self, pattern: IndexPattern) -> IndexRecommendation | None: ...

    def supported_patterns(self) -> list[PatternType]: ...


def get_index_advisor(dialect: Dialect) -> IndexAdvisor | None:
    """Get the IndexAdvisor if the dialect supports index analysis."""
    if isinstance(dialect, IndexAdvisor):
        return dialect
    return None
