"""pycel2sql - Convert CEL expressions to SQL WHERE clauses."""

from __future__ import annotations

try:
    from pycel2sql._version import __version__
except ModuleNotFoundError:  # editable install without VCS metadata
    __version__ = "0.0.0.dev0"

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from celpy.celparser import CELParser

from pycel2sql._converter import (
    Converter,
    bracket_depth,
    dismantle,
    expression_depths,
    recursion_room,
)
from pycel2sql._constants import DEFAULT_MAX_RECURSION_DEPTH
from pycel2sql._errors import (
    ConversionError,
    IntrospectionError,
    InvalidSchemaError,
    MaxDepthExceededError,
)
from pycel2sql.dialect._base import Dialect
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.introspect import introspect
from pycel2sql.schema import Schema

__all__ = [
    "analyze",
    "convert",
    "convert_parameterized",
    "introspect",
    "AnalysisResult",
    "Result",
    "ConversionError",
    "IntrospectionError",
    "InvalidSchemaError",
    "Dialect",
    "BigQueryDialect",
    "DuckDBDialect",
    "MySQLDialect",
    "OpenSearchDialect",
    "PostgresDialect",
    "SparkDialect",
    "SQLiteDialect",
]

_parser = CELParser()


# Brackets a source may nest before it is parsed, whatever max_depth is
# below it: parentheses are no node of CEL's syntax tree and do not count
# toward max_depth, but the parser recurses on them, so a source nested
# deeper than this, or than max_depth if that is higher, is refused before it
# is parsed (conformance SPEC.md, "Limits": only beyond 150 pairs).
_BRACKET_CAP = 150


def _parse(cel_expr: str, max_depth: int | None) -> Any:
    """Parse ``cel_expr``, first refusing a source whose brackets nest deeper
    than 150 or ``max_depth``, whichever is higher (conformance SPEC.md,
    "Limits"). The expression's own depth is checked after parsing."""
    limit = max(DEFAULT_MAX_RECURSION_DEPTH if max_depth is None else max_depth, _BRACKET_CAP)
    depth = bracket_depth(cel_expr)
    if depth > limit:
        raise MaxDepthExceededError(
            "maximum recursion depth exceeded",
            f"bracket nesting {depth} exceeds limit {limit}",
        )
    return _parser.parse(cel_expr)

JsonVariables = set[str] | frozenset[str] | list[str] | Mapping[str, str]
"""The ``json_variables`` option: the names of CEL variables held in JSON
columns, or a mapping from each name to the CEL type of its values, such as
``"int"``, ``"string"`` or ``"list<string>"``."""


@dataclass(frozen=True)
class Result:
    """Result of a parameterized conversion."""

    sql: str
    parameters: list[Any] = field(default_factory=list)


def convert(
    cel_expr: str,
    *,
    dialect: Dialect | None = None,
    schemas: dict[str, Schema] | None = None,
    max_depth: int | None = None,
    max_output_length: int | None = None,
    validate_schema: bool = False,
    json_variables: JsonVariables | None = None,
    column_aliases: dict[str, str] | None = None,
    variables: Iterable[str] | None = None,
) -> str:
    """Convert a CEL expression to an inline SQL WHERE clause string.

    Args:
        cel_expr: The CEL expression to convert.
        dialect: SQL dialect to use. Defaults to PostgreSQL.
        schemas: Optional table schemas for JSON/array field detection.
        max_depth: Maximum recursion depth. Defaults to 100.
        max_output_length: Maximum SQL output length. Defaults to 50000.
        validate_schema: If True, raise InvalidSchemaError for unrecognized
            table or field references. Requires schemas to be provided.
        json_variables: CEL variable names that correspond to flat JSONB
            columns. Field access (dot or bracket notation) against these
            variables emits dialect-specific JSON extraction instead of
            plain dot notation. Given as a mapping from name to the CEL type
            of the variable's values (``map<string, V>`` gives ``V``), a
            number type (``"int"``, ``"uint"``, ``"double"``) makes a value
            a number in SQL, and a list type (``"list<string>"``) makes
            ``size()`` count its elements.
        column_aliases: Map CEL identifier names to SQL column names. When a
            CEL identifier matches a key, the alias is emitted (and validated
            against the dialect's identifier rules).
        variables: The names of the variables the CEL environment declares,
            used or not. On PostgreSQL an iteration variable over a JSON list
            that has the name of one names its column too (``AS x(x)``).
            Without it, the names the expression uses freely count, with the
            JSON variables, the tables and columns of ``schemas`` and the
            enclosing iteration variables.

    Returns:
        The SQL WHERE clause string.

    Raises:
        ConversionError: If conversion fails.
        InvalidSchemaError: If validate_schema is True and a field is not in the schema.
    """
    if dialect is None:
        dialect = PostgresDialect()

    tree = _parse(cel_expr, max_depth)

    kwargs: dict[str, Any] = _build_kwargs(
        schemas=schemas,
        max_depth=max_depth,
        max_output_length=max_output_length,
        validate_schema=validate_schema,
        json_variables=json_variables,
        column_aliases=column_aliases,
        variables=variables,
    )

    converter = Converter(dialect, **kwargs)
    try:
        return converter.convert(tree)
    finally:
        dismantle(tree)


def _build_kwargs(
    *,
    schemas: dict[str, Schema] | None = None,
    max_depth: int | None = None,
    max_output_length: int | None = None,
    validate_schema: bool = False,
    json_variables: JsonVariables | None = None,
    column_aliases: dict[str, str] | None = None,
    variables: Iterable[str] | None = None,
    param_start_index: int | None = None,
) -> dict[str, Any]:
    kwargs: dict[str, Any] = {}
    if schemas is not None:
        kwargs["schemas"] = schemas
    if max_depth is not None:
        kwargs["max_depth"] = max_depth
    if max_output_length is not None:
        kwargs["max_output_length"] = max_output_length
    if validate_schema:
        kwargs["validate_schema"] = validate_schema
    if json_variables is not None:
        kwargs["json_variables"] = (
            dict(json_variables)
            if isinstance(json_variables, Mapping)
            else frozenset(json_variables)
        )
    if column_aliases is not None:
        kwargs["column_aliases"] = dict(column_aliases)
    if variables is not None:
        kwargs["variables"] = frozenset(variables)
    if param_start_index is not None:
        kwargs["param_start_index"] = max(1, param_start_index)
    return kwargs


def convert_parameterized(
    cel_expr: str,
    *,
    dialect: Dialect | None = None,
    schemas: dict[str, Schema] | None = None,
    max_depth: int | None = None,
    max_output_length: int | None = None,
    validate_schema: bool = False,
    json_variables: JsonVariables | None = None,
    column_aliases: dict[str, str] | None = None,
    variables: Iterable[str] | None = None,
    param_start_index: int | None = None,
) -> Result:
    """Convert a CEL expression to a parameterized SQL WHERE clause.

    String, number and bytes literals are bound as parameters. Arguments that
    must be literals in the SQL text are still inlined: the pattern of
    ``matches()``, the prefix or suffix of ``startsWith()`` / ``endsWith()``,
    the format string of ``format()``, ``duration()`` values, and
    ``true`` / ``false`` / ``null``. Inlined strings are escaped by the
    dialect's ``write_string_literal``.

    Args:
        cel_expr: The CEL expression to convert.
        dialect: SQL dialect to use. Defaults to PostgreSQL.
        schemas: Optional table schemas for JSON/array field detection.
        max_depth: Maximum recursion depth. Defaults to 100.
        max_output_length: Maximum SQL output length. Defaults to 50000.
        validate_schema: If True, raise InvalidSchemaError for unrecognized
            table or field references. Requires schemas to be provided.
        json_variables: CEL variable names that correspond to flat JSONB columns,
            or a mapping from name to the CEL type of the values (see ``convert``).
        column_aliases: Map CEL identifier names to SQL column names.
        variables: The names of the variables the CEL environment declares,
            used or not. On PostgreSQL an iteration variable over a JSON list
            that has the name of one names its column too (``AS x(x)``).
            Without it, the names the expression uses freely count, with the
            JSON variables, the tables and columns of ``schemas`` and the
            enclosing iteration variables.
        param_start_index: First placeholder index. Defaults to 1. Useful when
            embedding the generated fragment in a larger parameterized query.
            Values less than 1 are clamped to 1.

    Returns:
        Result with SQL containing $1, $2, ... placeholders and parameter list.

    Raises:
        ConversionError: If conversion fails.
        InvalidSchemaError: If validate_schema is True and a field is not in the schema.
    """
    if dialect is None:
        dialect = PostgresDialect()

    tree = _parse(cel_expr, max_depth)

    kwargs: dict[str, Any] = _build_kwargs(
        schemas=schemas,
        max_depth=max_depth,
        max_output_length=max_output_length,
        validate_schema=validate_schema,
        json_variables=json_variables,
        column_aliases=column_aliases,
        variables=variables,
        param_start_index=param_start_index,
    )
    kwargs["parameterize"] = True

    converter = Converter(dialect, **kwargs)
    try:
        sql = converter.convert(tree)
    finally:
        dismantle(tree)
    return Result(sql=sql, parameters=converter.parameters)


@dataclass(frozen=True)
class AnalysisResult:
    """Result of CEL expression analysis."""

    sql: str
    recommendations: list[Any] = field(default_factory=list)


def analyze(
    cel_expr: str,
    *,
    dialect: Dialect | None = None,
    schemas: dict[str, Schema] | None = None,
    max_depth: int | None = None,
    max_output_length: int | None = None,
    validate_schema: bool = False,
    json_variables: JsonVariables | None = None,
    column_aliases: dict[str, str] | None = None,
    variables: Iterable[str] | None = None,
) -> AnalysisResult:
    """Analyze a CEL expression for SQL conversion and index recommendations.

    Args:
        cel_expr: The CEL expression to analyze.
        dialect: SQL dialect to use. Defaults to PostgreSQL.
        schemas: Optional table schemas for JSON/array field detection.
        max_depth: Maximum recursion depth.
        max_output_length: Maximum SQL output length.
        validate_schema: If True, raise InvalidSchemaError for unrecognized
            table or field references. Requires schemas to be provided.
        json_variables: CEL variable names that correspond to flat JSONB columns,
            or a mapping from name to the CEL type of the values (see ``convert``).
        column_aliases: Map CEL identifier names to SQL column names.
        variables: The names of the variables the CEL environment declares,
            used or not. On PostgreSQL an iteration variable over a JSON list
            that has the name of one names its column too (``AS x(x)``).
            Without it, the names the expression uses freely count, with the
            JSON variables, the tables and columns of ``schemas`` and the
            enclosing iteration variables.

    Returns:
        AnalysisResult with SQL and index recommendations.

    Raises:
        InvalidSchemaError: If validate_schema is True and a field is not in the schema.
    """
    from pycel2sql._analysis import analyze_patterns
    from pycel2sql.dialect._base import get_index_advisor

    if dialect is None:
        dialect = PostgresDialect()

    tree = _parse(cel_expr, max_depth)

    # Pass 1: Generate SQL
    kwargs: dict[str, Any] = _build_kwargs(
        schemas=schemas,
        max_depth=max_depth,
        max_output_length=max_output_length,
        validate_schema=validate_schema,
        json_variables=json_variables,
        column_aliases=column_aliases,
        variables=variables,
    )

    converter = Converter(dialect, **kwargs)
    try:
        sql = converter.convert(tree)
    finally:
        dismantle(tree)

    # Pass 2: Analyze for index recommendations
    advisor = get_index_advisor(dialect)
    recommendations = []
    if advisor is not None:
        tree2 = _parser.parse(cel_expr)
        # The tree passed the depth check of the conversion above.
        try:
            with recursion_room(expression_depths(tree2)[1]):
                recommendations = analyze_patterns(tree2, advisor, schemas)
        finally:
            dismantle(tree2)

    return AnalysisResult(sql=sql, recommendations=recommendations)
