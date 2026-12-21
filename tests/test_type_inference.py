"""Casts and lengths that depend on the operand's type.

pycel2sql has no type checker. It knows an operand is boolean (or bytes) only
from the expression's shape, or from a schema field whose ``type`` says so.
"""

from __future__ import annotations

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

SCHEMAS = {
    "t": Schema(
        [
            FieldSchema("adult", type="bool"),
            FieldSchema("active", type="BOOLEAN"),
            FieldSchema("name", type="text"),
            FieldSchema("data", type="bytea"),
            FieldSchema("flags", type="boolean", repeated=True),
        ]
    )
}

# Expressions whose shape alone says "boolean".
BOOL_SHAPES = [
    ("true", "TRUE"),
    ("false", "FALSE"),
    ("age > 18", "age > 18"),
    # Not a column: a column compared below the top is null-safe
    # (conformance SPEC.md, "NULL columns").
    ("age + 1 == 2", "age + 1 = 2"),
    ("a && b", "a AND b"),
    ("a || b", "a OR b"),
    ("!a", "NOT a"),
    ("(age > 18)", "(age > 18)"),
    ("x + 1 in [1, 2]", "x + 1 = ANY(ARRAY[1, 2])"),
    ('name.startsWith("a")', "name LIKE 'a%' ESCAPE E'\\\\'"),
    ("bool(x)", "CAST(x AS BOOLEAN)"),
    ("x ? true : false", "CASE x WHEN TRUE THEN TRUE WHEN FALSE THEN FALSE END"),
]


class TestBoolToInt:
    """PostgreSQL casts boolean to integer but not to bigint."""

    @pytest.mark.parametrize(("cel", "sql"), BOOL_SHAPES)
    def test_postgres_boolean_shapes(self, cel: str, sql: str) -> None:
        assert convert(f"int({cel})") == f"CAST({sql} AS INTEGER)"

    def test_postgres_uint(self) -> None:
        assert convert("uint(true)") == "CAST(TRUE AS INTEGER)"

    def test_postgres_schema_typed_field(self) -> None:
        assert convert("int(adult)", schemas=SCHEMAS) == "CAST(adult AS INTEGER)"
        assert convert("int(t.active)", schemas=SCHEMAS) == "CAST(t.active AS INTEGER)"

    @pytest.mark.parametrize(
        ("cel", "sql"),
        [
            ('int("42")', "CAST('42' AS BIGINT)"),
            ("int(3.7)", "CAST(3.7 AS BIGINT)"),
            ("int(age)", "CAST(age AS BIGINT)"),
            ("int(a + b)", "CAST(a + b AS BIGINT)"),
            ("int(x ? 1 : 2)", "CAST(CASE x WHEN TRUE THEN 1 WHEN FALSE THEN 2 END AS BIGINT)"),
        ],
    )
    def test_postgres_other_operands_keep_bigint(self, cel: str, sql: str) -> None:
        assert convert(cel) == sql

    def test_postgres_non_boolean_schema_field_keeps_bigint(self) -> None:
        assert convert("int(name)", schemas=SCHEMAS) == "CAST(name AS BIGINT)"
        # A repeated field is a list, whatever its element type.
        assert convert("int(t.flags)", schemas=SCHEMAS) == "CAST(t.flags AS BIGINT)"

    def test_undeclared_identifier_is_not_detected(self) -> None:
        """The limit of a library with no type checker: nothing says `adult` is boolean."""
        assert convert("int(adult)") == "CAST(adult AS BIGINT)"

    @pytest.mark.parametrize(
        ("dialect", "sql"),
        [
            (MySQLDialect(), "CAST(TRUE AS SIGNED)"),
            (SQLiteDialect(), "CAST(TRUE AS INTEGER)"),
            (DuckDBDialect(), "CAST(TRUE AS BIGINT)"),
            (BigQueryDialect(), "CAST(TRUE AS INT64)"),
            (SparkDialect(), "CAST(TRUE AS BIGINT)"),
        ],
    )
    def test_other_dialects_unchanged(self, dialect, sql: str) -> None:
        assert convert("int(true)", dialect=dialect) == sql


class TestBoolToString:
    """MySQL and SQLite have no boolean type: a cast gives '1', CEL gives "true"."""

    @pytest.mark.parametrize("dialect", [MySQLDialect(), SQLiteDialect()])
    @pytest.mark.parametrize(("cel", "sql"), BOOL_SHAPES[:7])
    def test_case_form(self, dialect, cel: str, sql: str) -> None:
        """A literal cannot be NULL and keeps ELSE; anything else must give NULL
        for NULL, so it gets a branch for false and no ELSE."""
        if cel in ("true", "false"):
            want = f"CASE WHEN {sql} THEN 'true' ELSE 'false' END"
        else:
            want = f"CASE WHEN {sql} THEN 'true' WHEN NOT ({sql}) THEN 'false' END"
        assert convert(f"string({cel})", dialect=dialect) == want

    @pytest.mark.parametrize("dialect", [MySQLDialect(), SQLiteDialect()])
    def test_schema_typed_field(self, dialect) -> None:
        """A plain reference is negated without parentheses."""
        assert convert("string(adult)", dialect=dialect, schemas=SCHEMAS) == (
            "CASE WHEN adult THEN 'true' WHEN NOT adult THEN 'false' END"
        )
        assert convert("string(t.active)", dialect=dialect, schemas=SCHEMAS) == (
            "CASE WHEN t.active THEN 'true' WHEN NOT t.active THEN 'false' END"
        )

    def test_parenthesised_operand_is_not_parenthesised_again(self) -> None:
        assert convert("string((a || b))", dialect=MySQLDialect()) == (
            "CASE WHEN (a OR b) THEN 'true' WHEN NOT (a OR b) THEN 'false' END"
        )

    def test_parameterized_operand_binds_its_values_twice(self) -> None:
        result = convert_parameterized('string(age > 18) == "true"', dialect=MySQLDialect())
        assert result.sql == "CASE WHEN age > ? THEN 'true' WHEN NOT (age > ?) THEN 'false' END = ?"
        assert result.parameters == [18, 18, "true"]

    def test_parameterized(self) -> None:
        result = convert_parameterized('string(true) == "true"', dialect=MySQLDialect())
        assert result.sql == "CASE WHEN TRUE THEN 'true' ELSE 'false' END = ?"
        assert result.parameters == ["true"]

    def test_non_boolean_operands_keep_the_cast(self) -> None:
        assert convert("string(age)", dialect=MySQLDialect()) == "CAST(age AS CHAR)"
        assert convert("string(42)", dialect=SQLiteDialect()) == "CAST(42 AS TEXT)"
        assert convert("string(name)", dialect=MySQLDialect(), schemas=SCHEMAS) == (
            "CAST(name AS CHAR)"
        )

    def test_undeclared_identifier_is_not_detected(self) -> None:
        assert convert("string(adult)", dialect=MySQLDialect()) == "CAST(adult AS CHAR)"

    @pytest.mark.parametrize(
        ("dialect", "sql"),
        [
            (PostgresDialect(), "CAST(TRUE AS TEXT)"),
            (DuckDBDialect(), "CAST(TRUE AS VARCHAR)"),
            (BigQueryDialect(), "CAST(TRUE AS STRING)"),
            (SparkDialect(), "CAST(TRUE AS STRING)"),
        ],
    )
    def test_dialects_with_a_boolean_type_unchanged(self, dialect, sql: str) -> None:
        """These give 'true' from the plain cast."""
        assert convert("string(true)", dialect=dialect) == sql


class TestStringLength:
    """size() counts characters. On MySQL LENGTH counts bytes."""

    @pytest.mark.parametrize(
        ("cel", "sql"),
        [
            ("size(name)", "CHAR_LENGTH(name)"),
            ("name.size() == 3", "CHAR_LENGTH(name) = 3"),
            ("size(name.trim()) > 0", "CHAR_LENGTH(TRIM(name)) > 0"),
        ],
    )
    def test_mysql_uses_char_length(self, cel: str, sql: str) -> None:
        assert convert(cel, dialect=MySQLDialect()) == sql

    def test_mysql_last_index_of(self) -> None:
        got = convert('name.lastIndexOf("a")', dialect=MySQLDialect())
        assert "CHAR_LENGTH(name)" in got and "CHAR_LENGTH('a')" in got
        assert " LENGTH(" not in got

    @pytest.mark.parametrize(
        ("cel", "sql"),
        [
            ('size(b"ab")', "LENGTH(X'6162')"),
            ('size(bytes("test"))', "LENGTH(CAST('test' AS BINARY))"),
            ("size(data)", "LENGTH(data)"),
            ("t.data.size()", "LENGTH(t.data)"),
        ],
    )
    def test_mysql_bytes_keep_byte_length(self, cel: str, sql: str) -> None:
        assert convert(cel, dialect=MySQLDialect(), schemas=SCHEMAS) == sql

    def test_mysql_list_size_unchanged(self) -> None:
        schemas = {"t": Schema([FieldSchema("tags", repeated=True)])}
        assert convert("size(t.tags)", dialect=MySQLDialect(), schemas=schemas) == (
            "JSON_LENGTH(t.tags)"
        )

    @pytest.mark.parametrize(
        "dialect",
        [PostgresDialect(), SQLiteDialect(), DuckDBDialect(), BigQueryDialect(), SparkDialect()],
    )
    def test_other_dialects_unchanged(self, dialect) -> None:
        """LENGTH already counts characters of a string on these."""
        assert convert("size(name)", dialect=dialect) == "LENGTH(name)"
