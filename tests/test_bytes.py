"""Bytes literals and size() of bytes.

A CEL bytes literal is the UTF-8 encoding of its text, with ``\\xHH`` and
three octal digits as one octet each (cel-spec, langdef.md, "String and Bytes
Values"). The SQL writes those bytes, not the escape text of the source.

Where nothing else gives the literal a type (as in ``size(b"...")``) it is
written as a binary value on its own: ``'\\x..'::bytea`` on PostgreSQL and
``'\\x..'::BLOB`` on DuckDB, whose plain string literals are text. As an
operand of a comparison with anything but another bytes literal it is written
untyped, and the other operand gives it its type.
"""

from __future__ import annotations

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import UnsupportedExpressionError
from pycel2sql._utils import decode_bytes_literal
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

DIALECTS = {
    "postgresql": PostgresDialect(),
    "mysql": MySQLDialect(),
    "sqlite": SQLiteDialect(),
    "duckdb": DuckDBDialect(),
    "bigquery": BigQueryDialect(),
    "spark": SparkDialect(),
}
SCHEMAS = {"t": Schema([FieldSchema("data", type="bytes"), FieldSchema("name", type="text")])}


@pytest.mark.parametrize(
    ("literal", "value"),
    [
        (r'b"\xc3\xab"', b"\xc3\xab"),
        (r'b"\XC3\xAb"', b"\xc3\xab"),
        (r'b"\303\253"', b"\xc3\xab"),
        (r'b"\000\377"', b"\x00\xff"),
        ('b"zoë"', b"zo\xc3\xab"),
        (r'b"\u00eb"', b"\xc3\xab"),
        (r'b"\a\b\f\n\r\t\v"', b"\x07\x08\x0c\n\r\t\x0b"),
        (r'''b"\\\?\"\'\`"''', b"\\?\"'`"),
        (r"b'abc'", b"abc"),
        (r'B"abc"', b"abc"),
        ('b"""a\nb"""', b"a\nb"),
        (r"b'''\x41'''", b"A"),
        (r'br"\xc3\xab"', b"\\xc3\\xab"),
        (r"bR'\n'", b"\\n"),
        ('b""', b""),
    ],
)
def test_decode_bytes_literal(literal: str, value: bytes) -> None:
    assert decode_bytes_literal(literal) == value


@pytest.mark.parametrize(
    "literal",
    [
        r'b"\s"',  # not an escape
        r'b"\U0001F600"',  # \U is valid only in strings
        r'b"\400"',  # octal escapes end at 377
        r'b"\38"',  # not three octal digits
        r'b"\xg0"',
        r'b"\u00e"',
        r'b"\ud800"',  # a surrogate is not a code point
    ],
)
def test_invalid_escapes_are_rejected(literal: str) -> None:
    with pytest.raises(UnsupportedExpressionError):
        decode_bytes_literal(literal)
    with pytest.raises(UnsupportedExpressionError):
        convert(f"size({literal}) == 1")


# size() of a literal: nothing else types it.
SIZE_OF_LITERAL = {
    "postgresql": r"LENGTH('\xc3ab'::bytea) = 2",
    "mysql": r"LENGTH(X'c3ab') = 2",
    "sqlite": r"LENGTH(X'c3ab') = 2",
    "duckdb": r"octet_length('\xC3\xAB'::BLOB) = 2",
    "bigquery": r'LENGTH(b"\303\253") = 2',
    "spark": r"LENGTH(X'C3AB') = 2",
}


@pytest.mark.parametrize("name", list(DIALECTS))
@pytest.mark.parametrize("cel", [r'size(b"\xc3\xab") == 2', r'size(b"\303\253") == 2',
                                 'size(b"ë") == 2', r'b"\xc3\xab".size() == 2'])
def test_size_of_a_literal(name: str, cel: str) -> None:
    assert convert(cel, dialect=DIALECTS[name]) == SIZE_OF_LITERAL[name]
    result = convert_parameterized(cel, dialect=DIALECTS[name])
    assert result.parameters == [b"\xc3\xab", 2]


# A literal compared with a bytes column: untyped, the column types it.
COMPARED_WITH_COLUMN = {
    "postgresql": r"t.data = '\x7a6fc3ab'",
    "mysql": r"t.data = X'7a6fc3ab'",
    "sqlite": r"t.data = X'7a6fc3ab'",
    "duckdb": r"t.data = '\x7A\x6F\xC3\xAB'",
    "bigquery": r't.data = b"\172\157\303\253"',
    "spark": r"t.data = X'7A6FC3AB'",
}


@pytest.mark.parametrize("name", list(DIALECTS))
def test_literal_compared_with_a_column(name: str) -> None:
    dialect = DIALECTS[name]
    assert convert(r't.data == b"zo\xc3\xab"', dialect=dialect, schemas=SCHEMAS) == (
        COMPARED_WITH_COLUMN[name]
    )
    # Either side.
    lhs, _, rhs = COMPARED_WITH_COLUMN[name].partition(" = ")
    assert convert(r'b"zo\xc3\xab" == t.data', dialect=dialect, schemas=SCHEMAS) == (
        f"{rhs} = {lhs}"
    )


TWO_LITERALS = {
    "postgresql": r"'\x61'::bytea = '\x61'::bytea",
    "mysql": "X'61' = X'61'",
    "sqlite": "X'61' = X'61'",
    "duckdb": r"'\x61'::BLOB = '\x61'::BLOB",
    "bigquery": r'b"\141" = b"\141"',
    "spark": "X'61' = X'61'",
}


@pytest.mark.parametrize("name", list(DIALECTS))
def test_two_literals_compared_are_both_typed(name: str) -> None:
    assert convert('b"a" == b"a"', dialect=DIALECTS[name]) == TWO_LITERALS[name]


SIZE_OF_COLUMN = {
    "postgresql": "LENGTH(t.data) = 4",
    "mysql": "LENGTH(t.data) = 4",
    "sqlite": "LENGTH(t.data) = 4",
    "duckdb": "octet_length(t.data) = 4",  # DuckDB has no LENGTH(BLOB)
    "bigquery": "LENGTH(t.data) = 4",
    "spark": "LENGTH(t.data) = 4",
}


@pytest.mark.parametrize("name", list(DIALECTS))
def test_size_of_a_bytes_column(name: str) -> None:
    dialect = DIALECTS[name]
    assert convert("size(t.data) == 4", dialect=dialect, schemas=SCHEMAS) == SIZE_OF_COLUMN[name]
    assert convert("t.data.size() == 4", dialect=dialect, schemas=SCHEMAS) == (
        SIZE_OF_COLUMN[name]
    )


def test_size_of_a_string_column_is_unchanged_on_duckdb() -> None:
    assert convert("size(t.name) == 4", dialect=DuckDBDialect(), schemas=SCHEMAS) == (
        "LENGTH(t.name) = 4"
    )


def test_parameterized_bytes_are_the_decoded_bytes() -> None:
    result = convert_parameterized(r't.data == b"\303\253zo\n"', schemas=SCHEMAS)
    assert result.sql == "t.data = $1"
    assert result.parameters == [b"\xc3\xabzo\n"]
