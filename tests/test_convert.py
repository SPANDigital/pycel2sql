"""Core conversion tests - ported from cel2sql_test.go TestConvert."""

import pytest

from pycel2sql import convert
from pycel2sql._errors import ConversionError


class TestBasicOperators:
    def test_is_not_null(self):
        assert convert("null_var != null") == "null_var IS NOT NULL"

    def test_is_true(self):
        assert convert("adult == true") == "adult IS TRUE"

    def test_is_false(self):
        assert convert("adult == false") == "adult IS FALSE"

    def test_is_not_false(self):
        assert convert("adult != false") == "adult IS NOT FALSE"

    def test_greater_than(self):
        assert convert("age > 10") == "age > 10"

    def test_less_equal(self):
        assert convert("age <= 30") == "age <= 30"


class TestLogicalOperators:
    def test_or(self):
        result = convert('name.startsWith("a") || name.endsWith("z")')
        assert result == "name LIKE 'a%' ESCAPE E'\\\\' OR name LIKE '%z' ESCAPE E'\\\\'"

    def test_parenthesized(self):
        result = convert('age >= 10 && (name.startsWith("a") || name.endsWith("z"))')
        assert result == "age >= 10 AND (name LIKE 'a%' ESCAPE E'\\\\' OR name LIKE '%z' ESCAPE E'\\\\')"


class TestArithmetic:
    def test_subtract(self):
        assert convert("5 - 3 == 2") == "5 - 3 = 2"

    def test_multiply(self):
        assert convert("2 * 3 == 6") == "2 * 3 = 6"

    def test_divide(self):
        assert convert("6 / 2 == 3") == "6 / 2 = 3"


class TestListLiterals:
    def test_array_index_negative(self):
        with pytest.raises(ConversionError):
            convert("string_list[-1]")


class TestMapLiterals:
    def test_map_var_index(self):
        result = convert('string_int_map["one"] == 1')
        assert result == "string_int_map.one = 1"


class TestFieldAccess:
    def test_field_select(self):
        assert convert('page.title == "test"') == "page.title = 'test'"

    def test_field_starts_with(self):
        result = convert('page.title.startsWith("test")')
        assert result == "page.title LIKE 'test%' ESCAPE E'\\\\'"


class TestTypeCasting:
    def test_cast_int(self):
        # PostgreSQL cannot cast boolean to bigint; see tests/test_type_inference.py.
        assert convert("int(true) == 1") == "CAST(TRUE AS INTEGER) = 1"
        assert convert("int(age) == 1") == "CAST(age AS BIGINT) = 1"


class TestSize:
    def test_size_bytes(self):
        assert convert('size(bytes("test"))') == "LENGTH(CAST('test' AS BYTEA))"


class TestNullByteSecurity:
    def test_null_byte_in_string(self):
        with pytest.raises(ConversionError, match="null bytes"):
            convert('name == "test\\x00value"')

    def test_null_byte_in_starts_with(self):
        with pytest.raises(ConversionError, match="null bytes"):
            convert('name.startsWith("\\x00test")')

    def test_null_byte_in_ends_with(self):
        with pytest.raises(ConversionError, match="null bytes"):
            convert('name.endsWith("test\\x00")')

    def test_null_byte_in_matches(self):
        with pytest.raises(ConversionError, match="null bytes"):
            convert('name.matches("\\x00")')

    def test_valid_string(self):
        assert convert('name == "valid"') == "name = 'valid'"


class TestInOperator:
    def test_in_list(self):
        result = convert("age in [18, 21, 25]")
        assert result == "age = ANY(ARRAY[18, 21, 25])"

    def test_in_string_list(self):
        result = convert('name in ["John", "Jane"]')
        assert result == "name = ANY(ARRAY['John', 'Jane'])"

    def test_in_variable(self):
        result = convert('"test" in string_list')
        assert result == "'test' = ANY(string_list)"


class TestHasFunction:
    def test_has_field(self):
        result = convert("has(page.title)")
        assert result == "page.title IS NOT NULL"
