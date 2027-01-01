"""MySQL dialect-specific tests."""

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import UnsupportedDialectFeatureError
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.schema import FieldSchema, Schema


@pytest.fixture
def d():
    return MySQLDialect()


class TestMySQLLiterals:
    def test_string_literal(self, d):
        assert convert('name == "alice"', dialect=d) == "name = 'alice'"

    def test_bytes_literal(self, d):
        result = convert('b"abc" == data', dialect=d)
        assert "X'" in result


class TestMySQLParams:
    def test_param_placeholder(self, d):
        result = convert_parameterized('name == "alice"', dialect=d)
        assert result.sql == "name = ?"
        assert result.parameters == ["alice"]

    def test_multiple_params(self, d):
        result = convert_parameterized("age > 10 && age < 30", dialect=d)
        # MySQL uses positional ? for all params
        assert result.sql.count("?") == 2


class TestMySQLStringConcat:
    def test_string_concat(self, d):
        result = convert('"hello" + " world"', dialect=d)
        assert "CONCAT(" in result
        assert "'hello'" in result
        assert "' world'" in result


class TestMySQLArrays:
    def test_array_literal(self, d):
        result = convert("[1, 2, 3]", dialect=d)
        assert "JSON_ARRAY(" in result

    def test_array_membership(self, d):
        result = convert("x in [1, 2, 3]", dialect=d)
        assert result == "JSON_OVERLAPS(JSON_ARRAY(x), JSON_ARRAY(1, 2, 3))"

    # A JSON value in a list is v MEMBER OF(list), NULL for a missing key, so
    # that its negation selects nothing either; JSON_OVERLAPS(JSON_ARRAY(v), ...)
    # is false there (conformance SPEC.md, "A JSON value in a list"). The suite
    # covers a JSON column field in a literal list.
    @pytest.mark.parametrize(
        ("cel", "want"),
        [
            ("t.page.title in t.tags", "t.page->>'$.title' MEMBER OF(t.tags)"),
            # Below NOT a field of a JSON column is tested for JSON null
            # (conformance SPEC.md, "Missing keys and JSON null").
            ("!(t.page.title in t.page.labels)",
             "NOT (CASE WHEN JSON_TYPE(t.page->'$.title') = 'NULL' THEN FALSE"
             " ELSE CASE WHEN t.page->>'$.title' IS NOT NULL THEN CASE"
             " JSON_TYPE(t.page->'$.labels') WHEN 'ARRAY' THEN t.page->>'$.title'"
             " MEMBER OF(t.page->'$.labels') WHEN 'OBJECT' THEN t.page->>'$.title'"
             " MEMBER OF(JSON_KEYS(t.page->'$.labels')) END END END)"),
            ("!(ctx.k in ctx.list)", "NOT (ctx->>'$.k' MEMBER OF(ctx->'$.list'))"),
            ('ctx.k in ["a"]', "ctx->>'$.k' MEMBER OF(JSON_ARRAY('a'))"),
            ("ctx.k in ctx.list", "ctx->>'$.k' MEMBER OF(ctx->'$.list')"),
            # A column keeps JSON_OVERLAPS in a JSON array; in a map a NULL
            # column is FALSE, as on PostgreSQL; a key of a JSON column is
            # dyn, a CASE on its type (v0.34.0).
            (
                "t.name in t.page.labels",
                "CASE JSON_TYPE(t.page->'$.labels') WHEN 'ARRAY' THEN"
                " JSON_OVERLAPS(JSON_ARRAY(t.name), t.page->'$.labels') WHEN 'OBJECT' THEN"
                " COALESCE(t.name MEMBER OF(JSON_KEYS(t.page->'$.labels')), CASE WHEN"
                " t.page->'$.labels' IS NOT NULL THEN FALSE END) END",
            ),
        ],
    )
    def test_json_value_membership(self, d, cel, want):
        schemas = {
            "t": Schema([
                FieldSchema("name"),
                FieldSchema("tags", repeated=True),
                FieldSchema("page", "json", is_json=True),
            ])
        }
        assert convert(cel, dialect=d, schemas=schemas, json_variables=["ctx"]) == want

    def test_array_index_const(self, d):
        schemas = {"t": Schema([FieldSchema("arr", type="text", repeated=True)])}
        result = convert("t.arr[0]", dialect=d, schemas=schemas)
        # A text list's element is read as text (conformance v0.23.0).
        assert result == "t.arr->>'$[0]'"
        # A list with no declared type says nothing of its elements.
        untyped = {"t": Schema([FieldSchema("arr", repeated=True)])}
        assert convert("t.arr[0]", dialect=d, schemas=untyped) == "JSON_EXTRACT(t.arr, '$[0]')"
        ints = {"t": Schema([FieldSchema("arr", type="int", repeated=True)])}
        assert convert("t.arr[0]", dialect=d, schemas=ints) == "JSON_EXTRACT(t.arr, '$[0]')"

    def test_array_length(self, d):
        schemas = {"t": Schema([FieldSchema("arr", repeated=True)])}
        result = convert("t.arr.size()", dialect=d, schemas=schemas)
        assert "JSON_LENGTH(" in result


class TestMySQLStringFunctions:
    def test_contains(self, d):
        result = convert('name.contains("test")', dialect=d)
        assert "LOCATE(" in result
        assert "> 0" in result

    def test_split_unsupported(self, d):
        # MySQL has no function that splits a string into an array.
        with pytest.raises(UnsupportedDialectFeatureError):
            convert('"a,b,c".split(",")', dialect=d)
        with pytest.raises(UnsupportedDialectFeatureError):
            convert('name.split(",", 2)', dialect=d)


class TestMySQLRegex:
    def test_regex_match(self, d):
        result = convert('name.matches("^[a-z]+$")', dialect=d)
        assert "REGEXP" in result

    def test_regex_case_insensitive(self, d):
        result = convert('name.matches("(?i)test")', dialect=d)
        assert "REGEXP" in result


class TestMySQLTypeCasting:
    def test_cast_to_numeric(self, d):
        schemas = {"t": Schema([FieldSchema("data", is_json=True)])}
        result = convert("t.data.num > 5", dialect=d, schemas=schemas)
        assert "+ 0" in result

    def test_type_name_int(self, d):
        result = convert('int(42)', dialect=d)
        assert "SIGNED" in result

    def test_type_name_string(self, d):
        result = convert('string(42)', dialect=d)
        assert "CHAR" in result

    def test_timestamp_cast(self, d):
        result = convert('timestamp("2021-01-01T00:00:00Z")', dialect=d)
        assert "CAST(" in result
        assert "DATETIME" in result


class TestMySQLTimestamps:
    def test_timestamp_arithmetic(self, d):
        result = convert('timestamp("2021-01-01T00:00:00Z") + duration("1h")', dialect=d)
        assert "INTERVAL" in result

    def test_extract_dow(self, d):
        result = convert("created_at.getDayOfWeek()", dialect=d)
        # CEL: 0 = Sunday. MySQL's DAYOFWEEK is 1 = Sunday.
        assert result == "DAYOFWEEK(created_at) - 1"


class TestMySQLJSON:
    def test_json_field_access(self, d):
        schemas = {"t": Schema([FieldSchema("data", is_json=True)])}
        result = convert("t.data.name", dialect=d, schemas=schemas)
        assert "->>" in result
        assert "$." in result

    def test_json_existence(self, d):
        schemas = {"t": Schema([FieldSchema("data", is_json=True)])}
        result = convert("has(t.data.name)", dialect=d, schemas=schemas)
        assert "JSON_CONTAINS_PATH(" in result


class TestMySQLComprehensions:
    def test_map(self, d):
        schemas = {"t": Schema([FieldSchema("arr", repeated=True)])}
        result = convert("t.arr.map(x, x + 1)", dialect=d, schemas=schemas)
        assert "JSON_ARRAYAGG(" in result
        assert "JSON_TABLE(" in result

    def test_filter(self, d):
        schemas = {"t": Schema([FieldSchema("arr", repeated=True)])}
        result = convert("t.arr.filter(x, x > 0)", dialect=d, schemas=schemas)
        assert "JSON_ARRAYAGG(" in result

    def test_exists(self, d):
        schemas = {"t": Schema([FieldSchema("arr", repeated=True)])}
        result = convert("t.arr.exists(x, x > 5)", dialect=d, schemas=schemas)
        # COUNT comparison, not EXISTS: MySQL 8.x turns a correlated EXISTS
        # into a semijoin and loses the JSON_TABLE correlation.
        assert result.startswith("(SELECT COUNT(*) FROM ")
        assert result.endswith(") > 0")
        assert "JSON_TABLE(" in result
        assert ") AS x WHERE x.value > 5)" in result


class TestMySQLStruct:
    def test_struct(self, d):
        result = convert('{"a": 1}', dialect=d)
        assert result == "ROW(1)"
