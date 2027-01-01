"""Cross-dialect parametrized tests for expressions that should be identical."""

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

ALL_DIALECTS = [
    pytest.param(PostgresDialect(), id="postgres"),
    pytest.param(DuckDBDialect(), id="duckdb"),
    pytest.param(BigQueryDialect(), id="bigquery"),
    pytest.param(MySQLDialect(), id="mysql"),
    pytest.param(SparkDialect(), id="spark"),
    pytest.param(SQLiteDialect(), id="sqlite"),
]

_DIALECTS_BY_ID = {
    "postgres": PostgresDialect(),
    "duckdb": DuckDBDialect(),
    "bigquery": BigQueryDialect(),
    "mysql": MySQLDialect(),
    "spark": SparkDialect(),
    "sqlite": SQLiteDialect(),
}


def _expected_params(expected: dict[str, str]):
    """Build parametrize args mapping a dialect to its expected SQL string."""
    return [pytest.param(_DIALECTS_BY_ID[name], sql, id=name) for name, sql in expected.items()]


class TestNullComparisons:
    @pytest.mark.parametrize("dialect", ALL_DIALECTS)
    def test_is_not_null(self, dialect):
        assert convert("null_var != null", dialect=dialect) == "null_var IS NOT NULL"


class TestBoolComparisons:
    @pytest.mark.parametrize("dialect", ALL_DIALECTS)
    def test_is_true(self, dialect):
        assert convert("adult == true", dialect=dialect) == "adult IS TRUE"

    @pytest.mark.parametrize("dialect", ALL_DIALECTS)
    def test_is_false(self, dialect):
        assert convert("adult == false", dialect=dialect) == "adult IS FALSE"

    @pytest.mark.parametrize("dialect", ALL_DIALECTS)
    def test_is_not_false(self, dialect):
        assert convert("adult != false", dialect=dialect) == "adult IS NOT FALSE"


class TestLogicalOperators:
    @pytest.mark.parametrize("dialect", ALL_DIALECTS)
    def test_not(self, dialect):
        assert convert("!active", dialect=dialect) == "NOT active"

    @pytest.mark.parametrize("dialect", ALL_DIALECTS)
    def test_and(self, dialect):
        assert convert("age > 10 && age < 30", dialect=dialect) == "age > 10 AND age < 30"

    @pytest.mark.parametrize("dialect", ALL_DIALECTS)
    def test_or(self, dialect):
        assert convert("age < 10 || age > 30", dialect=dialect) == "age < 10 OR age > 30"


class TestArithmetic:
    @pytest.mark.parametrize("dialect", ALL_DIALECTS)
    def test_subtraction(self, dialect):
        assert convert("5 - 3 == 2", dialect=dialect) == "5 - 3 = 2"

    @pytest.mark.parametrize("dialect", ALL_DIALECTS)
    def test_multiplication(self, dialect):
        assert convert("2 * 3 == 6", dialect=dialect) == "2 * 3 = 6"

    @pytest.mark.parametrize("dialect", ALL_DIALECTS)
    def test_division(self, dialect):
        # Integer division truncates toward zero (conformance SPEC.md,
        # "Integer division").
        want = {
            DuckDBDialect: "6 // 2 = 3",
            MySQLDialect: "6 DIV 2 = 3",
            BigQueryDialect: "DIV(6, 2) = 3",
            SparkDialect: "6 div 2 = 3",
        }.get(type(dialect), "6 / 2 = 3")
        assert convert("6 / 2 == 3", dialect=dialect) == want


class TestTernary:
    @pytest.mark.parametrize("dialect", ALL_DIALECTS)
    def test_ternary(self, dialect):
        result = convert("age > 18 ? true : false", dialect=dialect)
        assert result == "CASE age > 18 WHEN TRUE THEN TRUE WHEN FALSE THEN FALSE END"


class TestComparisonOperators:
    @pytest.mark.parametrize("dialect", ALL_DIALECTS)
    def test_greater_equal(self, dialect):
        assert convert("age >= 20", dialect=dialect) == "age >= 20"


class TestNegation:
    @pytest.mark.parametrize("dialect", ALL_DIALECTS)
    def test_negative_number(self, dialect):
        assert convert("-5 == x", dialect=dialect) == "-5 = x"


class TestJSONArrayMembership:
    """`x in <json array field>` routes to a dialect-specific membership predicate.

    Ported from cel2sql4j PR #20 (commit 1835215): the converter now passes the
    candidate element to the dialect, so each dialect owns the full predicate
    instead of the converter emitting a broken `elem = <dialect output>` inline.
    """

    # A repeated JSON column is a list; a JSON column that is not is a dyn
    # value, whose membership is a CASE on its type (v0.34.0).
    _JSONB = {"t": Schema([FieldSchema(name="tags", type="jsonb", repeated=True, is_json=True, is_jsonb=True)])}
    _JSON = {"t": Schema([FieldSchema(name="tags", type="json", repeated=True, is_json=True, is_jsonb=False)])}
    _NESTED = {"t": Schema([FieldSchema(name="metadata", type="jsonb", is_json=True, is_jsonb=True)])}

    @pytest.mark.parametrize("dialect, expected", _expected_params({
        "postgres": "'x' = ANY(ARRAY(SELECT jsonb_array_elements_text(t.tags)))",
        "duckdb": "EXISTS (SELECT 1 FROM json_each(t.tags) WHERE json_extract_string(value, '$') = 'x')",
        "bigquery": "'x' IN UNNEST(JSON_VALUE_ARRAY(t.tags))",
        "mysql": "JSON_OVERLAPS(JSON_ARRAY('x'), t.tags)",
        "spark": "array_contains(from_json(t.tags, 'ARRAY<STRING>'), 'x')",
        "sqlite": "EXISTS (SELECT 1 FROM json_each(t.tags) WHERE value = 'x')",
    }))
    def test_direct_jsonb_field(self, dialect, expected):
        assert convert('"x" in t.tags', dialect=dialect, schemas=self._JSONB) == expected

    def test_direct_json_field_uses_json_func(self):
        # A plain (non-JSONB) JSON field selects json_array_elements_text on PG.
        assert (
            convert('"x" in t.tags', dialect=PostgresDialect(), schemas=self._JSON)
            == "'x' = ANY(ARRAY(SELECT json_array_elements_text(t.tags)))"
        )

    @pytest.mark.parametrize("dialect, expected", _expected_params({
        # The list inside the JSON value is extracted as JSON (->, JSON_QUERY),
        # not as text: jsonb_array_elements_text(text) does not exist, and
        # BigQuery's JSON_VALUE of an array is NULL.
        # A key of a JSON column is dyn: a CASE on its JSON type (v0.34.0).
        "postgres": "CASE jsonb_typeof(t.metadata->'tags') WHEN 'array' THEN 'x' = ANY(ARRAY(SELECT jsonb_array_elements_text(t.metadata->'tags'))) WHEN 'object' THEN t.metadata->'tags'->'x' IS NOT NULL END",
        "duckdb": "CASE json_type(t.metadata->'tags') WHEN 'ARRAY' THEN EXISTS (SELECT 1 FROM json_each(t.metadata->'tags') WHERE json_extract_string(value, '$') = 'x') WHEN 'OBJECT' THEN list_contains(json_keys(t.metadata->'tags'), 'x') END",
        "bigquery": "CASE JSON_TYPE(JSON_QUERY(t.metadata, '$.tags')) WHEN 'array' THEN 'x' IN UNNEST(JSON_VALUE_ARRAY(JSON_QUERY(t.metadata, '$.tags'))) WHEN 'object' THEN JSON_QUERY(t.metadata, '$.tags')['x'] IS NOT NULL END",
        "mysql": "CASE JSON_TYPE(t.metadata->'$.tags') WHEN 'ARRAY' THEN JSON_OVERLAPS(JSON_ARRAY('x'), t.metadata->'$.tags') WHEN 'OBJECT' THEN 'x' MEMBER OF(JSON_KEYS(t.metadata->'$.tags')) END",
        "spark": "CASE WHEN from_json(t.metadata, 'STRUCT<`tags`: ARRAY<STRING>>').`tags` IS NOT NULL THEN array_contains(from_json(t.metadata, 'STRUCT<`tags`: ARRAY<STRING>>').`tags`, 'x') ELSE map_contains_key(from_json(t.metadata, 'STRUCT<`tags`: MAP<STRING, STRING>>').`tags`, 'x') END",
        "sqlite": "CASE json_type(t.metadata, '$.tags') WHEN 'array' THEN EXISTS (SELECT 1 FROM json_each(json_extract(t.metadata, '$.tags')) WHERE value = 'x') WHEN 'object' THEN EXISTS (SELECT 1 FROM json_each(json_extract(t.metadata, '$.tags')) WHERE key = 'x') END",
    }))
    def test_nested_json_access(self, dialect, expected):
        assert convert('"x" in t.metadata.tags', dialect=dialect, schemas=self._NESTED) == expected

    @pytest.mark.parametrize("dialect", ALL_DIALECTS)
    def test_non_json_field_unaffected(self, dialect):
        # No schema → plain array membership, never the JSON-membership predicate.
        # (SQLite/DuckDB plain membership uses `IN (SELECT value FROM json_each(...))`,
        # which is distinct from the new `EXISTS (... WHERE value = ...)` JSON path.)
        result = convert("x in y", dialect=dialect)
        if isinstance(dialect, MySQLDialect):
            # MySQL's plain list membership is JSON_OVERLAPS too, as lists are
            # JSON arrays there; the list is the column itself.
            assert result == "JSON_OVERLAPS(JSON_ARRAY(x), y)"
            return
        for marker in (
            "EXISTS (SELECT 1 FROM json_each",
            "JSON_VALUE_ARRAY",
            "JSON_OVERLAPS",
            "jsonb_array_elements",
            "from_json",
        ):
            assert marker not in result


class TestEmptyLists:
    """Membership in, and a boolean comprehension over, an empty list literal
    is a constant (conformance SPEC.md, "Empty lists"): PostgreSQL cannot type
    ARRAY[], and MySQL's JSON_TABLE over it fails on a collation mix. The suite
    covers x in [], its negation and exists(); these cover the rest."""

    @pytest.mark.parametrize("dialect", ALL_DIALECTS)
    @pytest.mark.parametrize(
        ("cel", "want"),
        [
            ("[].all(x, x == name)", "TRUE"),
            ("[].exists_one(x, x == name)", "FALSE"),
            ("age > 1 && [].all(x, x == name)", "age > 1 AND TRUE"),
            ("!([].exists(x, x == name))", "NOT FALSE"),
            ("adult ? name in [] : true", "CASE adult WHEN TRUE THEN FALSE WHEN FALSE THEN TRUE END"),
            ("(name in []) == false", "(FALSE) IS FALSE"),
            ("name in [] || name in ['a']", None),
        ],
    )
    def test_constant(self, dialect, cel, want):
        got = convert(cel, dialect=dialect)
        if want is None:
            assert got.startswith("FALSE OR ")
        else:
            assert got == want

    @pytest.mark.parametrize("dialect", ALL_DIALECTS)
    def test_parameterized_binds_nothing(self, dialect):
        result = convert_parameterized('name + "x" in []', dialect=dialect)
        assert result.sql == "FALSE"
        assert result.parameters == []
