"""Three forms that were invalid SQL on a tested engine version.

- PostgreSQL subscripts only a column without parentheses: ``ARRAY[1, 2][1]``
  and ``f(x)[1]`` are syntax errors, ``(ARRAY[1, 2])[1]`` is not.
- A nested JSON path: MySQL allows ``->``/``->>`` only after a column, so the
  keys are one path; DuckDB 2.0 parses ``a->'k'->>'j' = 'v'`` as
  ``a->('k'->>('j' = 'v'))``, so a chain is parenthesized. DuckDB's JSON array
  membership compares the element as text, as ``value`` is JSON.
- BigQuery's ``TIMESTAMP_ADD``/``TIMESTAMP_SUB`` take only a TIMESTAMP and
  units up to DAY; a DATE or DATETIME takes ``+``/``-`` with an INTERVAL.

The integration tests in ``tests/integration/test_subscripts_json_paths.py``
execute the PostgreSQL, MySQL and DuckDB forms.
"""

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

PG = PostgresDialect()


class TestPostgresSubscript:
    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            ("[1, 2, 3][0] == 1", "(ARRAY[1, 2, 3])[1] = 1"),
            ("[1, 2, 3][i] == 1", "(ARRAY[1, 2, 3])[i + 1] = 1"),
            ('name.split(",")[0] == "a"', "(STRING_TO_ARRAY(name, ','))[1] = 'a'"),
            (
                'tags.map(x, x + "s")[0] == "as"',
                "(ARRAY(SELECT x || 's' FROM UNNEST(tags) AS x))[1] = 'as'",
            ),
            (
                'tags.filter(x, x != "a")[0] == "b"',
                "(ARRAY(SELECT x FROM UNNEST(tags) AS x WHERE x != 'a'))[1] = 'b'",
            ),
        ],
    )
    def test_expression_is_parenthesized(self, cel, expected):
        assert convert(cel, dialect=PG) == expected

    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            ('tags[0] == "a"', "tags[1] = 'a'"),
            ('tags[i] == "a"', "tags[i + 1] = 'a'"),
            ('t.tags[0] == "a"', "t.tags[1] = 'a'"),
            # Already in parentheses in the CEL source: not doubled.
            ('(tags + ["x"])[0] == "a"', "(tags || ARRAY['x'])[1] = 'a'"),
            ("([1, 2])[0] == 1", "(ARRAY[1, 2])[1] = 1"),
        ],
    )
    def test_column_is_not_parenthesized(self, cel, expected):
        assert convert(cel, dialect=PG) == expected

    def test_parameterized(self):
        result = convert_parameterized("[1, 2, 3][0] == 1", dialect=PG)
        assert result.sql == "(ARRAY[$1, $2, $3])[1] = $4"

    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (DuckDBDialect(), "[1, 2, 3][1] = 1"),
            (BigQueryDialect(), "[1, 2, 3][OFFSET(0)] = 1"),
            (SparkDialect(), "array(1, 2, 3)[0] = 1"),
            (MySQLDialect(), "JSON_EXTRACT(JSON_ARRAY(1, 2, 3), '$[0]') = 1"),
            (SQLiteDialect(), "json_extract(json_array(1, 2, 3), '$[0]') = 1"),
        ],
    )
    def test_other_dialects_unchanged(self, dialect, expected):
        assert convert("[1, 2, 3][0] == 1", dialect=dialect) == expected


class TestJsonPath:
    _SCHEMA = {"product": Schema([FieldSchema("metadata", type="jsonb", is_json=True, is_jsonb=True)])}

    @pytest.mark.parametrize(
        ("dialect", "one", "two", "three"),
        [
            (
                PG,
                "product.metadata->>'brand' = 'x'",
                "product.metadata->'specs'->>'color' = 'x'",
                "product.metadata->'a'->'b'->>'c' = 'x'",
            ),
            (
                MySQLDialect(),
                "product.metadata->>'$.brand' = 'x'",
                "product.metadata->>'$.specs.color' = 'x'",
                "product.metadata->>'$.a.b.c' = 'x'",
            ),
            (
                DuckDBDialect(),
                "product.metadata->>'brand' = 'x'",
                "(product.metadata->'specs'->>'color') = 'x'",
                "(product.metadata->'a'->'b'->>'c') = 'x'",
            ),
            (
                SQLiteDialect(),
                "json_extract(product.metadata, '$.brand') = 'x'",
                "json_extract(json_extract(product.metadata, '$.specs'), '$.color') = 'x'",
                "json_extract(json_extract(json_extract(product.metadata, '$.a'), '$.b'), '$.c')"
                " = 'x'",
            ),
            (
                BigQueryDialect(),
                "JSON_VALUE(product.metadata, '$.brand') = 'x'",
                "JSON_VALUE(JSON_QUERY(product.metadata, '$.specs'), '$.color') = 'x'",
                "JSON_VALUE(JSON_QUERY(JSON_QUERY(product.metadata, '$.a'), '$.b'), '$.c') = 'x'",
            ),
        ],
    )
    def test_schema_field(self, dialect, one, two, three):
        options = {"dialect": dialect, "schemas": self._SCHEMA}
        assert convert('product.metadata.brand == "x"', **options) == one
        assert convert('product.metadata.specs.color == "x"', **options) == two
        assert convert('product.metadata.a.b.c == "x"', **options) == three

    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (PG, "tags->'corpus'->>'section' = 'x'"),
            (MySQLDialect(), "tags->>'$.corpus.section' = 'x'"),
            (DuckDBDialect(), "(tags->'corpus'->>'section') = 'x'"),
        ],
    )
    def test_json_variable(self, dialect, expected):
        cel = 'tags.corpus.section == "x"'
        assert convert(cel, dialect=dialect, json_variables={"tags"}) == expected
        cel = 'tags["corpus"]["section"] == "x"'
        assert convert(cel, dialect=dialect, json_variables={"tags"}) == expected

    def test_mysql_quote_in_key_is_escaped_once(self):
        # Field names are validated as identifiers; the escaping still applies
        # to every key of the joined path.
        dialect = MySQLDialect()
        out = []

        class W:
            def write(self, s: str) -> None:
                out.append(s)

        dialect.write_json_path(W(), lambda: out.append("c"), ["a'b", "d"])  # type: ignore[arg-type]
        assert "".join(out) == "c->>'$.a''b.d'"

    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (MySQLDialect(), "product.metadata->>'$.specs.color' IS NOT NULL"),
            (DuckDBDialect(), "(product.metadata->'specs'->>'color') IS NOT NULL"),
        ],
    )
    def test_nested_has(self, dialect, expected):
        cel = "has(product.metadata.specs.color)"
        assert convert(cel, dialect=dialect, schemas=self._SCHEMA) == expected

    def test_parameterized(self):
        result = convert_parameterized(
            'product.metadata.specs.color == "red"', dialect=MySQLDialect(), schemas=self._SCHEMA
        )
        assert result.sql == "product.metadata->>'$.specs.color' = ?"
        assert result.parameters == ["red"]


class TestDuckDBJsonArrayMembership:
    def test_schema_field(self):
        schemas = {"product": Schema([FieldSchema("tags", type="json", is_json=True)])}
        assert convert('"a" in product.tags', dialect=DuckDBDialect(), schemas=schemas) == (
            "EXISTS (SELECT 1 FROM json_each(product.tags)"
            " WHERE json_extract_string(value, '$') = 'a')"
        )

    def test_json_variable_path(self):
        assert convert('"a" in ctx.tags', dialect=DuckDBDialect(), json_variables={"ctx"}) == (
            "EXISTS (SELECT 1 FROM json_each(ctx->>'tags')"
            " WHERE json_extract_string(value, '$') = 'a')"
        )

    def test_parameterized(self):
        schemas = {"product": Schema([FieldSchema("tags", type="json", is_json=True)])}
        result = convert_parameterized('"a" in product.tags', dialect=DuckDBDialect(), schemas=schemas)
        assert result.sql == (
            "EXISTS (SELECT 1 FROM json_each(product.tags)"
            " WHERE json_extract_string(value, '$') = $1)"
        )


class TestBigQueryDateArithmetic:
    _SCHEMA = {
        "people": Schema(
            [
                FieldSchema("birthday", type="date"),
                FieldSchema("scheduled_at", type="datetime"),
                FieldSchema("created_at", type="timestamp"),
            ]
        )
    }
    BQ = BigQueryDialect()

    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            (
                'birthday + interval(1, MONTH) > date("2000-01-01")',
                "birthday + INTERVAL 1 MONTH > DATE('2000-01-01')",
            ),
            (
                'interval(1, MONTH) + birthday > date("2000-01-01")',
                "birthday + INTERVAL 1 MONTH > DATE('2000-01-01')",
            ),
            (
                'birthday - interval(2, YEAR) < date("2000-01-01")',
                "birthday - INTERVAL 2 YEAR < DATE('2000-01-01')",
            ),
            (
                'scheduled_at - duration("1h") > datetime("2024-01-01T00:00:00")',
                "scheduled_at - INTERVAL 1 HOUR > DATETIME('2024-01-01T00:00:00')",
            ),
            (
                'date("2000-01-01") + interval(1, DAY) > birthday',
                "DATE('2000-01-01') + INTERVAL 1 DAY > birthday",
            ),
            (
                "current_date() - interval(2, YEAR) > birthday",
                "CURRENT_DATE() - INTERVAL 2 YEAR > birthday",
            ),
            (
                "birthday + interval(1, DAY) + interval(1, MONTH) > birthday",
                "birthday + INTERVAL 1 DAY + INTERVAL 1 MONTH > birthday",
            ),
        ],
    )
    def test_date_and_datetime_use_operators(self, cel, expected):
        assert convert(cel, dialect=self.BQ, schemas=self._SCHEMA) == expected

    @pytest.mark.parametrize(
        ("cel", "expected"),
        [
            (
                'created_at + duration("90s") < timestamp("2024-01-01T00:00:00Z")',
                "TIMESTAMP_ADD(created_at, INTERVAL 90 SECOND)"
                " < CAST('2024-01-01T00:00:00Z' AS TIMESTAMP)",
            ),
            (
                'created_at - interval(1, DAY) < timestamp("2024-01-01T00:00:00Z")',
                "TIMESTAMP_SUB(created_at, INTERVAL 1 DAY)"
                " < CAST('2024-01-01T00:00:00Z' AS TIMESTAMP)",
            ),
        ],
    )
    def test_timestamp_keeps_timestamp_add(self, cel, expected):
        assert convert(cel, dialect=self.BQ, schemas=self._SCHEMA) == expected

    def test_parameterized(self):
        result = convert_parameterized(
            'birthday + interval(1, MONTH) > date("2000-01-01")',
            dialect=self.BQ,
            schemas=self._SCHEMA,
        )
        assert result.sql == "birthday + INTERVAL @p1 MONTH > DATE(@p2)"

    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            (PG, "birthday + INTERVAL '1 MONTH' > DATE('2000-01-01')"),
            (MySQLDialect(), "birthday + INTERVAL 1 MONTH > DATE('2000-01-01')"),
            (DuckDBDialect(), "birthday + INTERVAL (1) MONTH > DATE('2000-01-01')"),
            (SparkDialect(), "birthday + INTERVAL 1 MONTH > DATE('2000-01-01')"),
        ],
    )
    def test_other_dialects_unchanged(self, dialect, expected):
        cel = 'birthday + interval(1, MONTH) > date("2000-01-01")'
        assert convert(cel, dialect=dialect, schemas=self._SCHEMA) == expected
