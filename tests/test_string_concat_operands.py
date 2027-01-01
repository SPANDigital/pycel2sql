"""``+`` is string concatenation only where an operand's result is a string.

A call whose result is not a string (a timestamp or duration accessor,
``size()``, ``int()``, ``indexOf()``, ...) is never a string operand, whatever
string literals its arguments hold; a value of a JSON variable declared as
string (``map<string,string>``, ``map<string,list<string>>``) is one.
"""

import re

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import UnsupportedDialectFeatureError
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

_DIALECTS = {
    "postgresql": PostgresDialect,
    "mysql": MySQLDialect,
    "sqlite": SQLiteDialect,
    "duckdb": DuckDBDialect,
    "bigquery": BigQueryDialect,
    "spark": SparkDialect,
    "opensearch": OpenSearchDialect,
}

_JSON_VARIABLES = {"page": "string", "doc": "list<string>", "counts": "int"}

_DURATION_REFUSED = "a duration accessor is not supported"

# cel -> dialect -> the SQL, or an UnsupportedDialectFeatureError message.
_CASES: dict[str, dict[str, str]] = {
    'duration("90m").getMinutes() + 1 == 91': {
        "postgresql": "TRUNC(EXTRACT(EPOCH FROM INTERVAL '90 MINUTE') / 60) + 1 = 91",
        "mysql": _DURATION_REFUSED,
        "sqlite": _DURATION_REFUSED,
        "duckdb": "(epoch_us(INTERVAL 90 MINUTE) // 60000000) + 1 = 91",
        "bigquery": "DIV(UNIX_MICROS(TIMESTAMP_MICROS(0) + INTERVAL 90 MINUTE), 60000000) + 1 = 91",
        "spark": "(unix_micros(timestamp_micros(0) + INTERVAL 90 MINUTE) div 60000000) + 1 = 91",
        "opensearch": _DURATION_REFUSED,
    },
    'duration("10s").getSeconds() + 2 == 12': {
        "postgresql": "TRUNC(EXTRACT(EPOCH FROM INTERVAL '10 SECOND')) + 2 = 12",
        "mysql": _DURATION_REFUSED,
        "sqlite": _DURATION_REFUSED,
        "duckdb": "(epoch_us(INTERVAL 10 SECOND) // 1000000) + 2 = 12",
        "bigquery": "DIV(UNIX_MICROS(TIMESTAMP_MICROS(0) + INTERVAL 10 SECOND), 1000000) + 2 = 12",
        "spark": "(unix_micros(timestamp_micros(0) + INTERVAL 10 SECOND) div 1000000) + 2 = 12",
        "opensearch": _DURATION_REFUSED,
    },
    'timestamp("2024-01-01T00:00:00Z").getHours() + 1 == 1': {
        "postgresql": (
            "EXTRACT(HOUR FROM CAST('2024-01-01T00:00:00Z' AS TIMESTAMP WITH TIME ZONE)) + 1 = 1"
        ),
        "mysql": "EXTRACT(HOUR FROM CAST('2024-01-01T00:00:00Z' AS DATETIME)) + 1 = 1",
        "sqlite": "CAST(strftime('%H', datetime('2024-01-01T00:00:00Z')) AS INTEGER) + 1 = 1",
        "duckdb": "EXTRACT(HOUR FROM CAST('2024-01-01T00:00:00Z' AS TIMESTAMPTZ)) + 1 = 1",
        "bigquery": "EXTRACT(HOUR FROM CAST('2024-01-01T00:00:00Z' AS TIMESTAMP)) + 1 = 1",
        "spark": "EXTRACT(HOUR FROM CAST('2024-01-01T00:00:00Z' AS TIMESTAMP)) + 1 = 1",
        "opensearch": "EXTRACT(HOUR FROM CAST('2024-01-01T00:00:00Z' AS TIMESTAMP)) + 1 = 1",
    },
    'size("abc") + 1 == 4': {
        "postgresql": "LENGTH('abc') + 1 = 4",
        "mysql": "CHAR_LENGTH('abc') + 1 = 4",
        "sqlite": "LENGTH('abc') + 1 = 4",
        "duckdb": "LENGTH('abc') + 1 = 4",
        "bigquery": "LENGTH('abc') + 1 = 4",
        "spark": "LENGTH('abc') + 1 = 4",
        "opensearch": "the length of a string in characters is not supported in OpenSearch SQL",
    },
    'int("5") + 1 == 6': {
        "postgresql": "CAST('5' AS BIGINT) + 1 = 6",
        "mysql": "CAST('5' AS SIGNED) + 1 = 6",
        "sqlite": "CAST('5' AS INTEGER) + 1 = 6",
        "duckdb": "CAST('5' AS BIGINT) + 1 = 6",
        "bigquery": "CAST('5' AS INT64) + 1 = 6",
        "spark": "CAST('5' AS BIGINT) + 1 = 6",
        "opensearch": "CAST('5' AS LONG) + 1 = 6",
    },
    'double("1.5") + 1.0 == 2.5': {
        "postgresql": "CAST('1.5' AS DOUBLE PRECISION) + 1.0 = 2.5",
        "mysql": "CAST('1.5' AS DOUBLE) + 1.0 = 2.5",
        "sqlite": "CAST('1.5' AS REAL) + 1.0 = 2.5",
        "duckdb": "CAST('1.5' AS DOUBLE) + 1.0 = 2.5",
        "bigquery": "CAST('1.5' AS FLOAT64) + 1.0 = 2.5",
        "spark": "CAST('1.5' AS DOUBLE) + 1.0 = 2.5",
        "opensearch": "CAST('1.5' AS DOUBLE) + 1.0 = 2.5",
    },
    'name.indexOf("a") + 1 == 1': {
        "postgresql": (
            "CASE WHEN POSITION('a' IN name) > 0 THEN POSITION('a' IN name) - 1 ELSE -1 END + 1 = 1"
        ),
        "mysql": (
            "CASE WHEN POSITION('a' IN name) > 0 THEN POSITION('a' IN name) - 1 ELSE -1 END + 1 = 1"
        ),
        "sqlite": "CASE WHEN INSTR(name, 'a') > 0 THEN INSTR(name, 'a') - 1 ELSE -1 END + 1 = 1",
        "duckdb": (
            "CASE WHEN POSITION('a' IN name) > 0 THEN POSITION('a' IN name) - 1 ELSE -1 END + 1 = 1"
        ),
        "bigquery": "CASE WHEN STRPOS(name, 'a') > 0 THEN STRPOS(name, 'a') - 1 ELSE -1 END + 1 = 1",
        "spark": (
            "CASE WHEN POSITION('a' IN name) > 0 THEN POSITION('a' IN name) - 1 ELSE -1 END + 1 = 1"
        ),
        "opensearch": (
            "CASE WHEN POSITION('a' IN name) > 0 THEN POSITION('a' IN name) - 1 ELSE -1 END + 1 = 1"
        ),
    },
    # The condition of a conditional does not make it a string.
    '(name == "a" ? 1 : 2) + 1 == 2': {
        "postgresql": (
            "(CASE name IS NOT DISTINCT FROM 'a' WHEN TRUE THEN 1 WHEN FALSE THEN 2 END) + 1 = 2"
        ),
        "mysql": "(CASE name <=> 'a' WHEN TRUE THEN 1 WHEN FALSE THEN 2 END) + 1 = 2",
        "sqlite": "(CASE name IS 'a' WHEN TRUE THEN 1 WHEN FALSE THEN 2 END) + 1 = 2",
        "duckdb": (
            "(CASE name IS NOT DISTINCT FROM 'a' WHEN TRUE THEN 1 WHEN FALSE THEN 2 END) + 1 = 2"
        ),
        "bigquery": (
            "(CASE name IS NOT DISTINCT FROM 'a' WHEN TRUE THEN 1 WHEN FALSE THEN 2 END) + 1 = 2"
        ),
        "spark": "(CASE name <=> 'a' WHEN TRUE THEN 1 WHEN FALSE THEN 2 END) + 1 = 2",
        "opensearch": (
            "(CASE name IS NOT NULL AND name = 'a' WHEN TRUE THEN 1 WHEN FALSE THEN 2 END) + 1 = 2"
        ),
    },
    # A string key does not make a JSON number a string.
    'counts["a"] + 1 == 2': {
        "postgresql": "(counts->>'a')::numeric + 1 = 2",
        "mysql": "(counts->>'$.a') + 0 + 1 = 2",
        "sqlite": "(json_extract(counts, '$.a')) + 0 + 1 = 2",
        "duckdb": "(counts->>'a')::DOUBLE + 1 = 2",
        "bigquery": "CAST(JSON_VALUE(counts, '$.a') AS FLOAT64) + 1 = 2",
        "spark": "(get_json_object(counts, '$.a')) + 0 + 1 = 2",
        "opensearch": "(counts.a) + 1 = 2",
    },
    # String operands: string(), a string-returning method, JSON strings.
    'string(age) + "a" == "1a"': {
        "postgresql": "CAST(age AS TEXT) || 'a' = '1a'",
        "mysql": "CONCAT(CAST(age AS CHAR), 'a') = '1a'",
        "sqlite": "CAST(age AS TEXT) || 'a' = '1a'",
        "duckdb": "CAST(age AS VARCHAR) || 'a' = '1a'",
        "bigquery": "CAST(age AS STRING) || 'a' = '1a'",
        "spark": "concat(CAST(age AS STRING), 'a') = '1a'",
        "opensearch": "CONCAT(CAST(age AS STRING), 'a') = '1a'",
    },
    'name.lowerAscii() + name == "x"': {
        "postgresql": "LOWER(name) || name = 'x'",
        "mysql": "CONCAT(LOWER(name), name) = 'x'",
        "sqlite": "LOWER(name) || name = 'x'",
        "duckdb": "LOWER(name) || name = 'x'",
        "bigquery": "LOWER(name) || name = 'x'",
        "spark": "concat(LOWER(name), name) = 'x'",
        "opensearch": "CONCAT(LOWER(name), name) = 'x'",
    },
    'name + page.title == "x"': {
        "postgresql": "name || (page->>'title') = 'x'",
        "mysql": "CONCAT(name, page->>'$.title') = 'x'",
        "sqlite": "name || json_extract(page, '$.title') = 'x'",
        "duckdb": "name || (page->>'title') = 'x'",
        "bigquery": "name || JSON_VALUE(page, '$.title') = 'x'",
        "spark": "concat(name, get_json_object(page, '$.title')) = 'x'",
        "opensearch": "CONCAT(name, page.title) = 'x'",
    },
    'page.title + name == "x"': {
        "postgresql": "page->>'title' || name = 'x'",
        "mysql": "CONCAT(page->>'$.title', name) = 'x'",
        "sqlite": "json_extract(page, '$.title') || name = 'x'",
        "duckdb": "(page->>'title') || name = 'x'",
        "bigquery": "JSON_VALUE(page, '$.title') || name = 'x'",
        "spark": "concat(get_json_object(page, '$.title'), name) = 'x'",
        "opensearch": "CONCAT(page.title, name) = 'x'",
    },
    'name + doc.labels[0] == "x"': {
        "postgresql": "name || (CASE WHEN jsonb_typeof(doc->'labels') = 'array' THEN doc->'labels'->>0 END) = 'x'",
        "mysql": "CONCAT(name, CASE WHEN JSON_TYPE(doc->'$.labels') = 'ARRAY' THEN doc->>'$.labels[0]' END) = 'x'",
        "sqlite": "name || json_extract(doc, '$.labels[0]') = 'x'",
        "duckdb": "name || (doc->'labels'->>0) = 'x'",
        "bigquery": "name || JSON_VALUE(doc, '$.labels[0]') = 'x'",
        "spark": "concat(name, get_json_object(doc, '$.labels[0]')) = 'x'",
        "opensearch": "list indexing is not supported in OpenSearch SQL",
    },
}

_REFUSALS = {
    _DURATION_REFUSED,
    "the length of a string in characters is not supported in OpenSearch SQL",
    "list indexing is not supported in OpenSearch SQL",
}


@pytest.mark.parametrize(
    ("cel", "dialect"),
    [(cel, dialect) for cel, by_dialect in _CASES.items() for dialect in by_dialect],
)
def test_plus_operand_types(cel: str, dialect: str) -> None:
    want = _CASES[cel][dialect]
    options = {"dialect": _DIALECTS[dialect](), "json_variables": _JSON_VARIABLES}
    if want in _REFUSALS:
        with pytest.raises(UnsupportedDialectFeatureError, match=want):
            convert(cel, **options)
        return
    assert convert(cel, **options) == want


def test_parameterized_accessor_plus_int_postgres() -> None:
    result = convert_parameterized(
        'timestamp("2024-01-01T00:00:00Z").getHours() + 1 == 1', dialect=PostgresDialect()
    )
    assert result.sql == "EXTRACT(HOUR FROM CAST($1 AS TIMESTAMP WITH TIME ZONE)) + $2 = $3"
    assert result.parameters == ["2024-01-01T00:00:00Z", 1, 1]


def test_parameterized_json_string_concat_mysql() -> None:
    result = convert_parameterized(
        'name + page.title == "x"', dialect=MySQLDialect(), json_variables={"page": "string"}
    )
    assert result.sql == "CONCAT(name, page->>'$.title') = ?"
    assert result.parameters == ["x"]


# ---- An index into a list of strings is a string ----
# The other operand is a bare identifier, so no literal decides it.

_INDEX_SCHEMAS = {
    "t": Schema(
        [
            FieldSchema(name="name"),
            FieldSchema(name="age", type="int"),
            FieldSchema(
                name="string_list", type="list<string>", repeated=True, element_type="string"
            ),
            FieldSchema(name="scores", type="list<int>", repeated=True, element_type="int"),
        ]
    )
}

_INDEX_CASES: dict[str, dict[str, str]] = {
    'name.split(",")[0] + name == "x"': {
        'postgresql': "(regexp_split_to_array(name, '***=' || ','))[1] || name = 'x'",
        'mysql': 'REFUSED: split() is not supported in MySQL',
        'sqlite': 'REFUSED: split not supported by SQLite dialect',
        'duckdb': "STRING_SPLIT(name, ',')[1] || name = 'x'",
        'bigquery': "SPLIT(name, ',')[SAFE_OFFSET(0)] || name = 'x'",
        'spark': "concat(get(split(name, ','), 0), name) = 'x'",
        'opensearch': 'REFUSED: list indexing is not supported in OpenSearch SQL',
    },
    'string_list.map(x, x + "a")[0] + name == "x"': {
        'postgresql': "(ARRAY(SELECT x || 'a' FROM UNNEST(string_list) AS x))[1] || name = 'x'",
        'mysql': "CONCAT(JSON_UNQUOTE(JSON_EXTRACT((SELECT JSON_ARRAYAGG(CONCAT(x.value, 'a')) FROM JSON_TABLE(string_list, '$[*]' COLUMNS(value TEXT PATH '$')) AS x), '$[0]')), name) = 'x'",
        'sqlite': "json_extract((SELECT json_group_array(x.value || 'a') FROM json_each(string_list) AS x), '$[0]') || name = 'x'",
        'duckdb': "ARRAY(SELECT x || 'a' FROM UNNEST(string_list) AS _t(x))[1] || name = 'x'",
        'bigquery': "ARRAY(SELECT x || 'a' FROM UNNEST(string_list) AS x)[SAFE_OFFSET(0)] || name = 'x'",
        'spark': "concat(get(transform(string_list, x -> concat(x, 'a')), 0), name) = 'x'",
        'opensearch': 'REFUSED: list indexing is not supported in OpenSearch SQL',
    },
    'string_list.map(x, x)[0] + name == "x"': {
        'postgresql': "(ARRAY(SELECT x FROM UNNEST(string_list) AS x))[1] || name = 'x'",
        'mysql': "CONCAT(JSON_UNQUOTE(JSON_EXTRACT((SELECT JSON_ARRAYAGG(x.value) FROM JSON_TABLE(string_list, '$[*]' COLUMNS(value TEXT PATH '$')) AS x), '$[0]')), name) = 'x'",
        'sqlite': "json_extract((SELECT json_group_array(x.value) FROM json_each(string_list) AS x), '$[0]') || name = 'x'",
        'duckdb': "ARRAY(SELECT x FROM UNNEST(string_list) AS _t(x))[1] || name = 'x'",
        'bigquery': "ARRAY(SELECT x FROM UNNEST(string_list) AS x)[SAFE_OFFSET(0)] || name = 'x'",
        'spark': "concat(get(transform(string_list, x -> x), 0), name) = 'x'",
        'opensearch': 'REFUSED: list indexing is not supported in OpenSearch SQL',
    },
    'string_list.filter(x, x != "")[0] + name == "x"': {
        'postgresql': "(ARRAY(SELECT x FROM UNNEST(string_list) AS x WHERE x IS DISTINCT FROM ''))[1] || name = 'x'",
        'mysql': "CONCAT(JSON_UNQUOTE(JSON_EXTRACT((SELECT JSON_ARRAYAGG(x.value) FROM JSON_TABLE(string_list, '$[*]' COLUMNS(value TEXT PATH '$')) AS x WHERE NOT (x.value <=> '')), '$[0]')), name) = 'x'",
        'sqlite': "json_extract((SELECT json_group_array(x.value) FROM json_each(string_list) AS x WHERE x.value IS NOT ''), '$[0]') || name = 'x'",
        'duckdb': "ARRAY(SELECT x FROM UNNEST(string_list) AS _t(x) WHERE x IS DISTINCT FROM '')[1] || name = 'x'",
        'bigquery': "ARRAY(SELECT x FROM UNNEST(string_list) AS x WHERE x IS DISTINCT FROM '')[SAFE_OFFSET(0)] || name = 'x'",
        'spark': "concat(get(filter(string_list, x -> NOT (x <=> '')), 0), name) = 'x'",
        'opensearch': 'REFUSED: list indexing is not supported in OpenSearch SQL',
    },
    'string_list[0] + name == "x"': {
        'postgresql': "string_list[1] || name = 'x'",
        'mysql': "CONCAT(string_list->>'$[0]', name) = 'x'",
        'sqlite': "json_extract(string_list, '$[0]') || name = 'x'",
        'duckdb': "string_list[1] || name = 'x'",
        'bigquery': "string_list[SAFE_OFFSET(0)] || name = 'x'",
        'spark': "concat(get(string_list, 0), name) = 'x'",
        'opensearch': 'REFUSED: list indexing is not supported in OpenSearch SQL',
    },
    'doc.labels[0] + name == "x"': {
        'postgresql': "CASE WHEN jsonb_typeof(doc->'labels') = 'array' THEN doc->'labels'->>0 END || name = 'x'",
        'mysql': "CONCAT(CASE WHEN JSON_TYPE(doc->'$.labels') = 'ARRAY' THEN doc->>'$.labels[0]' END, name) = 'x'",
        'sqlite': "json_extract(doc, '$.labels[0]') || name = 'x'",
        'duckdb': "(doc->'labels'->>0) || name = 'x'",
        'bigquery': "JSON_VALUE(doc, '$.labels[0]') || name = 'x'",
        'spark': "concat(get_json_object(doc, '$.labels[0]'), name) = 'x'",
        'opensearch': 'REFUSED: list indexing is not supported in OpenSearch SQL',
    },
    'scores[0] + age == 1': {
        'postgresql': 'scores[1] + age = 1',
        'mysql': "JSON_EXTRACT(scores, '$[0]') + age = 1",
        'sqlite': "json_extract(scores, '$[0]') + age = 1",
        'duckdb': 'scores[1] + age = 1',
        'bigquery': 'scores[SAFE_OFFSET(0)] + age = 1',
        'spark': 'get(scores, 0) + age = 1',
        'opensearch': 'REFUSED: list indexing is not supported in OpenSearch SQL',
    },
    'scores.map(x, x * 2)[0] + age == 1': {
        'postgresql': '(ARRAY(SELECT x * 2 FROM UNNEST(scores) AS x))[1] + age = 1',
        'mysql': "JSON_EXTRACT((SELECT JSON_ARRAYAGG(x.value * 2) FROM JSON_TABLE(scores, '$[*]' COLUMNS(value TEXT PATH '$')) AS x), '$[0]') + age = 1",
        'sqlite': "json_extract((SELECT json_group_array(x.value * 2) FROM json_each(scores) AS x), '$[0]') + age = 1",
        'duckdb': 'ARRAY(SELECT x * 2 FROM UNNEST(scores) AS _t(x))[1] + age = 1',
        'bigquery': 'ARRAY(SELECT x * 2 FROM UNNEST(scores) AS x)[SAFE_OFFSET(0)] + age = 1',
        'spark': 'get(transform(scores, x -> x * 2), 0) + age = 1',
        'opensearch': 'REFUSED: list indexing is not supported in OpenSearch SQL',
    },
}


@pytest.mark.parametrize(
    ("cel", "dialect"),
    [(cel, dialect) for cel, by_dialect in _INDEX_CASES.items() for dialect in by_dialect],
)
def test_index_of_string_list_is_string_operand(cel: str, dialect: str) -> None:
    want = _INDEX_CASES[cel][dialect]
    options = {
        "dialect": _DIALECTS[dialect](),
        "schemas": _INDEX_SCHEMAS,
        "json_variables": {"doc": "list<string>"},
    }
    if want.startswith("REFUSED: "):
        with pytest.raises(UnsupportedDialectFeatureError, match=re.escape(want[len("REFUSED: "):])):
            convert(cel, **options)
        return
    assert convert(cel, **options) == want
