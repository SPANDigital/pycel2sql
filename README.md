# pycel2sql

[![CI](https://github.com/SPANDigital/pycel2sql/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/SPANDigital/pycel2sql/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/pycel2sql)](https://pypi.org/project/pycel2sql/)
[![Python](https://img.shields.io/pypi/pyversions/pycel2sql)](https://pypi.org/project/pycel2sql/)
[![License: MIT](https://img.shields.io/pypi/l/pycel2sql)](https://github.com/SPANDigital/pycel2sql/blob/main/LICENSE)

[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![MySQL](https://img.shields.io/badge/MySQL-4479A1?logo=mysql&logoColor=white)](https://www.mysql.com/)
[![SQLite](https://img.shields.io/badge/SQLite-003B57?logo=sqlite&logoColor=white)](https://www.sqlite.org/)
[![DuckDB](https://img.shields.io/badge/DuckDB-FFF000?logo=duckdb&logoColor=black)](https://duckdb.org/)
[![BigQuery](https://img.shields.io/badge/BigQuery-669DF6?logo=googlebigquery&logoColor=white)](https://cloud.google.com/bigquery)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![OpenSearch](https://img.shields.io/badge/OpenSearch-005EB8?logo=opensearch&logoColor=white)](https://opensearch.org/)

Convert [CEL (Common Expression Language)](https://cel.dev/) expressions to SQL WHERE clauses.

pycel2sql is a Python port of [cel2sql](https://github.com/SPANDigital/cel2sql), the original Go library. See [The cel2sql family](#the-cel2sql-family) for the other implementations.

## Installation

```bash
pip install pycel2sql
```

Requires Python 3.12+.

## Quick Start

```python
from pycel2sql import convert

# Default dialect is PostgreSQL
sql = convert('name == "alice" && age > 30')
# => name = 'alice' AND age > 30

sql = convert('status == "active" || tags.size() > 0')
# => status = 'active' OR ARRAY_LENGTH(tags, 1) > 0
```

## Dialects

Seven SQL dialects are supported:

```python
from pycel2sql import convert
from pycel2sql.dialect import get_dialect

# Using get_dialect() factory
sql = convert('name == "alice"', dialect=get_dialect("postgresql"))
sql = convert('name == "alice"', dialect=get_dialect("mysql"))
sql = convert('name == "alice"', dialect=get_dialect("sqlite"))
sql = convert('name == "alice"', dialect=get_dialect("duckdb"))
sql = convert('name == "alice"', dialect=get_dialect("bigquery"))
sql = convert('name == "alice"', dialect=get_dialect("spark"))
sql = convert('name == "alice"', dialect=get_dialect("opensearch"))

# Or instantiate directly
from pycel2sql import (
    PostgresDialect, MySQLDialect, SQLiteDialect, DuckDBDialect,
    BigQueryDialect, SparkDialect, OpenSearchDialect,
)

sql = convert('name == "alice"', dialect=MySQLDialect())
```

## Parameterized Queries

Use `convert_parameterized()` to produce parameterized SQL with bind placeholders:

```python
from pycel2sql import convert_parameterized, MySQLDialect

result = convert_parameterized('name == "alice" && age > 30')
# result.sql => 'name = $1 AND age > $2'  (PostgreSQL default)
# result.parameters => ['alice', 30]

result = convert_parameterized('name == "alice"', dialect=MySQLDialect())
# result.sql => 'name = ?'
# result.parameters => ['alice']
```

Placeholder styles per dialect:

| Dialect       | Placeholder        |
|---------------|--------------------|
| PostgreSQL    | `$1`, `$2`, ...    |
| DuckDB        | `$1`, `$2`, ...    |
| BigQuery      | `@p1`, `@p2`, ...  |
| MySQL         | `?` (positional)   |
| SQLite        | `?` (positional)   |
| Apache Spark  | `?` (positional)   |
| OpenSearch    | `?` (positional)   |

### What is bound and what is inlined

`convert_parameterized()` binds the string, number and bytes literals of the CEL expression (a bytes literal as the bytes it denotes: `b"\xc3\xab"` binds `b'\xc3\xab'`). A few arguments must be literals in the generated SQL and are always inlined, by `convert()` and `convert_parameterized()` alike:

- the pattern of `matches()` when it is a string literal (a pattern from a column or another expression is written as that expression)
- the prefix or suffix of `startsWith()` / `endsWith()` (written as a `LIKE` pattern)
- the format string of `format()`
- the value of `duration()` and the unit of `interval()`
- `true`, `false` and `null`

Everything that is inlined is written through the dialect's string-literal writer, which escapes it for that database:

| Dialect                    | `'`  | `\`  | Notes                                             |
|----------------------------|------|------|---------------------------------------------------|
| PostgreSQL, SQLite, DuckDB | `''` | `\`  | backslash is an ordinary character                |
| MySQL                      | `''` | `\\` | assumes `NO_BACKSLASH_ESCAPES` is off (default)   |
| BigQuery                   | `\'` | `\\` | newline and carriage return become `\n` and `\r`  |
| Apache Spark               | `\'` | `\\` | assumes `spark.sql.parser.escapedStringLiterals` is off (default) |
| OpenSearch                 | `''` | `\\` |                                                   |

PostgreSQL output assumes `standard_conforming_strings` is on (the default since 9.1). If your MySQL or Spark session changes the settings named above, a backslash in an inlined literal is read differently, so prefer `convert_parameterized()` and keep patterns and format strings free of backslashes.

## Conversion Options

### `json_variables`

Declare CEL variable names that correspond to flat JSONB columns. Field access via dot notation or bracket notation emits dialect-specific JSON extraction:

```python
from pycel2sql import convert

# PostgreSQL: dot and bracket notation both produce ->> operators
sql = convert("context.host == 'a'", json_variables={"context"})
# => context->>'host' = 'a'

sql = convert('context["host"] == "a"', json_variables={"context"})
# => context->>'host' = 'a'

# Nested paths: intermediate keys use ->, final key uses ->>
sql = convert("tags.corpus.section == 'x'", json_variables={"tags"})
# => tags->'corpus'->>'section' = 'x'
# MySQL:  tags->>'$.corpus.section' = 'x'
# DuckDB: (tags->'corpus'->>'section') = 'x'
```

Give `json_variables` as a mapping from each name to the CEL type of the variable's values (for `map<string, V>`, `V`) when the values are not strings. A number type (`"int"`, `"uint"`, `"double"`) makes each value a number in SQL, wherever it appears; a list type (`"list<string>"`) makes `size()` count the list's elements. A set of names, as above, leaves every value text.

```python
jv = {"counts": "int", "doc": "list<string>", "page": "string"}

convert("counts.views + 1 > 10", json_variables=jv)
# => (counts->>'views')::numeric + 1 > 10
# MySQL:    (counts->>'$.views') + 0 + 1 > 10
# SQLite:   (json_extract(counts, '$.views')) + 0 + 1 > 10
# DuckDB:   (counts->>'views')::DOUBLE + 1 > 10
# BigQuery: CAST(JSON_VALUE(counts, '$.views') AS FLOAT64) + 1 > 10

convert("size(doc.labels) == 2", json_variables=jv)
# => jsonb_array_length(doc->'labels') = 2

convert('doc.labels.exists(l, l == "x")', json_variables=jv)
# => EXISTS (SELECT 1 FROM jsonb_array_elements_text(doc->'labels') AS l WHERE l = 'x')
```

`json_variables` takes precedence over schema-declared JSON. Comprehension iter vars shadow `json_variables` (collisions are not treated as JSON inside the comprehension body).

### `column_aliases`

Map CEL identifier names to SQL column names. Useful when database columns use prefixed names while user-facing CEL expressions use clean names:

```python
sql = convert("name == 'a'", column_aliases={"name": "usr_name"})
# => usr_name = 'a'
```

The alias is validated against the dialect's identifier rules. The original CEL name remains the schema key — alias is output-only.

### `variables`

The names of the variables your CEL environment declares, whether the expression uses them or not. On PostgreSQL an iteration variable over a JSON list that has the name of one of them, of a JSON variable, of a schema table or column, or of an enclosing iteration variable, names its column too, so that it cannot read the outer name:

```python
convert('doc.labels.exists(age, age == "x")', json_variables={"doc": "list<string>"}, variables=["age"])
# => EXISTS (SELECT 1 FROM jsonb_array_elements_text(doc->'labels') AS age(age) WHERE age = 'x')
```

Names are compared without regard to ASCII case, as PostgreSQL folds unquoted names: `labels.exists(AGE, AGE == "x")` is `AS AGE(AGE)` beside a variable `age`, and an inner `x` beside an outer iteration variable `X` is `AS x(x)`. CEL scoping stays case-sensitive, and the SQL keeps the CEL spelling.

Without the option, only the names the expression itself uses count: the variables it reads outside a comprehension of that name, the columns it reads of a schema table (`people.age`), and the enclosing iteration variables; never every field of the schemas or every JSON variable you pass, so the SQL depends only on the expression and the schemas it reads (conformance SPEC.md, "Environments", "Variable names"). Up to 0.27.0 every schema table, column and JSON variable counted, and names were compared case-sensitively.

### `param_start_index`

Shift the placeholder counter for `convert_parameterized()` when embedding the generated fragment into a larger pre-parameterized query:

```python
result = convert_parameterized(
    "name == 'a' && age > 30",
    param_start_index=5,
)
# result.sql => 'name = $5 AND age > $6'
# result.parameters => ['a', 30]
```

Values less than 1 are clamped to 1. For positional-`?` dialects (MySQL, SQLite, Apache Spark, OpenSearch) the placeholder text is unchanged but the parameter ordering is preserved.

### `format()` per-dialect mapping

CEL's `string.format(args)` dispatches to dialect-specific SQL:

| Dialect       | Output                  |
|---------------|-------------------------|
| PostgreSQL    | `FORMAT('...', ...)`    |
| BigQuery      | `FORMAT('...', ...)`    |
| SQLite        | `printf('...', ...)`    |
| DuckDB        | `printf('...', ...)`    |
| Apache Spark  | `format_string('...', ...)` |
| MySQL         | raises `UnsupportedDialectFeatureError` |
| OpenSearch    | raises `UnsupportedDialectFeatureError` |

## JSON Fields

Provide schemas to enable JSON field detection:

```python
from pycel2sql import convert, PostgresDialect
from pycel2sql.schema import Schema, FieldSchema

schemas = {
    "usr": Schema([FieldSchema("metadata", is_jsonb=True)])
}

sql = convert(
    'usr.metadata.role == "admin"',
    dialect=PostgresDialect(),
    schemas=schemas,
)
# => usr.metadata->>'role' = 'admin'
```

## Schema Validation

Enable strict validation to catch typos and references to nonexistent fields:

```python
from pycel2sql import convert, InvalidSchemaError
from pycel2sql.schema import Schema, FieldSchema

schemas = {
    "usr": Schema([
        FieldSchema("name"),
        FieldSchema("age", type="integer"),
        FieldSchema("metadata", is_jsonb=True),
    ])
}

# Valid field — works normally
sql = convert('usr.name == "alice"', schemas=schemas, validate_schema=True)

# Unknown field — raises InvalidSchemaError
convert('usr.email == "test"', schemas=schemas, validate_schema=True)
# => InvalidSchemaError: field not found in schema
```

`FieldSchema.type` is the declared SQL type, or `None` (the default) where the schema does not say. A text-family type (`text`, `varchar`, ...) makes `+` a string concatenation, so a column with no declared type is not a string operand, a repeated one says nothing of its elements, and one named `created_at`, `updated_at`, `timestamp` or `ts` is a timestamp by its name, as a column no schema declares. Up to 0.27.0 the default was `"text"`, which made every column declared without a type, the introspected ones among them, a string: declare `type="text"` to keep that.

Validation scope:
- **Validates**: `table.field` references — table must exist in `schemas`, field must exist in that table's `Schema`
- **Skips**: Nested JSON paths beyond the first field (e.g., `usr.metadata.settings.theme` validates `metadata` exists, not `settings`)
- **Skips**: Comprehension variables (`t` in `tags.all(t, t > 0)`)
- **Skips**: Bare identifiers without a table prefix (`age > 10`)

Works with all three public API functions: `convert()`, `convert_parameterized()`, and `analyze()`.

## Schema Introspection

Auto-discover table schemas from a live database connection instead of building `Schema` objects manually:

```python
from pycel2sql import convert, introspect
from pycel2sql.dialect.postgres import PostgresDialect
import psycopg

conn = psycopg.connect("postgresql://localhost/mydb")

# Introspect specific tables — detects JSON, JSONB, and array columns
schemas = introspect("postgresql", conn, table_names=["users", "orders"])

sql = convert(
    'users.metadata.role == "admin"',
    dialect=PostgresDialect(),
    schemas=schemas,
)
# => users.metadata->>'role' = 'admin'
```

Per-dialect functions are also available:

```python
from pycel2sql.introspect import introspect_postgres, introspect_sqlite

# PostgreSQL — detects JSONB, JSON, and ARRAY columns
schemas = introspect_postgres(conn, table_names=["users"], schema_name="public")

# SQLite — explicit json_columns since SQLite has no JSON type
schemas = introspect_sqlite(
    conn,
    table_names=["events"],
    json_columns={"events": ["payload", "tags"]},
)
```

All five JDBC-style dialects are supported: `introspect_postgres`, `introspect_duckdb`, `introspect_bigquery`, `introspect_mysql`, `introspect_sqlite`. Apache Spark introspection is not provided — construct `Schema` directly. OpenSearch schemas are built from index mappings (see [OpenSearch](#opensearch)).

## OpenSearch

`OpenSearchDialect` writes SQL for the OpenSearch SQL plugin (`POST _plugins/_sql`). OpenSearch is a search engine, not a relational database, so the dialect differs from the others:

The SQL is what the plugin's current engine runs (never its legacy fallback), as the conformance suite settled against OpenSearch 3.5.0:

- Object fields are addressed by dot path (`p.dims.width`), and so are fields of a `flat_object` (JSON) field.
- `NOT` is a `must_not` query there, which selects documents whose field is missing, so `!` is pushed down to the leaves: `!(a && b)` is `NOT a OR NOT b` (parenthesized under `AND`), a comparison takes the inverse operator (`!(x > 1)` is `x <= 1`), except that a column's `x = v` and `NOT x = v` are each other's negation: `x != v` is `NOT x = v` wherever it is and `!(x in [a, b])` is `NOT x = a AND NOT x = b`, which select a document without `x`, as CEL's `null != v` is true (a JSON value keeps `x != v`); in a `?:` condition, which runs as a script, `x == v` is `x IS NOT NULL AND x = v`; `IS NULL`/`IS NOT NULL` swap, `!s.startsWith("a")` is `LOCATE('a', s) != 1`. Any other operand of `!` raises `UnsupportedDialectFeatureError`.
- Booleans: a boolean column used as a condition is `column = true` and its negation `column = false`; `x == true` is `x = true` and `x != true` is `NOT x = true` (no `IS TRUE`). Any other condition compared with `true` or `false` is `(e) = true`, `(e) != false` and so on, with the inverse operator under `!`.
- A `?:` whose branches are an integer literal and something else writes the literal `CAST(100 AS LONG)`, as the branches of a `CASE` must have one type and an int column is a `LONG`. A time plus or minus an interval is `CAST(DATE_ADD(fixed_time, INTERVAL 1 HOUR) AS TIME)`. `!` of `exists()` over a list column raises, as a NULL list and an empty one both have no values.
- A boolean literal that is a condition (the whole condition, or an operand of `&&`, `||` or `!`), and membership in or `exists()`, `exists_one()` or `all()` over an empty list literal, is `1 = 0` for false and `1 = 1` for true: the plugin drops a literal condition, so `WHERE false` selects every row. A literal compared with a value stays as it is (`adult = true`).
- Only `exists()` is translated, without a subquery: over a list of scalars (a multi-valued field) one comparison of the element with a constant is that comparison on the field, `tags.exists(t, t == "a")` → `tags = 'a'`; over a list literal it is the `OR` of the predicate for each element, `[1, 2].exists(x, x == age)` → `(1 = age OR 2 = age)`; over a `nested` field (or a JSON list of objects) one comparison of a field of the element with a constant, `p.variants.exists(v, v.sku == "A")` → `nested(p.variants.sku, p.variants) = 'A'`. Everything else, `all()`, `exists_one()`, `map()` and `filter()` raise. Such an `exists()` over a field is a query, with no value in the script a `?:` or a comparison runs as, so it raises there too: `tags.exists(t, t == "a") ? 1 : 0`, `tags.exists(t, t == "a") == true` (over a list literal it is allowed).
- `matches()` is `(x REGEXP '[\\s\\S]*(?:pattern)[\\s\\S]*') = 1`, as `REGEXP` matches the whole string; `startsWith`/`endsWith` are `LOCATE(p, s) = 1` and `LOCATE(REVERSE(q), REVERSE(s)) = 1`, as `LIKE` ignores case.
- `x in [...]` works only with a list literal: `x IN ('a', 'b')`.
- Unary minus of anything but a number literal is `0 - x`; a date plus or minus an interval is `DATE_ADD`/`DATE_SUB`; a non-literal `SUBSTRING` position is `CAST(x AS INT)`.
- A JSON null is not indexed, and a missing list has no values as an empty one has none, so these raise `UnsupportedDialectFeatureError` too: `==` or `in` of a field of a JSON value anywhere but the top of the condition (under `!`, in a `?:` condition), its `!=`, and `!` of `exists()` over a list read from a JSON key. `!(page.title in [])` for a `json_variables` value is `page.title IS NOT NULL`.
- These raise `UnsupportedDialectFeatureError`: `size()` of a string (`LENGTH` counts bytes) and so `lastIndexOf()`, `has()` on a field of a JSON or map value (a JSON null is not indexed), `size()` of a list, list indexing and concatenation, membership in a field, `split()`, `join()`, `format()`, bytes literals, and a time zone argument to a timestamp accessor.
- Identifiers are never quoted: a field name must be a bare identifier and not on OpenSearch's list of reserved words in conformance SPEC.md (`match`, `score`, ...).

`pycel2sql.introspect.opensearch` builds a `Schema` from an index mapping (the response of `GET /<index>/_mapping`), with only the standard library:

```python
from pycel2sql import convert, OpenSearchDialect
from pycel2sql.introspect.opensearch import introspect_opensearch, schema_from_mapping

# From the "mappings" object of an index, as JSON text or a dict
schemas = {"p": schema_from_mapping(mapping_json)}

# Or fetched over HTTP (urllib), keyed by index name
schemas = introspect_opensearch(
    "https://localhost:9200", table_names=["products"], username="admin", password="...",
)
schemas = {"p": schemas["products"]}

sql = convert(
    'p.dims.width > 10.0 && p.variants.exists(v, v.sku == "A")',
    dialect=OpenSearchDialect(),
    schemas=schemas,
)
# => p.dims.width > 10.0 AND EXISTS (SELECT * FROM p.variants AS v WHERE v.sku = 'A')
```

Scalar field types become CEL type names in `FieldSchema.type` (`keyword`/`text` -> `string`, `long` -> `int`, `double` -> `double`, `boolean` -> `bool`, `binary` -> `bytes`, `date` -> `timestamp`, others `dyn`); an `object` field has its sub-fields in `FieldSchema.schema`, and a `nested` field is a repeated field whose `schema` describes one nested document. `schemas_from_mapping_response()` takes the whole `_mapping` response and `introspect("opensearch", base_url, table_names=[...])` dispatches to the loader. Errors raise `IntrospectionError`.

## Supported CEL Features

- **Comparisons**: `==`, `!=`, `<`, `<=`, `>`, `>=`
- **Logic**: `&&`, `||`, `!`
- **Arithmetic**: `+`, `-`, `*`, `/`, `%`
- **String functions**: `contains()`, `startsWith()`, `endsWith()`, `matches()`, `size()`, `split()` (not on MySQL or SQLite), `join()` (not on MySQL or SQLite)
- **Type casting**: `int()`, `uint()`, `double()`, `string()`, `bool()`, `bytes()`, `timestamp()`, `duration()`
- **Collections**: `in` operator, list literals, list concatenation (`+`), `size()`, index access
- **Timestamps & durations**: arithmetic, and the ten accessors `getFullYear()`, `getMonth()`, `getDate()`, `getDayOfMonth()`, `getDayOfWeek()`, `getDayOfYear()`, `getHours()`, `getMinutes()`, `getSeconds()`, `getMilliseconds()`, each optionally with a time zone name (see [Timestamp accessors](#timestamp-accessors))
- **Macros**: `exists()`, `all()`, `exists_one()`, `map()`, `filter()`
- **Ternary**: conditional expressions
- **JSON**: field access, `has()` existence checks, nested paths
- **Regex**: `matches()` with RE2 syntax; the pattern can be a literal or any string expression, such as a column (see [Regular expressions](#regular-expressions))
- **Structs**: struct construction

### Where the dialect or the operand's type changes the SQL

pycel2sql parses CEL but does not type-check it. It knows an operand's type only from the expression itself (a literal, a comparison, `&&` / `||` / `!`, `in`, a function such as `startsWith()` or `has()` whose result is boolean) or from a schema field whose `type` says so (`FieldSchema("adult", type="boolean")`). A bare identifier with no schema is not recognised and gets the plain form.

| CEL | Dialect | SQL |
|---|---|---|
| `salary == 50000.50`, `x < 1.0e7`, `x * 10000000000000000.0`, `x > 0.00001` (double literals) | all | `salary = 50000.5`, `x < 10000000.0`, `x * 1e16`, `x > 1e-5`: a double literal is written with the shortest digits that read back as the same double, however the CEL source spells it. Zero and magnitudes from 1e-4 up to, not including, 1e15 are written with a point and at least one digit after it (`0.0`, `-0.0`, `2.0`, `0.0001`, `999999999999999.0`); every other magnitude in exponent form with a lower-case `e`, no `+` and no leading zeros (`1e15`, `-1.5e16`, `9.999e-5`, `5e-324`, `1.7976931348623157e308`). A very large or very small literal written with a point is an exact decimal on DuckDB and MySQL, where a product of such literals can overflow or round to zero; in exponent form it is a double. A literal beyond the double range (`1e400`) is copied as written. `convert_parameterized()` binds the double itself. Up to 0.11.0 every double literal was copied as written. |
| `int(true)`, `int(age > 18)`, `int(adult)` with a boolean schema field | PostgreSQL | `CAST(TRUE AS INTEGER)`: PostgreSQL cannot cast boolean to `BIGINT`. Other operands keep `CAST(x AS BIGINT)`. |
| `string(true)` | MySQL, SQLite | `CASE WHEN TRUE THEN 'true' ELSE 'false' END`: there is no boolean type, and a cast gives `'1'`. |
| `string(adult)`, `string(age > 18)` | MySQL, SQLite | `CASE WHEN adult THEN 'true' WHEN NOT adult THEN 'false' END`: anything but a literal can be NULL, and NULL must stay NULL, as it does with the cast on the other dialects. A compound operand is negated in parentheses, `NOT (age > 18)`. |
| `size(name)`, `"abc".size()` | MySQL | `CHAR_LENGTH(name)`: `LENGTH` counts bytes there. A bytes value (`b"..."`, `bytes(x)`, a schema field typed `bytes`/`blob`/`binary`) keeps `LENGTH`. |
| `size(data)` with a bytes schema field, `size(b"...")` | DuckDB | `octet_length(data)`: DuckDB has no `LENGTH` for `BLOB`. The other dialects use `LENGTH`, which counts bytes for a binary value. |
| `size(b"\xc3\xab")` | all | The literal is the bytes it denotes, C3 AB, and nothing else gives it a type, so it is written as a binary value: PostgreSQL `LENGTH('\xc3ab'::bytea)`, MySQL and SQLite `LENGTH(X'c3ab')`, DuckDB `octet_length('\xC3\xAB'::BLOB)`, BigQuery `LENGTH(b"\303\253")`, Spark `LENGTH(X'C3AB')`. |
| `data == b"test"` | PostgreSQL, DuckDB | `data = '\x74657374'` (DuckDB `'\x74\x65\x73\x74'`): beside a comparison the other operand gives the literal its type, so it is written untyped. Two bytes literals compared with each other are both typed. |
| `ts.getHours("Asia/Tokyo")` and every other accessor given a time zone | MySQL | `EXTRACT(HOUR FROM CONVERT_TZ(ts, '+00:00', 'Asia/Tokyo'))`. The column is taken to hold UTC. A zone name needs the server's time zone tables; without them `CONVERT_TZ` returns `NULL`. |
| the same | SQLite | Raises `UnsupportedDialectFeatureError`: SQLite has no time zone data. Without the argument the accessor converts as before. |
| the same | PostgreSQL, DuckDB, BigQuery, Spark | `EXTRACT(HOUR FROM ts AT TIME ZONE 'Asia/Tokyo')` |
| `[1] + [2]`, `tags + string_list` (list literals, list columns, `split()`/`map()`/`filter()`) | PostgreSQL, DuckDB, BigQuery, Spark | `ARRAY[1] \|\| ARRAY[2]`, `tags \|\| string_list` |
| the same | MySQL | `JSON_MERGE_PRESERVE(JSON_ARRAY(1), JSON_ARRAY(2))`: lists are JSON arrays, `CONCAT` would give the text `[1][2]`, and `\|\|` is logical OR. |
| `x in [1, 2]`, `"a" in tags` | MySQL | `JSON_OVERLAPS(JSON_ARRAY(x), JSON_ARRAY(1, 2))` (MySQL 8.0.17 or later) |
| `page.title in ["a", "b"]`, `page.title in tags`, `page.title in doc.labels` (a JSON value in a list) | MySQL | `page->>'$.title' MEMBER OF(JSON_ARRAY('a', 'b'))`: NULL for a missing key, as the comparison is, so that `!(page.title in [...])` does not select the row either. `JSON_ARRAY(NULL)` is `[null]`, which `JSON_OVERLAPS` finds in no list of strings, so up to 0.13.0 the negation selected every row without the key. A column keeps `JSON_OVERLAPS`. |
| `x in []`, `[].exists(x, ...)`, `[].exists_one(x, ...)`, `[].all(x, ...)`, and the same over `[].map(...)` or `[].filter(...)` (the empty list) | all | The constant it is, written as the literal: `FALSE` (`TRUE` for `all()`), `!(x in [])` is `NOT FALSE`; on OpenSearch, as a condition, `1 = 0` and `1 = 1`. A JSON value that may be missing is not a constant away from the top of the condition (see below). PostgreSQL cannot type an empty `ARRAY[]` ("cannot determine type of empty array"), and MySQL's `JSON_TABLE` over `JSON_ARRAY()` fails on a case-sensitive column ("Illegal mix of collations"); up to 0.13.0 these were written as membership in or a subquery over the empty list. |
| `"x" in doc.labels` where `doc` is a `json_variables` entry or a schema JSON field | all | The list inside the JSON value is extracted as JSON, not as text: PostgreSQL `jsonb_array_elements_text(doc->'labels')`, MySQL `doc->'$.labels'`, DuckDB `json_each(doc->'labels')`, BigQuery `JSON_VALUE_ARRAY(JSON_QUERY(doc, '$.labels'))`. |
| `age > 30 && page.title == "x"`, `"x" == page.title` (a one-step JSON access) | DuckDB | `age > 30 AND (page->>'title') = 'x'`, `'x' = (page->>'title')`: before 2.0 DuckDB gives `->>` lower precedence than whatever stands to its left. The access stays bare only as the left operand of a comparison (or `LIKE`) that is the whole condition or the whole of a parenthesized group: `page->>'title' = 'x'`, `NOT (page->>'title' = 'x')`. The condition of a comprehension's subquery counts as a whole condition: `... AS _t(v) WHERE v->>'color' = 'red'`, `WHERE NOT (v->>'color' = 'red')` (up to 0.9.0 these were parenthesized; both forms give the same rows). As the left operand of `= ANY` (`page.title in ["a"]`) it is parenthesized even then. As an operand of `\|\|` or arithmetic it is always parenthesized, and as a function argument never. |
| `l.exists(x, ...)` over a list held in JSON (`doc.labels` on a `json_variables` entry, a schema JSON column such as `t.tags`, or a path in one) | all | The elements are taken as text: PostgreSQL `jsonb_array_elements_text(doc->'labels') AS x`, MySQL `JSON_TABLE(doc->>'$.labels', ...) AS x`, SQLite `json_each(json_extract(doc, '$.labels')) AS x`, DuckDB `UNNEST(CAST(doc->'labels' AS VARCHAR[])) AS _t(x)`, BigQuery `UNNEST(JSON_VALUE_ARRAY(JSON_QUERY(doc, '$.labels'))) AS x`, Spark `exists(from_json(..., 'ARRAY<STRING>'), x -> ...)`. `size()` of such a list (a `json_variables` value typed `list<...>`, or a schema JSON column declared `repeated`) counts its elements: `jsonb_array_length(doc->'labels')`, with no `COALESCE`: an empty JSON array has length 0, and up to 0.14.0 `COALESCE(..., 0)` made a missing list 0, so that `size(doc.labels) == 0` selected every row without labels. |
| any comprehension | MySQL, SQLite | The list's rows are bound by alias and the element is their value column: `FROM JSON_TABLE(string_list, '$[*]' COLUMNS(value TEXT PATH '$')) AS x WHERE x.value = 'a'`, `FROM json_each(string_list) AS x WHERE x.value = 'a'`. |
| `l.map(x, x + "!").exists(y, ...)`, `l.filter(...).all(...)` | MySQL | The mapped or filtered elements are a derived table, `(SELECT CONCAT(x.value, '!') AS value FROM JSON_TABLE(l, ...) AS x) AS y`: a subquery in the argument of `JSON_TABLE` does not see the row's columns. |
| `has(obj.a.b)`, `has(t.meta.a.b)` (a path of two or more keys in JSON) | all but OpenSearch | The path itself is tested, so a key whose value is JSON null is present: `jsonb_extract_path(obj, 'a', 'b') IS NOT NULL` (a `json` column: `t.meta->'a'->'b' IS NOT NULL`), `JSON_CONTAINS_PATH(obj, 'one', '$.a.b')`, `json_type(obj, '$.a.b') IS NOT NULL`, `json_exists(obj, '$.a.b')`, BigQuery `JSON_QUERY(obj, '$.a.b') IS NOT NULL` (a `JSON` column, whose `JSON_QUERY` gives JSON `null` for a JSON null), Spark ``map_contains_key(from_json(obj, 'STRUCT<`a`: MAP<STRING, STRING>>').`a`, 'b')`` (up to 0.35.0 `array_contains(json_object_keys(get_json_object(obj, '$.a')), 'b')`, true where `a` is a string holding object text). A single key is `JSON_QUERY(obj, '$.k') IS NOT NULL` and `array_contains(json_object_keys(obj), 'k')` (conformance SPEC.md, "has() on BigQuery and Spark"); up to 0.19.0 BigQuery and Spark wrote `JSON_VALUE(...) IS NOT NULL` / `get_json_object(...) IS NOT NULL`, which miss a JSON null. |
| `double(x)` | MySQL | `CAST(x AS DOUBLE)`. Up to 0.19.0 it was `CAST(x AS DECIMAL)`, `DECIMAL(10, 0)`, which rounds: `double("1.5")` was 2. |
| `tags.join(",")` | MySQL | Raises `UnsupportedDialectFeatureError`: MySQL has no function that joins the elements of a JSON array. Up to 0.19.0 it was `JSON_UNQUOTE(tags)`, the JSON text of the list whatever the delimiter. |
| `name.split(".")` | Spark | Spark's `split` takes a Java regular expression, so a literal delimiter gets a backslash before each of `\^$.\|?*+()[]{}`: `split(name, '\\.')`, bound as `\.`; a delimiter that is not a literal raises `UnsupportedDialectFeatureError` (conformance SPEC.md, "Splitting a string"). Up to 0.19.0 the delimiter was passed as it was, and `.` split at every character. |
| `timestamp("2024-03-08T15:25:07.123Z")` (a literal with a fraction of a second) | MySQL, SQLite | MySQL `CAST(s AS DATETIME(6))`, and on SQLite, outside a comparison (the operand of an accessor, say), `strftime('%Y-%m-%d %H:%M:%f', s)` (1 to 3 digits; 4 to 6 raise `UnsupportedDialectFeatureError`, as SQLite keeps milliseconds only). Trailing zeros do not count, and a whole second keeps `CAST(s AS DATETIME)` / `datetime(s)`. A `timestamp(x)` that is not a literal is `CAST(x AS DATETIME(6))` on MySQL (up to 0.21.0 `CAST(x AS DATETIME)`, which rounds a fraction in `x`) and `datetime(x)` on SQLite outside a comparison (conformance SPEC.md, "Timestamp literals"). Up to 0.19.0 every literal took the whole-second form, which rounds (MySQL) or drops (SQLite) the fraction. On SQLite arithmetic on such a literal outside a comparison keeps the fraction: `timestamp("2024-03-08T15:25:07.500Z") + duration("1s")` is `strftime('%Y-%m-%d %H:%M:%f', strftime('%Y-%m-%d %H:%M:%f', '2024-03-08T15:25:07.500Z'), '+1 seconds')`, as is arithmetic on any timestamp (row "`updated_at + duration(\"1h\")`" below). In a comparison of two timestamps SQLite takes the form of the next row. |
| `created_at == timestamp("2024-03-08T15:25:07.123Z")`, `updated_at < created_at`, `created_at - duration("1h") < timestamp(...)` (a comparison of two timestamps) | SQLite | Each side is its `julianday()`: a column `julianday(created_at)`, a literal `julianday('2024-03-08T15:25:07.123Z')` as written, `timestamp(s)` of any other string `julianday(s)` (up to 0.20.0 `julianday(datetime(s))`, which dropped the fraction of `s`), a timestamp plus or minus durations `julianday(created_at, '-1 hours')` (one modifier per duration, `julianday(x, m1, m2)` for a chain); bound, the literal is `julianday(?)`. SQLite holds a timestamp as text, and text compares as time only when both sides have as many fraction digits (`'...07.1'` is less than `'...07.100'`); `datetime(x, m)` also drops the fraction. `julianday()` is exact to the millisecond (conformance SPEC.md, "Timestamp comparisons on SQLite"). `!=` and `==` below the top keep their null-safe forms, `julianday(a) IS NOT julianday(b)`. A literal with 4 to 6 fraction digits still raises `UnsupportedDialectFeatureError`. Up to 0.20.0 the text of the two sides was compared, `created_at = strftime('%Y-%m-%d %H:%M:%f', '...')` and `datetime(created_at, '-1 hours') <= datetime('...')`, so a value stored with fewer or more fraction digits than the literal compared wrongly. |
| `updated_at + duration("100ms")` (a duration under a second) | MySQL, SQLite | MySQL `updated_at + INTERVAL 100000 MICROSECOND`: MySQL has no `MILLISECOND` unit, and `INTERVAL 100 MILLISECOND` was a syntax error up to 0.20.0. SQLite writes the seconds in the fewest digits, `'+0.1 seconds'`, `'+1.5 seconds'`, a modifier of `julianday()` in a comparison (conformance SPEC.md, "Durations"). Outside a comparison, arithmetic by such a duration is `strftime('%Y-%m-%d %H:%M:%f', updated_at, '+0.1 seconds')`, as `datetime()` adds the fraction and drops it: up to 0.20.0 it was `datetime(updated_at, '+0.1 seconds')`, and `(updated_at + duration("100ms")).getMilliseconds()` gave the milliseconds of `updated_at`. |
| `[10, 20, 30][i]` (an index that is not an integer literal) | SQLite | `json_extract(json_array(10, 20, 30), '$[' \|\| (i) \|\| ']')`: `\|\|` binds more tightly than every other operator, and up to 0.19.0 `'$[' \|\| i + 1 \|\| ']'` failed ("bad JSON path"). |
| `!("a" in t.meta.labels)`, `!t.meta.labels.exists(l, ...)`, `t.meta.labels.all(l, ...)`, `!(page.title in doc.labels)`, `!(page.title in [])` (a list, or a value, read from a JSON key, which may be missing) | all but OpenSearch | A missing key is an error in CEL, and the row must not be selected. A condition at the top (nothing but `&&` and `\|\|` between it and the top of the `WHERE`, or of a comprehension's `WHERE`) keeps its plain form, where FALSE and NULL select the same rows; elsewhere (under `!`, in a `?:` condition, as a value) membership and `exists()` are guarded so that they are NULL there: `NOT (CASE WHEN t.meta->'labels' IS NOT NULL THEN 'a' = ANY(...) END)`, with `page->>'title' IS NOT NULL AND` first for a JSON value; `all()` is guarded everywhere; `x in []` is `CASE WHEN page->>'title' IS NOT NULL THEN FALSE END`. MySQL's `JSON_OVERLAPS`/`MEMBER OF` are already NULL and are not guarded (conformance SPEC.md, "Missing keys and JSON null"). Inside the guard, membership is `COALESCE(<form>, FALSE)` on PostgreSQL, BigQuery and Spark, where `= ANY`, `IN UNNEST` and `array_contains` are NULL for a list that holds a JSON null and not the value, as CEL's is false. Up to 0.14.0 the negations selected rows without the key; up to 0.18.0 Spark's membership was not guarded and none took the `COALESCE`. |
| `!t.items.exists(i, i.qty > 5)`, `t.items.all(i, i.qty < 10)` (a list of objects, the predicate reading a field of the element) | all but OpenSearch | `exists()` away from the top is `TRUE IN (SELECT (i->>'qty')::numeric > 5 FROM jsonb_array_elements(t.items) AS i)` and `all()` everywhere `FALSE NOT IN (SELECT ...)`: SQL's `IN` is NULL where no element decides and one lacks the field, as CEL fails there; `NOT EXISTS (... WHERE NOT (p))` counted such an element as true. On MySQL, which turns these into a semijoin that loses the correlation to `JSON_TABLE` and selects nothing (8.0, 8.4), the form is `(... ) = TRUE` except in three places: `FALSE NOT IN (...)` at the top, `NOT (TRUE IN (...))` where that `NOT` is at the top, and inside the `CASE` of a guarded list. So `!(!t.items.exists(...))` is `NOT (NOT ((TRUE IN (...)) = TRUE))`; `NOT NOT (TRUE IN (...))` selects nothing there. Up to 0.15.0 the rule counted the `NOT`s above the form instead, which wrote it bare in other places, with the same rows. |
| `c ? a : b` | all | `CASE c WHEN TRUE THEN a WHEN FALSE THEN b END`, with `c` a condition below the top: NULL where `c` is (CEL fails where its condition does), where `CASE WHEN c THEN a ELSE b END` took `b`, so `(adult ? "y" : "n") == "n"` selected a row whose `adult` is NULL (conformance SPEC.md, "Conditionals"). Up to 0.15.0 the form was `CASE WHEN c THEN a ELSE b END`. |
| `size(t.meta.labels)`, `t.meta.a.b.size()` (a `dyn` value under a JSON column, or a value of a `json_variables` entry whose values are lists or `dyn`) | all but OpenSearch | The length of the JSON array, read as membership reads it: PostgreSQL `jsonb_array_length(t.meta->'labels')` (`json_array_length` for a `json` column), MySQL `JSON_LENGTH(t.meta->'$.labels')`, SQLite `json_array_length(json_extract(t.meta, '$.labels'))`, DuckDB `json_array_length(t.meta->'labels')`, BigQuery `ARRAY_LENGTH(JSON_QUERY_ARRAY(JSON_QUERY(t.meta, '$.labels')))`, Spark `size(from_json(get_json_object(t.meta, '$.labels'), 'ARRAY<STRING>'))`; NULL for a missing list. A `dyn` value under `size()` is taken to be a list (conformance SPEC.md, "JSON lists"). Up to 0.15.0 it was the length of the value's JSON text. |
| `!(t.meta.brand == "Acme")`, `t.meta.brand != "Acme"`, `!(v.color in ["red"])` (a field of a JSON column or of a JSON list element: CEL type `dyn`, which may be JSON null) | all but OpenSearch | `null == "Acme"` is false in CEL and `null != "Acme"` true, where SQL gives NULL. `==` and `in` away from the top, and `!=` everywhere, test for JSON null first: `CASE WHEN jsonb_typeof(t.meta->'brand') = 'null' THEN FALSE ELSE t.meta->>'brand' = 'Acme' END` (`THEN TRUE` for `!=`); MySQL `JSON_TYPE(t.meta->'$.brand') = 'NULL'`, SQLite `json_type(t.meta, '$.brand') = 'null'`, DuckDB `json_type(t.meta->'brand') = 'NULL'`, BigQuery `JSON_TYPE(JSON_QUERY(...)) = 'null'`, Spark `is_variant_null(variant_get(parse_json(t.meta), '$.brand'))`. On PostgreSQL a column declared `json` (not `is_jsonb`) uses `json_typeof`, which does not take `jsonb`: declare a `jsonb` column `is_jsonb`. A value of a `json_variables` entry is not tested (its type is the declared value type). |
| `name != "a"`, `age != 20`, `t.name != "a"`, `!(name == "a")`, `name == "a" ? 1 : 2`, `!(name in ["a", "b"])`, `l.all(x, x != "a")` (a column, whose NULL is CEL's null, or an element of a list of scalars, compared with a literal, a parameter or another such value) | all | CEL's `null != "a"` is true, `null == "a"` false and `null in ["a"]` false, where SQL's operators give NULL. `!=` is null-safe wherever it is: `name IS DISTINCT FROM 'a'` (PostgreSQL, DuckDB, BigQuery), `NOT (name <=> 'a')` (MySQL, Spark), `name IS NOT 'a'` (SQLite), `NOT name = 'a'` (OpenSearch). `==` keeps `name = 'a'` at the top of the condition (and of a comprehension's `WHERE`), where FALSE and NULL select the same rows, and is `name IS NOT DISTINCT FROM 'a'` / `name <=> 'a'` / `name IS 'a'` below it (under `!`, in a `?:` condition, as a value); `in` a literal list below the top is `CASE WHEN name IS NULL THEN FALSE ELSE <membership> END` (MySQL's `JSON_OVERLAPS` is already false). An identifier that no schema declares, a non-JSON `table.field` and a comprehension's element over a list of scalars count as columns; any other operand (`size(name)`, a JSON value) keeps the plain operators (conformance SPEC.md, "NULL columns"). Up to 0.18.0 every comparison was plain, so `name != "a"` did not select a row whose `name` is NULL. |
| `size(string_list)`, `string_list.all(...)`, `!string_list.exists(...)`, `!("a" in string_list)` (a column declared repeated and not JSON) | all but BigQuery and OpenSearch | A NULL list is CEL's null, on which every operation fails. `size()` has no `COALESCE`: PostgreSQL `CARDINALITY(string_list)`, MySQL `JSON_LENGTH`, SQLite `json_array_length`, DuckDB `array_length`, Spark `array_size` (`size()` is -1 for a NULL array without ANSI mode; up to 0.22.0 it was `size`). `size()` of `map()` or `filter()` of a list column is guarded, `CASE WHEN string_list IS NOT NULL THEN COALESCE(...) END`, since the subquery over a NULL list is an empty list (up to 0.22.0 it was unguarded, 0 for a NULL list). `all()` is `CASE WHEN string_list IS NOT NULL THEN NOT EXISTS (...) END` everywhere but Spark (whose `forall()` is NULL for a NULL array), `exists()` and `exists_one()` are guarded so away from the top, and membership away from the top on SQLite and DuckDB, whose forms are false for a NULL list. BigQuery stores no NULL array and is never guarded; on OpenSearch `!` of `exists()` over a list column raises (conformance SPEC.md, "NULL list columns"). Up to 0.18.0 `size()` was `COALESCE(ARRAY_LENGTH(string_list, 1), 0)` (0 for a NULL list) and nothing was guarded. |
| `(page.title == "home") != true`, `!(t.items.exists(...) == false)`, `name.startsWith("a") != true` (a condition that is not a column, compared with `true` or `false`) | all | `(e) != TRUE` and `(e) != FALSE` wherever they are, and `(e) = TRUE`, `(e) = FALSE` below the top; at the top `==` keeps `e IS TRUE`. `IS` gives a value where `e` is NULL, which is where CEL fails. A boolean column keeps `IS [NOT] TRUE/FALSE`, right for its NULL (conformance SPEC.md, "Comparisons with true and false"). Up to 0.18.0 every such comparison was `e IS [NOT] TRUE/FALSE`. |
| `t.items.exists_one(i, i.qty > 5)` (a list of objects, the predicate reading a field of the element) | all but OpenSearch | `(SELECT CASE WHEN COUNT(*) = COUNT(p) THEN COUNT(CASE WHEN p THEN 1 END) = 1 END FROM jsonb_array_elements(t.items) AS i)`: NULL unless the predicate is non-NULL on every element, as CEL fails if it fails on any; the predicate is written, and its parameters bound, twice. Over a list read from a JSON key, `exists_one()` is guarded away from the top as `exists()` is. On Spark it is `CASE WHEN forall(L, i -> (p) IS NOT NULL) THEN size(filter(L, i -> p)) = 1 END`. Up to 0.18.0 it was `(SELECT COUNT(*) ... WHERE p) = 1`, which passed over an element without the field. |
| `time("08:30:00")`, `fixed_time + interval(1, HOUR)` | all | `CAST('08:30:00' AS TIME)` (SQLite `TIME('08:30:00')`): `TIME('...')` does not parse on PostgreSQL or DuckDB, and BigQuery's `TIME()` takes no string. A time plus or minus an interval is `TIME_ADD`/`TIME_SUB` on BigQuery. Spark's `TIME` needs Spark 4.1 or later. Up to 0.18.0 it was `TIME('08:30:00')`, and BigQuery used `TIMESTAMP_ADD`. |
| `name.split(",")` | PostgreSQL | `regexp_split_to_array(name, '***=' \|\| ',')`: the `***=` director makes the delimiter a literal string, and `"".split(",")` is `[""]` and `name.split("")` the characters of `name`, as in CEL, where `STRING_TO_ARRAY` gave `{}` and `{name}`. The delimiter is concatenated, so it is bound as a parameter as before. Up to 0.18.0 it was `STRING_TO_ARRAY(name, ',')`. |
| `"x" + page.title` | PostgreSQL | `'x' \|\| (page->>'title')`: `\|\|` and `->>` have the same precedence, left to right. |
| `name.startsWith(p)`, `name.endsWith(p)` where `p` is not a literal | all | The value's `\`, `%` and `_` are escaped in SQL: `name LIKE REPLACE(REPLACE(REPLACE(p, '\', '\\'), '%', '\%'), '_', '\_') \|\| '%' ESCAPE ...` (MySQL `CONCAT(..., '%')`). |
| `name.indexOf("o")`, `name.lastIndexOf("o")` | SQLite, BigQuery | `INSTR(name, 'o')`, `STRPOS(name, 'o')`: neither has `POSITION(x IN y)`. |
| `name.reverse()`, `name.lastIndexOf(...)` | SQLite | Raises `UnsupportedDialectFeatureError`: SQLite has no `REVERSE`. |
| `name.indexOf("o", 3)` | all | The position in `SUBSTRING(name, 4)`, the literal offset folded in. A literal negative offset raises `InvalidArgumentsError`, as it is an error in CEL; up to 0.9.0 it converted (to `SUBSTRING(name, 0)`). An offset at or past the end gives -1. |
| `name.lastIndexOf("o", 3)` | all but SQLite | The last match that starts at or before the offset: the search is over the prefix where a match starting at the offset would end, and an offset at or past the end gives -1: `CASE WHEN LENGTH(name) > 3 AND POSITION(REVERSE('o') IN REVERSE(SUBSTRING(name, 1, 3 + LENGTH('o')))) > 0 THEN LENGTH(SUBSTRING(...)) - POSITION(...) - LENGTH('o') + 1 ELSE -1 END`. A literal negative offset raises `InvalidArgumentsError`, as it is an error in CEL. Up to 0.8.0 the offset was ignored, and a negative one converted. |
| `name.substring(size(name) - 2, size(name))`, `name.charAt(i)`, `name.indexOf("o", i)` (a bound that is not an integer literal) | PostgreSQL | Each such bound of `SUBSTRING` is `CAST(x AS INTEGER)`: `SUBSTRING(name, CAST(LENGTH(name) - 2 AS INTEGER) + 1, CAST(LENGTH(name) AS INTEGER) - CAST(LENGTH(name) - 2 AS INTEGER))`. PostgreSQL's `SUBSTRING` takes only `integer`, and a CEL int is `bigint` (a `BIGINT` column, or an int parameter sent as `int8`), which fails ("function substring(text, bigint, bigint) does not exist"). A value beyond the range of `integer` fails. The other dialects write a start that is not a literal in parentheses where it is subtracted, `LENGTH(name) - (LENGTH(name) - 2)`, and a literal start as a number, `LENGTH(name) - 1`. |
| `t.items.exists(i, has(i.sku.code))`, `t.items.exists(i, i.sku.code == "A1")` where `items` is a JSON array column whose `FieldSchema.element_type` is `"json"` or `"jsonb"` | PostgreSQL, MySQL, SQLite, DuckDB, BigQuery | Each element is a JSON value, and a field of the iteration variable is read from it as from a JSON column: PostgreSQL `jsonb_array_elements(t.items) AS i WHERE jsonb_extract_path(i, 'sku', 'code') IS NOT NULL` (`json_array_elements` and `i->'sku'->'code'` on a `json` column), MySQL `JSON_TABLE(t.items, '$[*]' COLUMNS(value JSON PATH '$')) AS i WHERE JSON_CONTAINS_PATH(i.value, 'one', '$.sku.code')`, SQLite `json_type(i.value, '$.sku.code') IS NOT NULL`, DuckDB `UNNEST(CAST(t.items AS JSON[])) AS _t(i) WHERE json_exists(i, '$.sku.code')`, BigQuery `UNNEST(JSON_QUERY_ARRAY(t.items))`. The same holds for a list whose type says nothing of its elements, a `dyn` list under a JSON column (`t.meta.variants.exists(v, v.color == "red")`) or a list under a `json_variables` entry, as soon as the comprehension reads a field of the iteration variable (`v.color`, `v["color"]`, `has(v.sku)`): PostgreSQL `jsonb_array_elements(t.meta->'variants') AS v WHERE v->>'color' = 'red'`, MySQL `JSON_TABLE(t.meta->>'$.variants', '$[*]' COLUMNS(value JSON PATH '$')) AS v WHERE v.value->>'$.color' = 'red'`, Spark `get_json_object(v, '$.color')`; up to 0.9.0 its elements were text and `v.color` a column path. Elements of any other array (text, or no `element_type`, and no field read) are taken as text, as above. Up to 0.8.0 `i.sku.code` was written as a column path, which no engine accepts. |
| `t.items.exists(i, i.qty > 5)`, `t.items.exists(i, i.qty * 1.5 > 14.5)`, `t.meta.qty * 1.5 > 5` (a field of an element of a JSON list of objects, or of a JSON column) | all | The field is a JSON value of type `dyn` read as text, and it is written as a number when it is compared with a number, is an operand of `+`/`-` with one, or is an operand of `*`, `/` or unary minus: PostgreSQL `(i->>'qty')::numeric > 5`, MySQL `(i.value->>'$.qty') + 0 > 5`, SQLite `(json_extract(i.value, '$.qty')) + 0 > 5`, DuckDB `(i->>'qty')::DOUBLE > 5`, BigQuery `CAST(JSON_VALUE(i, '$.qty') AS FLOAT64) > 5`, Spark `(get_json_object(i, '$.qty')) + 0 > 5`. As an operand of `*`, `/` or unary minus the number is parenthesized on every dialect, `((i->>'qty')::numeric) * 1.5`, as is a `json_variables` number (`((counts->>'views')::numeric) * 2`). Compared with a string, or with another JSON value, the field stays text. Up to 0.10.0 an element's field was never cast (`i->>'qty' > 5`, an error on PostgreSQL and DuckDB), a JSON column's field was cast only when compared with a numeric literal (BigQuery `CAST((JSON_VALUE(...)) AS FLOAT64)`), and a `json_variables` number under `*` was parenthesized only on MySQL, SQLite and Spark. |
| `"x" in t.meta.a.b` where `t.meta` is a `json` (not `jsonb`) column | PostgreSQL | `'x' = ANY(ARRAY(SELECT json_array_elements_text(t.meta->'a'->'b')))`: the functions follow the column. Up to 0.8.0 `jsonb_array_elements_text` was used, which does not take `json`. |
| `[1] + [2]`, `tags + string_list` | SQLite | Raises `UnsupportedDialectFeatureError`: a list is JSON text, and SQLite has no function that joins two JSON arrays (`\|\|` gives `[1][2]`, which is not JSON). Up to 0.7.0, `a \|\| b` was emitted. |
| `name.split(" ").size()`, `size(name.split(" ", 2))` | PostgreSQL, DuckDB, BigQuery, Spark | `CARDINALITY(regexp_split_to_array(name, '***=' \|\| ' '))`, DuckDB `array_length(STRING_SPLIT(name, ' '))`, BigQuery `ARRAY_LENGTH(SPLIT(name, ' '))`, Spark `size(split(name, ' '))`, with no `COALESCE`: the split of a NULL string is NULL, and so is its length, as CEL fails on `null.split()` (conformance SPEC.md, "Splitting a string"). On PostgreSQL `CARDINALITY` is 0 for an empty array, where `ARRAY_LENGTH(a, 1)` is NULL. Up to 0.16.0 `COALESCE(..., 0)` made it 0, so that `email.split("@").size() == 0` selected a row whose email is NULL. The length of a native array column has no `COALESCE` either (see below). |
| `t.arr.size()`, `size(string_list)` (a native array) | BigQuery | `ARRAY_LENGTH(string_list)`: a BigQuery table cannot hold a NULL array ("When you write a NULL array to a table, it's converted to an empty array", GoogleSQL data types). Up to 0.16.0 it was `COALESCE(ARRAY_LENGTH(string_list), 0)`. |
| `interval(1, MONTH)` | DuckDB, SQLite | DuckDB `INTERVAL 1 MONTH` for a non-negative integer literal; a negative literal, an expression or a bound parameter keeps `INTERVAL (n) MONTH`, as DuckDB requires. SQLite `'+'\|\|1\|\|' months'`; any other quantity (a negative literal, an expression, a bound parameter) is `(-2)\|\|' days'`, `(age - 19)\|\|' days'`, `(?)\|\|' days'`, as `'+'\|\|-2\|\|' days'` is `'+-2 days'`, which SQLite rejects, and `\|\|` binds more tightly than `-`. Up to 0.17.0 they were `'+'\|\|n\|\|' days'`, NULL for a negative or computed quantity. Up to 0.16.0 they were `INTERVAL (1) MONTH` and `'+' \|\| 1 \|\| ' months'`. |
| `name.split(",")` | MySQL | Raises `UnsupportedDialectFeatureError`: MySQL has no function that splits a string into an array. (Up to 0.6.0, `JSON_ARRAY(name)` was emitted, which ignores the delimiter.) So do `split(d, 0)` and `split(d, 1)`, which split nothing (up to 0.17.0 they converted), as on SQLite and OpenSearch. |
| `name.split(" ", 2)`, `name.split(" ", 0)`, `name.split(" ", -2)` | PostgreSQL, DuckDB, BigQuery, Spark | At most `n` pieces, the last holding the rest of the string (conformance SPEC.md, "Splitting a string"): PostgreSQL `CASE WHEN CARDINALITY(regexp_split_to_array(name, '***=' \|\| ' ')) > 2 THEN (regexp_split_to_array(name, '***=' \|\| ' '))[1:1] \|\| ARRAY_TO_STRING((regexp_split_to_array(name, '***=' \|\| ' '))[2:], ' ') ELSE regexp_split_to_array(name, '***=' \|\| ' ') END`, the same shape on DuckDB and BigQuery (`ARRAY_SLICE`), Spark `split(name, ' ', 2)`. A limit of 0 is `CASE WHEN name IS NOT NULL THEN ARRAY[]::text[] END` and 1 `CASE WHEN name IS NOT NULL THEN ARRAY[name] END` (NULL for a NULL string, as CEL fails on `null.split()`); every negative limit is no limit. The `CASE` is parenthesized when indexed. The limit must be an integer literal and is never bound; any other limit raises `UnsupportedOperationError`. Up to 0.17.0 a limit of 2 or more took the first `n` pieces of the whole split (`"run test now".split(" ", 2)[1]` was `test`), 0 and 1 were the bare list, a limit below -1 raised `UnsupportedOperationError` and a non-literal limit `InvalidArgumentsError`. |
| `birthday + interval(-2, DAY)`, `fixed_time - interval(1, HOUR)`, `scheduled_at + duration("1h")` | SQLite | `date(birthday, (-2)\|\|' days')` for a date, `time(x, m)` for a time and `datetime(x, m)` for a datetime; subtraction negates the modifier, `'-'\|\|1\|\|' hours'` or `-(q)\|\|' days'` (conformance SPEC.md, "Intervals"). Up to 0.17.0 every value took `datetime()` (so a time became `'2000-01-01 07:30:00'`, which sorts before every time) and subtraction was `REPLACE(m, '+', '-')`, `'--2 days'` for a negative quantity. |
| `string_list.exists(x, x == "a")`, `l.all(...)`, `l.exists_one(...)`, `l.map(...)`, `l.filter(...)` | Spark | A higher-order function: `exists(string_list, x -> x = 'a')`, `forall(L, x -> p)`, `array_size(filter(L, x -> p)) = 1`, `transform(L, x -> e)`, `filter(L, x -> p)`; a list held in JSON is `from_json(..., 'ARRAY<STRING>')`. `exists()` and `forall()` are NULL for a NULL array and take no list guard; away from the top the predicate of `exists()` is null-safe, and so is that of `forall()` and of every lambda inside one, for the element of any enclosing comprehension: `NOT exists(string_list, x -> x <=> 'a')` (up to 0.22.0 only with a literal, parameter or column); `!=` is `NOT (x <=> e)` in any lambda. Beside an operand that CEL may reject the comparison is NULL where it fails, `CASE WHEN F(e) THEN x <=> e END`, with `F(e)` none for a literal, parameter, column, row-typed field or element, `c IS NOT NULL` (or `CASE c WHEN TRUE THEN F(a) WHEN FALSE THEN F(b) END`) for a conditional, and `e IS NOT NULL` otherwise: `CASE WHEN concat(t.name, '!') IS NOT NULL THEN x <=> concat(t.name, '!') END` (up to 0.23.1 `x <=> e` alone, which selected rows where CEL fails); `exists_one()` takes no list guard (up to 0.22.0 it did, away from the top); `size()` of `map()`/`filter()` is `array_size(...)` with no `COALESCE` (conformance SPEC.md, "Comprehensions on Spark"). Up to 0.21.0 each was a subquery over `EXPLODE`, which does not run on Spark. |
| `created_at + duration("1ns")`, `created_at + duration("1500us")` (a duration finer than the dialect keeps) | all; SQLite | A duration that is not a whole number of microseconds raises `UnsupportedDialectFeatureError` on every dialect, and on SQLite, which computes to the millisecond, one that is not a whole number of milliseconds (conformance SPEC.md, "Durations finer than a dialect keeps"). Up to 0.21.0 they converted, to `INTERVAL 1 NANOSECOND` and `'+0.0015 seconds'`, which add nothing or the wrong amount. |
| `(updated_at + duration("1h")).getMilliseconds()` (timestamp arithmetic outside a comparison) | SQLite | `strftime('%Y-%m-%d %H:%M:%f', updated_at, '+1 hours')`, whatever the value and the modifier, one call per move: `strftime(..., strftime(..., updated_at, '+1 hours'), '+0.1 seconds')` (conformance SPEC.md, "Outside a comparison on SQLite"). Up to 0.21.0 it was `datetime(updated_at, '+1 hours')`, which drops the fraction the column holds, and a literal with a fraction took `replace(strftime(...), '.000', '')` for some modifiers. |
| `timestamp(updated_at)` (`timestamp()` of a timestamp) | all | `updated_at` alone, and `julianday(updated_at)` in a SQLite comparison, where `timestamp(created_at + duration("1s"))` is `julianday(created_at, '+1 seconds')` (conformance SPEC.md, "Timestamp literals"). Up to 0.21.0 it was a cast, `CAST(updated_at AS DATETIME)` on MySQL, which rounds the fraction. |
| `timestamp(1704067200)`, `timestamp(age * 60)` (`timestamp()` of an int) | all | Seconds after the Unix epoch: PostgreSQL and DuckDB `to_timestamp(n)`, MySQL `TIMESTAMP '1970-01-01 00:00:00' + INTERVAL n SECOND` (up to 0.23.1 `FROM_UNIXTIME(n)`, which depends on the session `time_zone` and is NULL for a negative `n`), OpenSearch `FROM_UNIXTIME(n)`, SQLite `datetime(n, 'unixepoch')` (`julianday(n, 'unixepoch')` in a comparison), BigQuery `TIMESTAMP_SECONDS(n)`, Spark `CAST(n AS TIMESTAMP)`. An int is an int or uint literal, `int(x)`, a column declared with an integer type, a value of a `map<string,int>` JSON variable (cast to the integer type, `TIMESTAMP_SECONDS(CAST(JSON_VALUE(m, '$.k') AS INT64))`), or arithmetic of those (conformance SPEC.md, "Timestamps from numbers"). Up to 0.22.0 it was the cast for a string, which fails or is NULL on every engine but Spark. `FROM_UNIXTIME` is NULL for a negative `n`. |
| `duration("10s") > duration("9s")`, `updated_at - created_at > duration("2904h")` (a duration outside timestamp arithmetic) | MySQL, SQLite, OpenSearch | Raises `UnsupportedDialectFeatureError`: MySQL has no interval value, SQLite compared the modifiers as text, OpenSearch compares an interval of microseconds wrongly and has no `-` of two timestamps. PostgreSQL, DuckDB, BigQuery and Spark compare intervals: `updated_at - created_at > INTERVAL 2904 HOUR` (BigQuery up to 0.22.0 `TIMESTAMP_SUB(updated_at, created_at)`, which BigQuery rejects). A duration alone, `duration("10s")`, is still written (conformance SPEC.md, "Durations outside timestamp arithmetic"). A duration in `in`, `duration("1h") in [duration("60m")]`, raises too (up to 0.23.1 it converted). |
| `created_at - (duration("1h") + duration("1m"))`, `created_at + (age > 30 ? duration("1h") : duration("2h"))` (a timestamp moved by a computed duration) | all | A sum or difference moves the timestamp by each duration in turn with its own sign: `created_at - INTERVAL 1 HOUR - INTERVAL 1 MINUTE`, BigQuery `TIMESTAMP_SUB(TIMESTAMP_SUB(created_at, INTERVAL 1 HOUR), INTERVAL 1 MINUTE)`, OpenSearch nested `DATE_SUB`, SQLite `julianday(created_at, '-1 hours', '-1 minutes')`. A conditional is an interval, `created_at + (CASE ... END)` (BigQuery the `TIMESTAMP + INTERVAL` operator), and raises `UnsupportedDialectFeatureError` on MySQL (conformance SPEC.md, "A timestamp moved by a computed duration"). Up to 0.23.1 the sum was one parenthesised operand, a syntax error on MySQL and invalid on SQLite, BigQuery and OpenSearch, and BigQuery wrote `TIMESTAMP_ADD(x, (CASE ... END))`. |
| `age / 7`, `(age - 40) % 7`, `age / (age - 30)`, `m.k / 2` (int `/` and `%`) | all | Integer division truncates toward zero: `/` on PostgreSQL, SQLite and OpenSearch, `DIV` on MySQL, `//` on DuckDB, `DIV(a, b)` on BigQuery, `div` on Spark; `%` is `MOD(a, b)`, `a % b` on OpenSearch, whose `MOD()` has the sign of the divisor. A literal `0` divisor raises `InvalidArgumentsError`; any other divisor that is not an int literal is `NULLIF(d, 0)`. A value of a `map<string,int>` JSON variable is cast to the integer type in either operand, `CAST(m->>'k' AS BIGINT) / 2`. Division of doubles keeps `/` (conformance SPEC.md, "Integer division"). Up to 0.23.1 every dialect wrote `/`, a fraction on MySQL, DuckDB, BigQuery and Spark. |
| `size(product.notes.filter(n, ...))`, `size(name.split(" ").filter(...))`, `size(a + b)` | all but OpenSearch | `size()` of `map()`/`filter()` is guarded `CASE WHEN L IS NOT NULL THEN ... END` for any list that may be NULL: a list column, a repeated JSON column, a JSON key, a split; the last three on BigQuery too. `size(a + b)` has no `COALESCE`: `CARDINALITY(string_list \|\| tags)` (conformance SPEC.md, "NULL list columns"). Up to 0.23.1 a repeated JSON column and a split took no guard, and `size(a + b)` turned two NULL lists into 0. |
| `created_at + interval(1, HOUR)` (a timestamp plus or minus `interval()`) | BigQuery | `created_at + INTERVAL 1 HOUR`, the operator; `duration()` keeps `TIMESTAMP_ADD(created_at, INTERVAL 1 HOUR)` (conformance SPEC.md, "Intervals"). Up to 0.22.0 `interval()` took `TIMESTAMP_ADD` too. |
| `(scheduled_at + interval(-2, DAY)).getMonth()` | all | The accessor's value is written without CEL's parentheses, `EXTRACT(MONTH FROM scheduled_at + INTERVAL '-2 DAY')`, as nothing outside binds to it there; with a time zone argument they stay, as `AT TIME ZONE` binds more tightly than `+`. |
| `labels[0] == "x"`, `ranks[0] > 2`, `"z" in labels` (a `dyn` JSON variable, `json_variables={"labels": "dyn"}`) | all but OpenSearch | A `dyn` variable that holds a list is read as a list under a key is: `'z' = ANY(ARRAY(SELECT jsonb_array_elements_text(labels)))`, `EXISTS (SELECT 1 FROM json_each(labels) WHERE value = 'z')`, `'z' IN UNNEST(JSON_VALUE_ARRAY(labels))`. An index into a list whose type says nothing of its elements is taken as the value it is compared with says: `labels->>0 = 'x'`, `(ranks->>0)::numeric > 2`, `CAST(JSON_VALUE(ranks, '$[0]') AS FLOAT64) > 2`. Its concatenation raises on PostgreSQL, DuckDB, BigQuery and Spark, which have no type for the native array (conformance SPEC.md, "JSON lists"). Up to 0.25.0 these were the forms of a native array, `'z' = ANY(labels)`, `labels[1]`, which fail on PostgreSQL. |
| `1 in nums_doc.nums`, `size(nums_doc.nums + [4])` (a JSON list declared `list<int>` or `list<double>`) | PostgreSQL, DuckDB, BigQuery, Spark | A native array of that type: `CAST(ARRAY(SELECT jsonb_array_elements_text(x)) AS BIGINT[])`, `CAST(x AS BIGINT[])`, `ARRAY(SELECT CAST(e AS INT64) FROM UNNEST(JSON_VALUE_ARRAY(x)) AS e)`, `from_json(x, 'ARRAY<BIGINT>')`; MySQL and SQLite keep JSON arrays. Up to 0.25.0 membership compared the number with text and a concatenation raised. |
| `doc.labels.exists(page, page == "x")` (an iteration variable with the name of a variable) | PostgreSQL | `jsonb_array_elements_text(doc->'labels') AS page(page)`: the alias names the column too, which the function names `value`. On every dialect a comprehension's list is read in the scope around it: in `["x"].exists(page, doc.labels.exists(doc, doc == page))` the inner list is the JSON column's. |
| `duration("1001ms").getMilliseconds()`, `d.getMinutes()` (a duration accessor) | DuckDB | `epoch_us(d) // 1000`, `epoch_us(d) // 60000000`, exact; up to 0.25.0 `TRUNC(EXTRACT(EPOCH FROM d) * 1000)`, whose `DOUBLE` gave 1000 for 1001 ms. |
| `l.filter(x, p)` (a predicate that can fail) | Spark | One pass, `aggregate(l, CAST(array() AS ARRAY<T>), (__result__, x) -> CASE p WHEN TRUE THEN concat(__result__, array(x)) WHEN FALSE THEN __result__ END)`, NULL as soon as the predicate is; up to 0.25.0 `CASE WHEN forall(l, x -> (p) IS NOT NULL) THEN filter(l, x -> p) END`, which repeated the list and the predicate, so `filter(filter(...))` doubled at each level. The accumulator is the first of `__result__`, `__result_1__`, ... that the iteration variable, a column or field the list or predicate reads, or an enclosing iteration variable does not take; the start is `slice(l, 1, 0)` where `T` is unknown (a `dyn` list, a repeated JSON column with no `element_type`). Up to 0.26.0 it was always `__result__` and `CAST(array() AS ARRAY<STRING>)`. |
| `name + name`, `product.name + product.slug` (columns of the text family) | all | A concatenation: a column declared `string`, `text`, `varchar`, `char`, `character`, `character varying`, `bpchar`, `tinytext`, `mediumtext`, `longtext` or `keyword`, in any case and with or without an argument (`VARCHAR(255)`), is a string operand; a column with no declared type is not (conformance SPEC.md, "Addition and concatenation"). An `element_type` of `bigint` (or another integer type) is `int`, so `size(product.codes + [1])` is a typed native array. Up to 0.26.0 only some of these spellings counted, and `bigint` elements raised. |
| `slots[0] != "x"` (an element of a `dyn` JSON list that may be JSON null) | all but OpenSearch | The JSON-null test with the index as a path step: `CASE WHEN jsonb_typeof(slots->0) = 'null' THEN TRUE ELSE slots->>0 != 'x' END`, `JSON_TYPE(slots->'$[0]')`, `json_type(slots, '$[0]')`, `JSON_TYPE(JSON_QUERY(slots, '$[0]'))`, Spark `is_variant_null(variant_get(parse_json(slots), '$[0]'))` (conformance SPEC.md, "Missing keys and JSON null"). Up to 0.26.0 this failed to convert on most dialects. |
| `labels.map(x, x).all(y, ...)`, `!labels.map(x, x).exists(y, ...)` | all but Spark and OpenSearch | Guarded by the NULL test of the list `map()` or `filter()` reads, `CASE WHEN labels IS NOT NULL THEN ... END`; up to 0.26.0 the subquery over a NULL list gave no rows and `all()` was true. |
| `size(product.keywords + ["x"])` (a repeated JSON column with no `element_type`) | PostgreSQL, DuckDB, BigQuery, Spark | Raises `UnsupportedDialectFeatureError`, as for a `dyn` variable; MySQL joins JSON arrays. Up to 0.26.0 a native array of text. |
| `product.pair.a == product.pair.b`, `product.pair.a != product.slug`, `t.items.exists(v, v.color == product.slug)` (two values that can be null: a `dyn` JSON value beside another or beside a column) | all but OpenSearch | CEL's `null == null` is true, a missing key fails: `CASE WHEN Na OR Nb THEN Na AND Nb ELSE a = b END`, and `NOT (Na AND Nb)` for `!=`, wherever the comparison is, the top included; `N` is the JSON-null test of a `dyn` value (Spark `schema_of_variant(variant_get(parse_json(x), '$.k')) = 'VOID'`, NULL for a missing key) or `c IS NULL` for a column (conformance SPEC.md, "Two values that can be null"). OpenSearch raises `UnsupportedDialectFeatureError`. Up to 0.27.0 the plain comparison, or the constant JSON-null form, which was true for two JSON nulls under `!=` and false under `==`. |
| `slots[0] != page.title` (a `dyn` value beside an operand that may fail but is never null: a value of a map variable, arithmetic, a call, an index) | all but OpenSearch | The JSON-null branch requires the operand: `CASE WHEN jsonb_typeof(slots->0) = 'null' AND page->>'title' IS NOT NULL THEN TRUE ELSE ... END`; up to 0.27.0 it was true where CEL fails. |
| `!labels.map(x, x).exists_one(y, ...)` | all but Spark and OpenSearch | Guarded below the top by the NULL test of the list `map()` or `filter()` reads, as `exists()` is; up to 0.27.0 `NOT (0 = 1)` for a NULL list. |
| `size(l.filter(__RESULT__, p)) == 1`, beside a column `__RESULT__` | Spark | The `filter()` accumulator name is free without regard to case: `(__result_1__, __RESULT__) -> ...`; up to 0.27.0 `__result__`, a duplicate lambda argument or a parameter that hid the column. |
| `["x"].exists(Y, doc.labels.exists(y, y == Y))`, `labels.exists(AGE, AGE == "x" \|\| age > 40)` (an iteration variable equal, ignoring ASCII case, to an outer iteration variable or a variable read inside its comprehension) | all but OpenSearch | The iteration variable gets the first free generated name, `y_1`, `y_2`, ...: free of every variable of the environment, every iteration variable of the expression and every name generated before it, ignoring case; on PostgreSQL `AS y_1` with no column list (conformance SPEC.md, "Two names that differ only in case, both read"). Up to 0.28.0 the CEL name, which the engine folded into the other one. |
| `tags[i]`, `[1, 2, 3][0]` (any list index) | BigQuery | `tags[SAFE_OFFSET(i)]`, NULL past the end, where CEL fails on that row only; up to 0.28.0 `OFFSET`, which aborted the whole query. |
| `product.metadata.specs.color` (a JSON path of several keys) | SQLite, Spark | One path, for the value and the JSON-null test: `json_extract(x, '$.specs.color')`, `json_type(x, '$.specs.color')`, `get_json_object(x, '$.specs.color')`; up to 0.28.0 nested calls, which read a JSON string whose text is an object as that object. |
| `!product.tags.exists(t, t == product.metadata.brand)`, `product.tags.all(t, t != product.metadata.brand)` (an element of a list of scalars compared with a `dyn` value) | all but Spark and OpenSearch | Away from the top `TRUE IN (SELECT p ...)` for `exists()`, `FALSE NOT IN (SELECT p ...)` for `all()` wherever it is, and the scalar subquery for `exists_one()`, inside the list guard; up to 0.28.0 `EXISTS`/`NOT EXISTS`, which passed over the NULL of a missing value. |
| `size(product.tags.filter(t, t != product.metadata.brand))` (a predicate in the two-values JSON-null form, or the form beside an operand that may fail) | Spark | The single-pass `aggregate()`, NULL where a key is missing; up to 0.28.0 a plain `filter()`, which dropped the element. |
| `name != mark`, `name == mark` (two columns) | OpenSearch | Raises `UnsupportedDialectFeatureError`: a missing field on either side cannot be told from a value; up to 0.28.0 `NOT name = mark`, which selected a document with neither field. |
| `name == mark`, `[17, 45].exists(a, a == age)`, `product.tags.exists(t, t == product.slug)` (`==` of two columns, row fields or elements) | all but OpenSearch | Null-safe wherever it is, the top included: `name IS NOT DISTINCT FROM mark`, `<=>` on MySQL and Spark, `IS` on SQLite, since CEL's `null == null` is true (conformance SPEC.md, "NULL columns"). A column against a literal or a parameter keeps `=` at the top. Up to 0.29.0 `=` at the top, which missed rows where both are NULL. |
| `size(l.filter(x, adult))`, `l.filter(x, x > "s")`, `l.filter(x, page.title == "home")`, `[10, 20].exists_one(x, x > age)` (a predicate that can be NULL where CEL fails) | Spark | `filter()` is the single-pass `aggregate()`, and `exists_one()` takes the `CASE WHEN forall(L, x -> (p) IS NOT NULL) THEN ... END` guard, unless the predicate is built only of boolean literals, `==`/`!=` of literals, columns and elements, and `!`/`&&`/`\|\|` of those (conformance SPEC.md, "A predicate that can be NULL where CEL fails"). Up to 0.29.0 only predicates with a failure test or a JSON-null form did, and plain `filter()` dropped the element where CEL fails. |
| A generated iteration variable name longer than the dialect's identifier limit | PostgreSQL (63), MySQL (256), BigQuery (300) | The base is truncated to leave room for the suffix, `<first 61 characters>_1` on PostgreSQL, and must still be free (conformance SPEC.md, "JSON lists"); SQLite, DuckDB, Spark and OpenSearch have no limit. Column aliases (`column_aliases`) count by their SQL names, ignoring case, exact matches too. Up to 0.29.0 the whole name, which PostgreSQL truncated with a notice. |
| `string_list.exists(x, x == "b")` with an `x` longer than the dialect's alias limit | PostgreSQL (63 bytes), MySQL (256), BigQuery (300) | Raises `InvalidFieldNameError`: an iteration variable is an alias, so it meets the dialect's limit for an alias, not for a column (conformance SPEC.md, "Limits", "Identifier length"); on MySQL a loop variable of 65 to 256 characters converts. SQLite, DuckDB, Spark and OpenSearch have no limit. Field and column names meet the dialect's limit for a column name instead (below). Up to 0.30.0 the whole name, which PostgreSQL truncated with a notice, so two names alike in their first 63 bytes became one. |
| `[1, 2].exists(user, true)`, `string_list.exists(select, select == "b")` (an iteration variable that is a reserved word, read or not) | each dialect whose reserved-word list has the word: `user` on PostgreSQL and Spark, `score` on OpenSearch | Raises `InvalidFieldNameError`: an iteration variable meets the dialect's field-name rules (characters, reserved words) and its alias limit where its comprehension binds it, whether or not the body reads it and whether or not the SQL writes it, OpenSearch's `(1 = 1 OR 1 = 1)` for a literal list included (conformance SPEC.md, "Limits", "Identifier length"). Custom dialects check it with `Dialect.validate_iteration_variable_name`, which defaults to `validate_field_name`. Up to 0.31.0 only the length was checked, so a read keyword gave `AS select WHERE select = 'b'`. |
| `string_list.exists(lateral, lateral == "b")`, `hour > 12`, `[].exists(user, true)` (a field name or iteration variable that is, or is not, a reserved word) | all | Each dialect's reserved words are the list in conformance SPEC.md's appendix "Reserved words" (`pycel2sql._reserved_words`, generated by `scripts/gen_reserved_words.py`), matched ignoring case, for field names (the SQL name, after `column_aliases`) and iteration variables alike, and checked before a comprehension over `[]` folds to a constant. A listed word raises `InvalidFieldNameError`; any other is accepted. Up to 0.32.0 each dialect had its own list: `system_user` and `lateral` were let through on PostgreSQL, `qualify` on MySQL, DuckDB and BigQuery, `score` on OpenSearch, while `update` was refused on PostgreSQL, DuckDB and Spark, `hour` and `month` on Spark and OpenSearch, and `key`, `action`, `replace` and 82 more on SQLite; columns on every dialect but OpenSearch were checked against one generic list. Up to 0.33.0 JSON keys read by index kept that generic list (below). |
| `page.update == "now"`, `page["select"] == "yes"`, `product.metadata.specs.lateral == "no"`, `has(product.metadata.update)` (a JSON key that is a reserved word) | all but OpenSearch | Converts: a JSON key is data inside a quoted string or path (`page->>'$.select'`, `json_extract(page, '$.select')`), so no reserved word applies to it, and no limit for a column name (conformance SPEC.md, "Reserved words", "JSON keys"). A key must still be a plain name. OpenSearch, which writes a key bare as a segment of a dotted path (`page.score`), raises `InvalidFieldNameError` for a key on its list. Custom dialects check keys with `Dialect.validate_json_key`. Up to 0.33.0 a key read by index was checked against a generic list of reserved words and capped at 63 characters on every dialect. |
| A field or column name (the SQL name, after `column_aliases`, or a field of a row) longer than the dialect's limit for a column name | PostgreSQL (63 bytes), MySQL (64), BigQuery (300), OpenSearch (50,000) | Raises `InvalidFieldNameError`; a name at the limit converts, and SQLite, DuckDB and Spark have no limit (conformance SPEC.md, "Limits", "Column names"). The limit is `Dialect.max_identifier_length()` (0 for none). Up to 0.33.0 a column name past 63 characters was refused on every dialect but OpenSearch. |
| `tree["a"]["b"]`, `tree.a["b"]`, `tree["a"].c.d`, `product.metadata["specs"].color` (a key chain: an index by a string literal on a JSON value) | all | The field of that name: the chain gives exactly the SQL of the field chain `tree.a.b` wherever it stands, with the JSON-null test under `!=` and negation, the numeric cast, the `has()`, `size()`, membership and comprehension forms, before a list index and under a string function (conformance SPEC.md, "JSON key chains"). On PostgreSQL the function family follows the root column (`json_typeof` for a `json` column). A key that is not a plain name (`page["a b"]`, `tree.a["b c"]`) raises `InvalidFieldNameError` at any step. Up to 0.34.0 a schema JSON column with an index in the chain came out bare (`product.metadata.specs.color`), and `has()`, `size()` and `in` of a chain read text. |
| `product.items.exists(i, has(i["sku"].code))`, `tree.rows.exists(r, size(r["a"]["labels"]) == 0)` (a key chain on the iteration variable of a comprehension over a JSON list of objects) | all | The element is a JSON value, so `v["k"]`, `i["sku"].code` and `v["a"].b` give exactly the SQL of `v.k`, `i.sku.code` and `v.a.b` under `exists()`, `all()`, `exists_one()` and `filter()`, for equality, the JSON null test, the numeric cast, `has()`, `!has()`, `in`, `size()` and string functions (conformance SPEC.md, "JSON key chains", "Chains on loop elements"). An iteration variable over a list of strings is text, even when it has the name of a JSON variable. Up to 0.35.0 `has(i["sku"].code)` read `i->>'sku'` as text, `size()` of a list on an element counted characters, and OpenSearch refused such a comprehension. |
| `tree.rows[0].a.b == "r"`, `has(tree.rows[0].a.b)` (a chain after a list index) | all but OpenSearch | One JSON path, the index kept as JSON: `tree->'rows'->0->'a'->>'b'` on PostgreSQL (and `tree->'rows'->0->'a'->'b' IS NOT NULL` under `has()`), `JSON_VALUE(tree, '$.rows[0].a.b')` on BigQuery; each index is one level of depth (conformance SPEC.md, "A chain after a list index"). An index reads only a list: on MySQL, which reads `[0]` of a value that is not an array as the value itself, each such read is `CASE WHEN JSON_TYPE(tree->'$.rows') = 'ARRAY' THEN tree->>'$.rows[0].a.b' END`; on Spark `has()` parses only the element, under a test that `get_json_object` finds the parent. OpenSearch raises `UnsupportedDialectFeatureError`. Up to 0.35.0 the index was read as text (`tree->'rows'->>0->'a'`, which PostgreSQL refuses) and the keys after it came out bare on a schema JSON column. |
| `"q" in tree.a`, `"q" in tree`, `"q" in product.metadata` (membership in a `dyn` value held in JSON) | all but OpenSearch | A `CASE` on its JSON type, everywhere: an array tests its elements, an object its keys (a key holding null included), anything else gives NULL, as CEL fails there: `CASE jsonb_typeof(tree->'a') WHEN 'array' THEN 'q' = ANY(...) WHEN 'object' THEN tree->'a'->'q' IS NOT NULL END` on PostgreSQL (conformance SPEC.md, "Membership in a `dyn` value"). The key is a value, never a path. A map held in JSON (`json_variables={"m": "int"}`) takes the object branch alone. Up to 0.36.0 the value was taken to be a list. |
| `tree.labels[tree.n]`, `tree.labels[age - 29]`, `tree.rows[1u]`, `tree.rows[-1]` (a computed or unusual index into a JSON list) | all but OpenSearch | A step of the path, with the index as an int that is NULL wherever CEL fails on it (negative, a fraction, a string, null, 2^31 or more): `tree->'rows'->(K)->'a'->>'b'` on PostgreSQL (conformance SPEC.md, "Computed list indexes", "List indexes that read nothing"). A literal uint or whole double is that index; a literal that reads nothing makes the read, its JSON test and `has()` through it NULL (`NULL = 's'`), and is refused with `InvalidArgumentsError` where the suite gives no form. Spark refuses `in` over a value read at a trailing index, and `has()` on a loop element. Up to 0.36.0 such an index was refused or came out as a SQL array subscript. |
| `!has(tree.a.b)`, `!has(product.metadata.brand)`, `has()` anywhere but at the top of the condition | all but Spark and OpenSearch | Guarded so that it is NULL where the parent is not an object, as CEL fails there: `NOT (CASE WHEN jsonb_typeof(tree->'a') = 'object' THEN jsonb_extract_path(tree, 'a', 'b') IS NOT NULL END)` (conformance SPEC.md, "`has()` where CEL fails"). At the top `has()` keeps its form. On PostgreSQL `has()` of one key is `x->'k' IS NOT NULL` on `jsonb` too, as `x ? 'k'` is true where `x` is a list holding the string `k`. On Spark `has()` of a path reads the parent with `from_json`, ``map_contains_key(from_json(tree, 'STRUCT<`a`: MAP<STRING, STRING>>').`a`, 'b')``, NULL wherever the parent is not an object. Up to 0.35.0 `!has()` selected rows whose parent was missing, not an object, or whose column was NULL, Spark read a string holding object text as an object, and PostgreSQL's one-key form was `x ? 'k'`. |
| `(tree.a).b`, `(t.doc)["a"]["b"]` (a chain in parentheses) | all | Exactly the SQL of the chain without them: parentheses carry no meaning (conformance SPEC.md, "JSON key chains", "Parentheses"). |
| `tree.a.b != "x"`, `tree.a.n > 4`, `size(tree.a.labels)` (a key of a `dyn` JSON variable, `json_variables={"tree": "dyn"}`, at any depth) | all | A `dyn` value, as a key of a JSON column is: the JSON-null test, the numeric cast, and `size()` of a list (`jsonb_array_length(tree->'a'->'labels')`). Up to 0.34.0 only the first key of a `dyn` variable was, and a deeper one was compared as text (`tree->'a'->>'n' > 4`, which PostgreSQL refuses) and measured as a string. |
| `t.select.a`, `t.select["a"]` (a schema JSON column whose name is a reserved word or past the dialect's limit for a column name) | each dialect with the word or limit | Raises `InvalidFieldNameError`: the JSON column is a column name and is checked as one; only the keys of the path below it are JSON keys. Up to 0.34.0 a JSON column at the root of a path was not checked. |
| `tags[0]`, `l.filter(...)[0]` (an element of a list of strings) | MySQL | Text: `t.tags->>'$[0]'`, `JSON_UNQUOTE(JSON_EXTRACT(l, '$[0]'))`; up to 0.25.0 the quoted JSON string. |

### Regular expressions

A string literal pattern is RE2. It is passed to the engine as written, except that on PostgreSQL the Perl class escapes outside a bracket expression take their POSIX forms (`\d` `[[:digit:]]`, `\b` `\y` and so on; `[\d-]`, other escapes and `\Q...\E` are copied), and it is checked before any SQL is written: length (500), nesting depth, group count, nested quantifiers and quantified alternation (ReDoS: `(a+)+`, `(a+a)+b`, `(a|a)*b`), lookahead/lookbehind and named groups raise `InvalidRegexPatternError`. To these checks a bracket expression, an escape (with the braces of `\p{L}` and `\x{41}`) and `\Q...\E` are each one character: a `(`, `)`, `|` or quantifier inside one is not syntax, so `([)*a]+)+b`, which is `([...]+)+b`, is refused, and `([+])+`, `\++` and `[(?=]x` convert. A group that holds an alternation, at its own level or in a group nested in it, and repeats without bound (`*`, `+`, `{n,}`, `{n,m}`) is a quantified alternation: `(a|(?:aa))+b`, `(x(a|aa))+b` and `(a|aa){2,}b` are refused, while `(a|b){3}`, `(a|b)?`, `(?:a|b)c+` and `a|b+` convert. Up to 0.19.0 only a `|` with no `)` between it and the group's quantified `)` counted, so an alternation in a nested group (`(a|(aa))+b`) or before a counted repetition (`(a|aa){2,}b`) converted. Up to 0.19.0 a `)` inside a bracket expression closed the group to the checks, so `([)*a]+)+b` and `(a|[)a])*b` converted; PostgreSQL, MySQL, DuckDB, BigQuery and OpenSearch also let a group through whose quantifier was not right before its `)` (`(a+a)+b`) and any quantified alternation (`(a|b)+`), and refused a `+`, `(` or `{` that is a member of a set or part of an escape. An inline flag group is accepted only at the start of the pattern (`abc(?i)`, `(a+)(?i)+b` and `a(?U)b` are refused: RE2 attaches the `+` to the group before the flag), and extended mode `(?x)` is refused on every dialect. A brace is a repetition only as `{n}`, `{n,}` or `{n,m}` with no spaces and no leading zero; `(a|b){01,2}` and `a{1, }`, which the engines read differently, are refused everywhere, and any other brace (`(a{x}b)+`, `(a|b){red,blue}`) is literal text on DuckDB and BigQuery (RE2) and, before a non-digit, on PostgreSQL, and refused on MySQL, Spark and OpenSearch, whose engines reject it (`a{2,x}` is refused on PostgreSQL too). Write a literal brace as `\{`. A pattern must compile as RE2 (Go's `regexp/syntax`, which pycel2sql's `_re2` module ports; Python has no RE2 binding), whatever the dialect's engine: a backreference (`(a)\1`; any `\1` to `\9`, as `\12` is octal in RE2 and a backreference elsewhere), an escape RE2 does not know (`\Z`, `\k<n>`), an atomic group, a possessive or doubled quantifier (`a++`, `a**`), an unknown `\p{...}` or POSIX class, a count above 1000 and unbalanced parentheses or brackets are refused; so is `([a[b]c)]+)+b`, where RE2 ends the set at the first `]` and finds an unbalanced `)`, and ICU and Java read a nested class inside a repeated group. On MySQL, Spark and OpenSearch a `[` inside a bracket expression (a POSIX class such as `[[:alpha:]]` included) and `&&` are refused too, as ICU and Java read them as a nested class and an intersection; write a literal bracket as `\[` (conformance SPEC.md, "Regular expression safety", rules 6, 8 and 9). Up to 0.20.0 these patterns converted. A leading `(?i)` becomes the dialect's case-insensitive form: PostgreSQL `name ~* 'p'`, MySQL `REGEXP_LIKE(name, 'p', 'i')`, DuckDB `regexp_matches(name, 'p', 'i')`; BigQuery and Spark read `(?i)` themselves and get the pattern unchanged. Up to 0.19.0 every `(?:` became `(` on PostgreSQL, MySQL, DuckDB and BigQuery, even inside a bracket expression (`[(?:]` became `[(]`) or after a backslash, every class escape was rewritten on PostgreSQL, also in a bracket expression, and Spark refused `(?:ab)+` as a nested quantifier (conformance SPEC.md, "Rewriting regular expressions").

A pattern that is not a literal, such as a column (`name.matches(pattern)`), is only known when the query runs. It is passed to the engine as it is: PostgreSQL `name ~ pattern`, MySQL `name REGEXP pattern`, DuckDB `regexp_matches(name, pattern)`, BigQuery `REGEXP_CONTAINS(name, pattern)`, Spark `name RLIKE pattern`; anything but a plain column is parenthesized. **None of the checks above apply to it**: nothing translates it from RE2, validates it, limits it, or reads a `(?i)` in it, and it runs with the engine's own syntax and cost. Allow it only where the column's values are trusted. SQLite raises `UnsupportedDialectFeatureError`, as for a literal. A custom `Dialect` supports it by overriding `write_regex_match_expr`; the default raises `UnsupportedDialectFeatureError`.

### Timestamp accessors

The accessors return what the CEL language definition says, on every dialect:

| Accessor | Result |
|---|---|
| `getFullYear()` | the year |
| `getMonth()` | 0 to 11, 0 for January |
| `getDate()` | day of the month, 1 to 31 |
| `getDayOfMonth()` | day of the month, 0 to 30 |
| `getDayOfWeek()` | 0 to 6, 0 for Sunday |
| `getDayOfYear()` | 0 to 365 |
| `getHours()`, `getMinutes()`, `getSeconds()` | whole numbers; a fraction of a second is dropped |
| `getMilliseconds()` | the milliseconds within the second, 0 to 999 |

Where a dialect's own field counts differently, the SQL adjusts:

| Accessor | Dialect | SQL |
|---|---|---|
| `getMonth()`, `getDayOfMonth()`, `getDayOfYear()` | all | the 1-based field `- 1` |
| `getDayOfWeek()` | MySQL | `DAYOFWEEK(ts) - 1` |
| | BigQuery | `(EXTRACT(DAYOFWEEK FROM ts) - 1)` |
| | Spark | `(dayofweek(ts) - 1)` |
| `getDayOfYear()` | MySQL | `DAYOFYEAR(ts) - 1` |
| | BigQuery | `EXTRACT(DAYOFYEAR FROM ts) - 1` |
| `getSeconds()` | PostgreSQL | `FLOOR(EXTRACT(SECOND FROM ts))`: the field keeps the fraction there |
| | Spark | `second(ts)`: Spark documents `EXTRACT(SECOND ...)` as keeping the fraction |
| `getMilliseconds()` | PostgreSQL | `FLOOR(EXTRACT(MILLISECONDS FROM ts)) % 1000` |
| | DuckDB | `EXTRACT(MILLISECONDS FROM ts) % 1000` |
| | MySQL | `EXTRACT(MICROSECOND FROM ts) DIV 1000` |
| | SQLite | `CAST(substr(strftime('%f', ts), 4) AS INTEGER)` |
| | BigQuery | `EXTRACT(MILLISECOND FROM ts)` |
| | Spark | raises `UnsupportedDialectFeatureError`: Spark's `EXTRACT` has no millisecond field |

An accessor whose SQL is more than one term is put in parentheses when it is an operand of `+`, `-`, `*`, `/` or unary minus: `ts.getMonth() * 2` is `(EXTRACT(MONTH FROM ts) - 1) * 2` and `-ts.getMonth()` is `-(EXTRACT(MONTH FROM ts) - 1)`. A one-term accessor, one already in parentheses (the day of the week on BigQuery and Spark), and one beside a comparison get none. `%` is written `MOD(a, b)`, whose arguments need none.

Spark and BigQuery output is not executed by the test suite.

## Index Analysis

Analyze expressions for PostgreSQL index recommendations:

```python
from pycel2sql import analyze

result = analyze('name == "alice" && age > 30')
# result.sql => "name = 'alice' AND age > 30"
# result.recommendations => [IndexRecommendation(...), ...]
```

## Security Limits

Configurable resource limits prevent abuse:

```python
from pycel2sql import convert

sql = convert(
    cel_expr,
    max_depth=100,           # Nesting depth of the expression (default: 100)
    max_output_length=50000, # Max SQL output characters (default: 50000)
)
```

Both are the suite's shared defaults (conformance SPEC.md, "Limits"). The depth is that of CEL's syntax tree, counted in CEL nodes and checked before the conversion; parentheses are no node and do not count, so 120 redundant pairs around `age` convert (up to 0.26.0 they counted). Brackets nested deeper than 150, or than `max_depth` if that is higher, are refused before the parse. 40 levels convert and 200 raise `MaxDepthExceededError`, never a crash (`RecursionError` included). The length is that of the SQL; in `convert_parameterized` the bound string and bytes values count toward it too.

Additional built-in limits: comprehension nesting (3 levels), regex pattern length (500 chars, for a literal pattern; see [Regular expressions](#regular-expressions)), field name length (the dialect's limit for a column name: PostgreSQL 63, MySQL 64, BigQuery 300, OpenSearch 50,000, none on SQLite, DuckDB and Spark), byte array size (10,000).

## Development

```bash
# Setup
uv venv && uv pip install -e ".[dev]"

# Tests
uv run pytest tests/ --ignore=tests/integration -v

# Integration tests (requires Docker/Podman)
uv pip install -e ".[integration]"
uv run pytest tests/integration/ -v

# Lint & type check
uv run ruff check src/ tests/
uv run mypy src/pycel2sql/
```

### Conformance suite

pycel2sql shares one set of test cases with the rest of [the cel2sql family](#the-cel2sql-family), [cel2sql-conformance](https://github.com/SPANDigital/cel2sql-conformance): each case is a CEL expression, the SQL it must become on each dialect, and the rows that SQL must select on a real database. A pinned copy lives in `conformance/`, at the ref recorded in `conformance/VERSION`.

```bash
# Text, parameter and error checks: no database needed
uv run pytest tests/conformance/ -v

# Rows checks: runs the generated SQL on PostgreSQL, MySQL, SQLite and DuckDB,
# and on OpenSearch 3.5.0 with PYCEL2SQL_TEST_OPENSEARCH=1 (starts a node) or
# PYCEL2SQL_OPENSEARCH_URL=http://... (uses one; its suite indices are replaced)
uv run pytest tests/integration/test_conformance_rows.py -v

# Other engine versions for the containers the tests start (the image tag)
CEL2SQL_CONFORMANCE_POSTGRESQL_VERSION=17 CEL2SQL_CONFORMANCE_MYSQL_VERSION=8.0 \
  uv run pytest tests/integration/test_conformance_rows.py -v

# Servers you started yourself, instead of containers
PYCEL2SQL_POSTGRES_URL=postgresql://user:pw@127.0.0.1:5432/db \
PYCEL2SQL_MYSQL_URL=mysql://root:pw@127.0.0.1:3306/db \
  uv run pytest tests/integration/test_conformance_rows.py -v

# Update the pinned copy (default: the ref in conformance/VERSION)
scripts/sync-conformance.sh [tag-or-commit]
```

Each run ends with a table of passed, expected-fail and skipped cases per dialect.

`conformance/gaps.yaml` lists the cases pycel2sql is known to fail, each with the reason. The rules:

- A case that fails and is **not** listed fails the run. Fix the library; do not edit the case.
- A case that is listed and **passes** also fails the run, as a *stale gap*. Remove the entry in the same change that fixes the behaviour.
- A listed case that fails is reported as an expected failure (`xfail`), not as a pass.

One case on one dialect is one unit: its text, parameters and rows are listed, and pass or fail, together. Add a gap only for a difference you have observed, and put the SQL generated or the database's error in `reason`. The files under `conformance/cases`, `conformance/fixtures` and `conformance/environments.yaml` are never edited here; if an expectation looks wrong, report it to the suite repository.

Cases are skipped, not failed, for the `type-check` capability (pycel2sql parses CEL but does not type-check it).

## Contributing

Issues and pull requests are welcome on [GitHub](https://github.com/SPANDigital/pycel2sql). Run the tests, the conformance suite and the lint and type checks under [Development](#development) before opening a pull request. If a case of the conformance suite looks wrong, report it to [cel2sql-conformance](https://github.com/SPANDigital/cel2sql-conformance) rather than editing `conformance/` here.

## The cel2sql family

cel2sql is implemented in five languages. Every implementation converts CEL to SQL for the same seven dialects — PostgreSQL, MySQL, SQLite, DuckDB, BigQuery, Spark and OpenSearch — and is held to the same [conformance suite](https://github.com/SPANDigital/cel2sql-conformance): each case is a CEL expression, the SQL it must become on each dialect, and the rows that SQL must select on a real database.

| Language | Repository | Package | Install |
|---|---|---|---|
| Go (the original) | [cel2sql](https://github.com/SPANDigital/cel2sql) | [`github.com/spandigital/cel2sql/v4`](https://pkg.go.dev/github.com/spandigital/cel2sql/v4) | `go get github.com/spandigital/cel2sql/v4` |
| Python — this library | [pycel2sql](https://github.com/SPANDigital/pycel2sql) | [`pycel2sql`](https://pypi.org/project/pycel2sql/) | `pip install pycel2sql` |
| Java | [cel2sql4j](https://github.com/SPANDigital/cel2sql4j) | [`com.spandigital:cel2sql4j`](https://central.sonatype.com/artifact/com.spandigital/cel2sql4j) | Gradle or Maven, see the cel2sql4j README |
| .NET | [Cel2Sql.NET](https://github.com/SPANDigital/Cel2Sql.NET) | `Cel2Sql` (not yet on NuGet) | build from source |
| Rust | [cel2sql-rs](https://github.com/SPANDigital/cel2sql-rs) | [`cel2sql`](https://crates.io/crates/cel2sql) | `cargo add cel2sql` |

This library pins suite [v0.34.0](https://github.com/SPANDigital/cel2sql-conformance/releases/tag/v0.34.0) in `conformance/VERSION` and passes every case. See how every implementation does on each case on the [parity page](https://spandigital.github.io/cel2sql-conformance/parity.html), and this library's known gaps in [`conformance/gaps.yaml`](conformance/gaps.yaml).

## License

[MIT](LICENSE) &copy; Span Digital
