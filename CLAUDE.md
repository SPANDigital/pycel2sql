# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What This Project Does

pycel2sql converts CEL (Common Expression Language) expressions into SQL WHERE clauses. It supports seven SQL dialects: PostgreSQL, DuckDB, BigQuery, MySQL, SQLite, Apache Spark, and OpenSearch SQL.

## Commands

```bash
# Setup
uv venv && uv pip install -e ".[dev]"

# Run all unit tests
uv run pytest tests/ --ignore=tests/integration -v

# Run a single test file or test
uv run pytest tests/test_bigquery.py -v
uv run pytest tests/test_bigquery.py::TestBigQueryBasicOps::test_equality -v

# Integration tests (requires Docker/Podman for PostgreSQL, MySQL containers)
uv pip install -e ".[integration]"
uv run pytest tests/integration/ -v

# Conformance suite: text checks (no database), then rows checks (containers)
uv run pytest tests/conformance/ -v
uv run pytest tests/integration/test_conformance_rows.py -v

# Lint
uv run ruff check src/ tests/

# Type check (strict mode; should report no errors)
uv run mypy src/pycel2sql/
```

## Architecture

### Conversion Pipeline

CEL string → `cel-python` parser → Lark parse tree → `Converter` (tree walker) → SQL string

The `Converter` class (`_converter.py`, ~2000 lines) extends `lark.visitors.Interpreter` for top-down AST traversal. It writes SQL fragments to a `StringIO` buffer, delegating all dialect-specific syntax to the `Dialect` ABC.

### Dialect ABC + WriteFunc Callback Pattern

The central design pattern: dialect methods receive `WriteFunc` callbacks (closures that write sub-expressions to the shared buffer) rather than pre-rendered strings. This enables dialects to wrap expressions differently:

```python
# Suffix-style (PostgreSQL): expr::numeric
def write_cast_to_numeric(self, w, write_expr):
    write_expr()
    w.write("::numeric")

# Function-style (BigQuery): CAST(expr AS FLOAT64)
def write_cast_to_numeric(self, w, write_expr):
    w.write("CAST(")
    write_expr()
    w.write(" AS FLOAT64)")
```

`WriteFunc = Callable[[], None]` — defined in `dialect/_base.py`.

### Lark Tree Structure

Lark grammar rule names encode operators: `relation_eq`, `addition_add`, `multiplication_mod`. Operator prefix nodes contain the LHS as a child; the RHS is a sibling at the parent level. CEL macros (`all`, `exists`, `map`, `filter`) are parsed as regular method calls (`member_dot_arg`).

### Key Modules

| Module | Role |
|--------|------|
| `__init__.py` | Public API: `convert()`, `convert_parameterized()`, `analyze()`, `introspect()` |
| `_converter.py` | Core Converter — Lark Interpreter with visitor methods for every grammar rule |
| `dialect/_base.py` | `Dialect` ABC (40+ abstract methods), `WriteFunc` type alias, `IndexAdvisor` protocol |
| `dialect/{postgres,duckdb,bigquery,mysql,sqlite,spark,opensearch}.py` | Concrete dialect implementations |
| `schema.py` | `Schema` / `FieldSchema` for JSON/array field detection |
| `_analysis.py` | `IndexAnalyzer` — second-pass tree walker for index recommendations |
| `_utils.py` | Validation, escaping, RE2→SQL regex conversion |
| `_errors.py` | `ConversionError` hierarchy with dual messaging (sanitized user + internal detail) |
| `_constants.py` | Resource limits (max depth 100, max output 50KB, etc.) |
| `introspect/` | Schema introspection — auto-discover `Schema` from live DB connections (one module per dialect); `introspect/opensearch.py` builds it from an OpenSearch index mapping (`json` + `urllib`) |

### Dialect Differences

- **PostgreSQL**: `$N` params, `ARRAY[...]`, `~ / ~*` regex, `->>/->` JSON, `POSITION()` for contains, `FORMAT()`
- **DuckDB**: `$N` params, `[...]` arrays, RE2 regex, `CONTAINS()`, `STRING_SPLIT()`, `printf()`
- **BigQuery**: `@pN` params, `[...]` arrays, `REGEXP_CONTAINS()`, `JSON_VALUE()`, `TIMESTAMP_ADD/SUB()` (timestamps; `date + INTERVAL ...` for DATE/DATETIME), `FORMAT()`
- **MySQL**: `?` params, `JSON_ARRAY()`, `REGEXP` (`REGEXP_LIKE(x, p, 'i')` for `(?i)`), `JSON_OVERLAPS(JSON_ARRAY(elem), list)` for `in` (a JSON value as the element: `v MEMBER OF(list)` via `write_json_value_membership`/`write_json_value_in_json_array`, NULL for a missing key), `JSON_MERGE_PRESERVE()` for list `+`, `JSON_TABLE()` for unnest, `format()` and `split()` raise `UnsupportedDialectFeatureError`
- **SQLite**: `?` params, `json_array()`, no regex/split/join, `json_each()` for unnest, `printf()`
- **Apache Spark**: `?` positional params, `array(...)`, `RLIKE`, `get_json_object()`, `concat()` for strings and `||` for lists, `array_contains(arr, elem)` (arg order swap), `EXPLODE` / `(SELECT collect_list(...))`, `format_string()`, `(dayofweek(t) - 1)` for day-of-week, JSON array membership via `array_contains(from_json(arr, 'ARRAY<STRING>'), elem)`
- **OpenSearch** (ported from Go's `dialect/opensearch`; the forms the plugin's current engine runs, conformance SPEC.md "OpenSearch"): `?` params, `CONCAT()`, `(x REGEXP '[\\s\\S]*(?:p)[\\s\\S]*') = 1` (`convert_regex` wraps the pattern, `REGEXP` matches the whole string; a column pattern via `CONCAT`), no `ESCAPE` clause, `LOCATE(p, s) = 1` / `LOCATE(REVERSE(q), REVERSE(s)) = 1` for `startsWith`/`endsWith` (`affix_match_uses_like()` False), dot paths for object/`flat_object` fields, `x IN (...)` only against a literal list, `= true`/`= false`/`NOT x = true` for booleans (`write_bool_comparison`), `1 = 0`/`1 = 1` for a constant condition (`write_constant_condition`), negation pushed to the leaves (`pushes_negation_down()`), `exists()` as a field predicate or `nested(list.f, list)` (`exists_as_field_predicate()`, `write_nested_field`), `DATE_ADD/DATE_SUB` for timestamps and dates, `0 - x` for unary minus, `CAST(x AS INT)` for SUBSTRING bounds, `FLOOR(MICROSECOND(x) / 1000)` for milliseconds. `write_json_number` is `(x.k)`. Raises `UnsupportedDialectFeatureError` for `all()`/`exists_one()`/`map()`/`filter()` and other `exists()` shapes, string length (and so `lastIndexOf`), `has()` on a JSON key, list length/index/concatenation, JSON array membership, `split`/`join`/`format`, bytes literals and time zones

### Test Organization

Unit tests (`tests/test_*.py`) cover each feature area per dialect. Integration tests (`tests/integration/`) run generated SQL against real databases via testcontainers. BigQuery integration tests are opt-in (`PYCEL2SQL_TEST_BIGQUERY=1`) due to emulator reliability.

### Conformance Suite

`conformance/` holds a pinned, verbatim copy of the shared [cel2sql-conformance](https://github.com/SPANDigital/cel2sql-conformance) suite (`cases/`, `environments.yaml`, `fixtures/`; the ref is in `conformance/VERSION`). Never edit those files: `scripts/sync-conformance.sh [ref]` replaces them. The suite's `SPEC.md` is normative for the runner.

| Path | Role |
|------|------|
| `tests/conformance/suite.py` | Loader, environment → `schemas` mapping, capability list, error-kind mapping, the checks for one case on one dialect, the gaps rule, the summary table |
| `tests/conformance/engines.py` | One session per engine with `conformance/fixtures/ddl/<engine>.sql` loaded |
| `tests/conformance/test_conformance.py` | Text, parameter and error checks for every case × dialect; tests of the runner itself |
| `tests/integration/test_conformance_rows.py` | The same units with a live database: `rows` checks on PostgreSQL, MySQL, SQLite, DuckDB |
| `conformance/gaps.yaml` | The cases this library is known to fail. Owned by this repo; the sync script never touches it |

- One case on one dialect is one unit (text + params + rows). A unit that fails and is not in `gaps.yaml` fails the run; a unit that is listed and passes fails as a **stale gap**; a listed unit that fails is reported as `xfail`.
- When a change fixes a gap, remove its entry in the same change. When a change makes a case fail, fix the library; add a gap only for a known, evidenced difference, with the observed SQL or database error in `reason`.
- Never change `conformance/cases/` to make a test pass. If the suite looks wrong, report it to the suite repository.
- The capability list (`CAPABILITIES` in `suite.py`) has no `type-check`: pycel2sql only parses CEL. Each claimed capability has a probe in `test_conformance.py`.
- pycel2sql has no CEL environment, so the runner builds one from `environments.yaml`: a `schemas` entry for the dataset (a `list<T>` column is `repeated`, which types a bare list variable) and `json_variables` for every `map<K,V>` variable (a schema's `is_json` only reaches `table.field`, never a bare variable). SPEC.md requires both.
- A case with `unexecuted` or an engine under `rows.except` is checked as text only.
- The runner claims all seven dialects (`DIALECTS` in `suite.py`). `ENGINE_NAMES` includes OpenSearch: `engines.OpenSearchSession` loads `conformance/fixtures/opensearch/` into a node (opt-in: `PYCEL2SQL_TEST_OPENSEARCH=1` starts `opensearchproject/opensearch:3.5.0`, `PYCEL2SQL_OPENSEARCH_URL` uses a running one), queries `SELECT id FROM <t> AS <t> WHERE ...` through `POST /_plugins/_sql?format=jdbc`, and fails a query that `_explain` shows runs on the plugin's legacy engine. `tests/integration/test_opensearch_forms.py` checks OpenSearch forms the suite has no case for against DuckDB.

## Important Conventions

- Temporal arithmetic checks must happen BEFORE string concatenation detection (temporal functions contain string literals)
- List concatenation (`+` where either operand is a list per `_is_array_expression`: a list literal, a repeated schema field, `split`/`map`/`filter`, or another list `+`) goes through `Dialect.write_list_concat` (default `a || b`; MySQL `JSON_MERGE_PRESERVE(a, b)`), and is checked before string concatenation, as a list literal can hold string literals. SQLite has no form that joins two JSON arrays, so its `write_list_concat` raises `UnsupportedDialectFeatureError` (conformance SPEC.md, "Lists on SQLite").
- A double literal is written by `_utils.format_double` (conformance SPEC.md, "Double literals"), never copied from the CEL source: shortest round-trip digits (`repr`), positional with a point for zero and 1e-4 <= |x| < 1e15, otherwise `d[.ddd]e[-]X`; `-0.0` keeps its sign. A literal that reads as infinity (`1e400`) is copied as written. Parameterized conversion binds the float.
- JSON numeric cast applies only for numeric comparisons, not string comparisons (schema JSON fields). A `json_variables` value whose declared type (`json_variables` given as a mapping name → value type, kept in `_json_value_types`) is `int`/`uint`/`double` is written by `Dialect.write_json_number` wherever it appears (conformance SPEC.md, "JSON numbers"): PostgreSQL `(x->>'k')::numeric`, MySQL/SQLite/Spark `(x) + 0`, DuckDB `::DOUBLE`, BigQuery `CAST(... AS FLOAT64)`. A JSON value of type `dyn` read as text (`_is_json_text_access`: a field of a schema JSON column, or of an iteration variable in `_json_element_vars`; not a `json_variables` value, whose declared type decides) is written by `write_json_number` (`_write_as_json_number`) when it is compared with an operand that `_says_number` (a numeric literal, a JSON number, `* / %` or unary minus, or `+ -` with such an operand), is an operand of `+ -` whose other operand says so, or is an operand of `*`, `/` or unary minus. An operand of `* /` or unary minus that is a JSON number is parenthesized on every dialect (`_visit_arithmetic_operand(tight=True)`). A JSON number is not a bare JSON access (`_json_access_steps` returns 0), so DuckDB adds no parentheses around it.
- A list held in JSON (`_json_array_source`: a `json_variables` path, or a schema JSON column or path in it) as a comprehension source goes through `Dialect.write_json_array_comprehension_source(w, write_array, iter_var, is_jsonb)`, where `write_array(as_json)` writes the array as JSON or text. `size()` of one that is declared a list (`list<...>` value type, or a `repeated` JSON column) goes through `write_json_array_length`.
- Comprehension elements are written by `Dialect.write_comprehension_element` (MySQL/SQLite `x.value`: the alias of `JSON_TABLE`/`json_each` names the row). Where `comprehension_result_as_derived_table()` (MySQL), a comprehension whose source is `map()`/`filter()` reads it as `(SELECT <element> AS value FROM <src> AS x [WHERE ...]) AS y` (`_write_comprehension_derived_table`), which counts towards the comprehension nesting limit.
- A comprehension over a schema JSON array column whose `FieldSchema.element_type` is `json`/`jsonb` (`_json_object_array_is_jsonb`) binds its iteration variable to JSON values: `_bind_iter_var` records it in `_json_element_vars` (name → column is jsonb), `_is_json_variable_root` is then true for it, so `i.sku.code` and `has(i.sku.code)` are JSON paths rooted at the element (`write_comprehension_element`, MySQL/SQLite `i.value`), and `_write_unnest_source` passes `elements_as_json=True` to `write_json_array_comprehension_source` (PostgreSQL `jsonb_array_elements`/`json_array_elements`, MySQL `value JSON PATH`, DuckDB `CAST(... AS JSON[])`, BigQuery `JSON_QUERY_ARRAY`). `_json_root_is_jsonb` gives the jsonb-ness of such a root (json_variables: jsonb). Any other list held in JSON (`_json_array_source`: a `dyn` list under a JSON column, a list under a JSON variable, a repeated column with no object `element_type`) is bound the same way when the comprehension body reads a field of the iteration variable (`_reads_field_of`: `v.f`, `v["f"]`, `has(v.f)`; `_bind_iter_var` takes the body, `args[1:]`), and otherwise keeps text elements (conformance SPEC.md, "JSON lists").
- `substring()`, `charAt()`, `indexOf(s, offset)` and `lastIndexOf(s, offset)` fold integer literals; any other `SUBSTRING` bound goes through `Dialect.write_substring_int(w, write_expr, grouped=...)` (default: parenthesized when `grouped`, i.e. subtracted; PostgreSQL `CAST(x AS INTEGER)`, as its `SUBSTRING` takes only `integer`; conformance SPEC.md, "`SUBSTRING` arguments"). `indexOf(sub, offset)` and `lastIndexOf(sub, offset)` raise `InvalidArgumentsError` for a negative literal offset (SPEC.md, "`indexOf` with an offset"). `lastIndexOf(sub, offset)` searches the prefix `SUBSTRING(s, 1, offset + LENGTH(sub))` behind `LENGTH(s) > offset` and (SPEC.md, "`lastIndexOf` with an offset").
- A constant condition (`_constant_condition`: a boolean literal, `x in []`, and `exists()`/`exists_one()`/`all()` over `[]`, parentheses ignored) is written by `Dialect.write_constant_condition` wherever it is a condition: the root (`visit`), `_visit_predicate` (operands of `AND`/`OR`/`NOT`, `CASE WHEN`, comprehension conditions) and `_write_negated` (as the other constant). Default `TRUE`/`FALSE`; OpenSearch `1 = 1`/`1 = 0` (conformance SPEC.md, "Empty lists", "OpenSearch" > "Constant conditions"). Elsewhere `_visit_in` and `_visit_comprehension` write `FALSE`/`TRUE` for the empty-list forms, so no `ARRAY[]` reaches PostgreSQL.
- `x in list` where `x` is a JSON value (`_json_access_steps` or `_is_json_number_access`) goes through `Dialect.write_json_value_membership` (a list literal or column) or `write_json_value_in_json_array` (a list held in JSON); both default to the plain hooks, and MySQL writes `v MEMBER OF(list)` (conformance SPEC.md, "A JSON value in a list").
- `has()` of a path of two or more JSON keys goes through `Dialect.write_json_path_existence` (a key holding JSON null is present); the base default is the old `path IS NOT NULL` (BigQuery, Spark).
- `startsWith`/`endsWith` with a non-literal argument escape it in SQL with nested `REPLACE` and join the wildcard with `Dialect.write_like_pattern_concat` (MySQL `CONCAT`). `indexOf`/`lastIndexOf` use `Dialect.write_string_position` (SQLite `INSTR`, BigQuery `STRPOS`) and `write_reverse` (SQLite raises).
- `has()` on a JSON column = `IS NOT NULL`; `has()` on a JSON key = JSONB `?` operator (PG)
- `size()` dispatches to `ARRAY_LENGTH` for arrays, `LENGTH` for strings. `size()` of a `split()` (`_is_split_call`) goes through `Dialect.write_split_length` (no `COALESCE`; PostgreSQL `CARDINALITY`, DuckDB `array_length`, Spark `size`; the default is `write_array_length`), per conformance SPEC.md, "Splitting a string". BigQuery's `write_array_length` is the bare `ARRAY_LENGTH` (a BigQuery table cannot hold a NULL array).
- `x in <field>` where the field is a schema-declared JSON array (or nested JSON access / flat `json_variables` path) routes through `Dialect.write_json_array_membership` / `write_nested_json_array_membership` — each dialect owns the full boolean predicate (the converter passes both a `write_elem` and `write_array` callback, never emitting `elem = ` inline). `_visit_in` detects the JSON RHS; a schema JSON column, directly (`table.field`) or a path in it (`table.field.a.b`), carries its JSONB-ness via `json_func` to `write_json_array_membership` (PostgreSQL `json_array_elements_text` for a `json` column); a `json_variables` path uses the nested form (jsonb). Non-JSON RHS falls back to `write_array_membership`.
- A list held inside a JSON value (`x in doc.labels`, a `json_variables` path or a schema JSON field's key) is written by `_emit_json_path(..., as_json=True)` → `Dialect.write_json_path_as_json`, which keeps the last step JSON (PostgreSQL/DuckDB `doc->'labels'`, MySQL `doc->'$.labels'`, BigQuery `JSON_QUERY`); as text it is no array (`jsonb_array_elements_text(text)` does not exist; BigQuery `JSON_VALUE` of an array is NULL).
- DuckDB JSON precedence (conformance SPEC.md, "JSON access on DuckDB"): where `Dialect.json_comparison_operand_needs_parentheses()` (DuckDB only), `_write_json_safe_operand` parenthesizes a one-step JSON access (`_is_single_step_json_access`) as an operand of a comparison, `IS NULL`/`IS TRUE`, `= ANY`, `LIKE` (`startsWith`/`endsWith`), `||` and arithmetic, except as the operand written first in a comparison or `LIKE` that nothing precedes (never for `= ANY`: `_visit_in` always passes `bare_json=False`). `_mark_whole` records those nodes by `id()`: the root of the expression (first `visit`), the content of each `paren_expr`, and the condition of a comprehension's subquery (`_visit_condition`: after `WHERE`, and inside `NOT (...)` for `all()`). So `page->>'t' = 'x'` and `NOT (page->>'t' = 'x')` stay bare, `a AND (page->>'t') = 'x'` and `'x' = (page->>'t')` do not. Function arguments are never parenthesized; chains of two or more steps already are (`write_json_path`).
- `matches()` with a string literal goes through `Dialect.convert_regex` (RE2 translation and every safety check) and `write_regex_match`; any other pattern (a column, an expression) goes through `Dialect.write_regex_match_expr(w, write_target, write_pattern)` unchecked and untranslated, parenthesized unless it is a column reference. The base implementation raises `UnsupportedDialectFeatureError` so a custom dialect refuses rather than guesses. A non-string literal pattern raises `InvalidArgumentsError`.
- A JSON key path (`_emit_json_path`) goes through `Dialect.write_json_path(w, write_base, keys)` with every key at once. The default chains `write_json_field_access` (PostgreSQL `a->'k'->>'j'`). MySQL writes one path, `a->>'$.k.j'`, because `->`/`->>` take a column on the left, not an expression; DuckDB parenthesizes a chain of two or more steps, `(a->'k'->>'j')`, because DuckDB 2.0 parses `a->'k'->>'j' = 'v'` as `a->('k'->>('j' = 'v'))`. DuckDB's JSON array membership compares `json_extract_string(value, '$')`, not `value`: `value` is JSON, and comparing it with a string casts the string to JSON ("Malformed JSON").
- A subscripted list (`member_index`) is written through `_visit_subscript_operand`: where `Dialect.subscript_needs_parentheses()` (PostgreSQL), anything but a column reference is parenthesized, `(ARRAY[1, 2, 3])[1]`, `(STRING_TO_ARRAY(...))[1]`, since PostgreSQL subscripts only a column without parentheses.
- Temporal `+`/`-` goes through `_write_temporal_arithmetic`: a DATE or DATETIME operand (`date()`, `datetime()`, `current_date()`, `current_datetime()`, a column declared `date`/`datetime`) uses `Dialect.write_date_arithmetic`, anything else `write_timestamp_arithmetic`. Only BigQuery differs: `TIMESTAMP_ADD/SUB` for a timestamp, infix `birthday + INTERVAL 1 MONTH` for a date, as `TIMESTAMP_ADD` takes neither a DATE nor units above DAY.
- Depth tracking: `_visit_child()` increments/decrements `_depth` and checks limits
- Every inlined string value goes through `Dialect.write_string_literal` — never write quotes around a value by hand (`f"'{escaped}'"`). MySQL, BigQuery and Spark treat `\` as an escape character inside a quoted string, so their writers double it before escaping `'`; a writer that only doubles `'` lets a value ending in `\` close the literal early (SQL injection). `escape_like_pattern()` does LIKE-level escaping only (`\ % _`) and returns a value, not SQL text. `convert_parameterized()` still inlines regex patterns, LIKE patterns and format strings, so these rely on the same writer.
- Intervals are dialect-owned (`write_duration` / `write_interval`): PostgreSQL needs `INTERVAL '1 HOUR'` and `(expr) * INTERVAL '1 HOUR'`; DuckDB needs `INTERVAL (expr) HOUR`, except for a non-negative integer literal when not parameterizing, which `_visit_interval_func` sends to `write_interval_literal` (DuckDB `INTERVAL 1 MONTH`; the default is `write_interval`); Spark needs `(expr) * INTERVAL 1 HOUR`; SQLite uses signed `datetime()` modifiers. `duration()` is parsed like Go's `time.ParseDuration` (whole string, sign, fractions) and is exact or raises `InvalidDurationError`.
- Static type inference is shape- and schema-based only (`_is_bool_expression`, `_is_bytes_expression`, `_declared_type` in `_converter.py`): literals, comparisons, logical operators, `in`, boolean-valued functions, or a schema field whose `FieldSchema.type` is `bool`/`boolean` (bytes: `bytes`/`bytea`/`blob`/`binary`/`varbinary`). A bare identifier with no schema is never typed. This is the only place `FieldSchema.type` is read.
- A boolean operand of `int()`/`uint()`/`string()` goes through `Dialect.write_bool_to_int_cast` / `write_bool_to_string_cast`: PostgreSQL emits `CAST(x AS INTEGER)` (boolean cannot be cast to `BIGINT`), MySQL and SQLite emit a `CASE` (a cast gives `'1'`): `CASE WHEN TRUE THEN 'true' ELSE 'false' END` for a boolean literal, which cannot be NULL, and `CASE WHEN x THEN 'true' WHEN NOT x THEN 'false' END` for anything else, so that NULL stays NULL. `NOT` is applied to a plain reference as is and to anything else in parentheses.
- Timestamp accessors follow the CEL language definition on every dialect (`getMonth` 0-11, `getDate` 1-31, `getDayOfMonth` 0-30, `getDayOfWeek` 0 = Sunday, `getDayOfYear` 0-based, `getSeconds` whole, `getMilliseconds` 0-999). The converter subtracts 1 for `getMonth`/`getDayOfMonth`/`getDayOfYear`; everything else is the dialect's `write_extract`, which must return CEL's value for `DOW`, `DOY`, `SECOND` and `MILLISECONDS` or raise `UnsupportedDialectFeatureError` (Spark `MILLISECONDS`). Spark `SECOND` is `second(x)`, as its `EXTRACT(SECOND ...)` keeps the fraction. As an operand of `+ - * /` or unary minus (`_visit_arithmetic_operand`), an accessor whose SQL is more than one term is parenthesised; the converter decides by writing the accessor with placeholder operands (`_accessor_is_compound`), so a new dialect form needs no list updated. An accessor is an int, never temporal, for timestamp-arithmetic detection. `tests/test_timestamp_accessors.py` holds the table; `tests/integration/test_timestamp_accessors.py` executes it.
- String length goes through `Dialect.write_string_length` (MySQL: `CHAR_LENGTH`, because `LENGTH` counts bytes); bytes length through `Dialect.write_bytes_length` (`LENGTH`; DuckDB `octet_length`, as it has no `LENGTH(BLOB)`). Never write `LENGTH(` by hand.
- A bytes literal is decoded by `_utils.decode_bytes_literal` (CEL langdef: `\xHH` and octal `\[0-3][0-7][0-7]` are one octet, `\u` is UTF-8, other text is its UTF-8, `\U` and unknown escapes raise). The converter writes it with `Dialect.write_typed_bytes_literal` (binary on its own: PostgreSQL `'\x..'::bytea`, DuckDB `'\xHH..'::BLOB`) except as a comparison operand whose other side is not a bytes literal, where `write_bytes_literal` writes it untyped and the other operand types it (`_visit_comparison_operand`).
- A time-zone argument to a timestamp accessor is never dropped: `write_extract` must use `write_tz` or raise. MySQL wraps the operand in `CONVERT_TZ(expr, '+00:00', tz)`; SQLite raises `UnsupportedDialectFeatureError`.
- A boolean column used as a predicate (the whole condition, an operand of `AND`/`OR`/`NOT`, a ternary condition, a comprehension condition) goes through `Dialect.write_boolean_field_predicate` (`_visit_predicate`); default: the column as is, OpenSearch `col = true`. `_is_boolean_field` is an `ident` or `member_dot` declared `bool`/`boolean`, including a path through object fields' `FieldSchema.schema` and a field of an iteration variable over a repeated field with a `schema` (`_iter_var_fields`, set in `_bind_iter_var`).
- `exists_one()`, `map()` and `filter()` raise `UnsupportedDialectFeatureError` where `Dialect.supports_subquery_expressions()` is False (OpenSearch).
- Missing keys and JSON null (conformance SPEC.md, "Missing keys and JSON null"). The converter tracks which conditions are *at the top* (`_top_nodes`, by `id()`: the root, operands of AND/OR that are, the content of a parenthesized group that is, and the condition after a comprehension subquery's `WHERE`; `_visit_condition(top=False)` for `all()`'s `NOT (...)`); only there do FALSE and NULL select the same rows. Away from the top: membership in a list read from a JSON key (`_json_key_list`: a `json_variables` path or a key path in a schema JSON column, not the column itself) is `CASE WHEN <list> IS NOT NULL THEN ... END` (`_write_json_key_list_guard`; DuckDB parenthesizes a one-step access, as `IS NOT NULL` binds more tightly than `->`), with `<value> IS NOT NULL AND` first for a JSON value, unless `Dialect.json_array_membership_is_null_safe()` (MySQL, Spark); `x in []` for a JSON value (`_is_json_value`) is `CASE WHEN x IS NOT NULL THEN FALSE END` (`_visit_predicate` does not take it as a constant there, and a pushed-down negation writes `x IS NOT NULL`, raising for a dyn value). `exists()` and `all()` go through `_write_exists_or_all`: `all()` over a JSON-key list is guarded everywhere, `exists()` away from the top; over a list of objects whose predicate reads a field of the element (`_reads_field_of`), `exists()` away from the top is `TRUE IN (SELECT p FROM <source>)`, `all()` always `FALSE NOT IN (SELECT p FROM <source>)`; as the operand of NOT (`_not_operands`) a guarded or IN form is parenthesized. Where `Dialect.any_of_subquery_needs_truth_test()` (MySQL: 8.0/8.4 make a semijoin of a positive `IN` subquery over `JSON_TABLE` and lose the correlation) the IN form is `(<form>) = TRUE` except in three places (conformance v0.14.0): `FALSE NOT IN` at the top, `TRUE IN` as the operand of a NOT that is at the top (`_top_not_operands`, recorded below parentheses by `unary`), and inside the guard. A dyn JSON value (`_is_json_text_access`; not a `json_variables` value) compared with `==` or `in` away from the top, or with `!=` anywhere, is `CASE WHEN <JSON null test> THEN FALSE|TRUE ELSE <comparison> END` (`_write_json_null_guarded`, `Dialect.write_json_null_test(w, write_base, keys, is_jsonb)`; the base raises, so OpenSearch refuses). `write_json_array_length` has no `COALESCE`; `size()` of a `dyn` value below a JSON column, or of a `json_variables` value of type `list<...>` or `dyn`, is the JSON array length (`_write_json_list_size`, `_json_array_source(require_list=True)`; `is_jsonb=False` gives PostgreSQL `json_array_length`).
- Conditionals (conformance SPEC.md, "Conditionals"): `c ? a : b` is `CASE c WHEN TRUE THEN a WHEN FALSE THEN b END` on every dialect, `c` written by `_visit_predicate` (below the top), so the conditional is NULL where `c` is. The CASE (condition and branches) and the operands of a comparison (`_write_relation`) are values: `_value_depth` is above zero while they are written, and on OpenSearch `_write_exists_as_field_predicate` raises for an `exists()` over a field there (over a list literal it is allowed). `string(bool)` keeps `CASE WHEN x THEN 'true' WHEN NOT x THEN 'false' END`.
- `_is_empty_list_literal` is true for `[]` and for `map()`/`filter()` of it, so what is done with them is written as for `[]`.
- Where `Dialect.pushes_negation_down()` (OpenSearch, whose `NOT` is a `must_not` that selects missing fields), `!x` goes through `_visit_negated`: De Morgan (a disjunction that is an operand of `AND`, tracked in `_and_operands`, is parenthesized), `_write_relation(negated=True)` with the inverse operator, `x IN (a, b)` → `x != a AND x != b` (`_write_negated_in`), a boolean column → `write_bool_comparison(False)`, the `write_negated_*` hooks for `contains`/`matches` and `negated=True` for `write_starts_with`/`write_ends_with`, `NOT` before a scalar-list `exists()`; anything else raises. `x == true` etc. always go through `Dialect.write_bool_comparison` (default `IS [NOT] TRUE/FALSE`).
- Where `Dialect.exists_as_field_predicate()` (OpenSearch), `_write_exists_as_field_predicate` replaces the subquery: a list literal is the `OR` of the predicate with each element substituted (`_substitute_ident`); otherwise the predicate must be one `== < <= > >=` comparison of the element (or `v.a.b`) with a string/number literal (`_element_comparison`, mirrored so the list is on the left) over a field path. Scalar vs object list comes from the schema (`_list_element_kind`: `element_type` json/jsonb/nested or a `schema` is objects, other typed fields scalars, a mapping provider's scalar field is a multi-valued field) and, for an untyped JSON list, from the predicate. A JSON-held list compared with a number is a JSON number. `all()` and everything else raise.
- Unary minus of a non-literal goes through `Dialect.write_unary_minus` (OpenSearch `0 - x`); as an arithmetic operand it is parenthesized when the dialect's form is more than one term (`_unary_minus_is_compound`, probed like accessors). `Dialect.casts_index_of_offset_sum()` writes a non-literal `indexOf` offset with `write_substring_int` in the sum too.
- Identifiers and `table.field` names are validated by `Dialect.validate_column_name` (default: the shared `_utils.validate_field_name`; OpenSearch: its own regex and reserved words). JSON keys keep the shared validator.
- Error types use dual messaging pattern to prevent information disclosure (CWE-209)
- `validate_schema` parameter: opt-in strict validation on `convert()`/`convert_parameterized()`/`analyze()`. Validates `table.field` references exist in schemas; skips comprehension variables, bare identifiers, and nested JSON keys beyond the first field. Raises `InvalidSchemaError` (with dual messaging). Requires schemas to be provided.
- `json_variables` parameter: opt-in declaration that named CEL variables are flat JSONB columns. Field access (dot or bracket) emits dialect-specific JSON extraction. Takes precedence over schema-declared JSON. Comprehension iter vars shadow `json_variables` (collisions are not treated as JSON inside the comprehension body).
- `column_aliases` parameter: maps CEL identifier names to SQL column names. The alias is validated against the dialect's identifier rules; the original CEL name remains the schema key (alias is output-only).
- `param_start_index` parameter (only on `convert_parameterized()`): shifts the placeholder counter so the first parameter is `$N` / `@pN` instead of `$1` / `@p1`. Values < 1 are clamped to 1. Positional-`?` dialects (MySQL, SQLite, Spark) ignore the index in placeholder text but still preserve parameter ordering.
- `format()` is dispatched per-dialect via `Dialect.write_format`: PostgreSQL/BigQuery emit `FORMAT(...)`, SQLite/DuckDB emit `printf(...)`, Apache Spark emits `format_string(...)`, MySQL raises `UnsupportedDialectFeatureError`.
- Ruff for linting, mypy strict for type checking, line length 100, target Python 3.12+
