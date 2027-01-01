"""Conformance suite v0.34.0: membership in a dyn value, list indexes that
read nothing, computed indexes into a JSON list, and list steps told from
keys by type."""

from __future__ import annotations

from io import StringIO

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import (
    InvalidArgumentsError,
    InvalidFieldNameError,
    MaxDepthExceededError,
    UnsupportedDialectFeatureError,
)
from pycel2sql.dialect._base import (
    Dialect,
    json_computed_step,
    json_list_step,
    json_path,
)
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

DYN = {"tree": "dyn"}
AGE = {"people": Schema([FieldSchema("age", "bigint")])}
ALL: list[Dialect] = [
    PostgresDialect(),
    MySQLDialect(),
    SQLiteDialect(),
    DuckDBDialect(),
    BigQueryDialect(),
    SparkDialect(),
]


def _base(w: StringIO) -> None:
    w.write("tree")


@pytest.mark.parametrize("dialect", ALL, ids=lambda d: type(d).__name__)
def test_key_shaped_like_a_step_is_a_key(dialect: Dialect) -> None:
    # A step is told from a key by its type: the text "[0]" as a key is
    # refused as a key, in every public helper that writes one.
    w = StringIO()
    with pytest.raises(InvalidFieldNameError):
        dialect.write_json_field_access(w, lambda: _base(w), "[0]", True)
    with pytest.raises(InvalidFieldNameError):
        dialect.write_json_path_existence(w, True, lambda: _base(w), ["rows", "[0]", "a"])
    with pytest.raises(InvalidFieldNameError):
        json_path(["rows", "[0]"])


def test_a_typed_step_is_an_index() -> None:
    assert json_path(["rows", json_list_step(0), "a"]) == "$.rows[0].a"
    with pytest.raises(ValueError):
        json_list_step(-1)
    with pytest.raises(ValueError):
        json_list_step(2**31)
    # A computed step has no literal path.
    with pytest.raises(ValueError):
        json_path(["rows", json_computed_step(lambda: None)])


@pytest.mark.parametrize("dialect", ALL, ids=lambda d: type(d).__name__)
def test_key_in_brackets_refused_in_cel(dialect: Dialect) -> None:
    with pytest.raises(InvalidFieldNameError):
        convert('tree["[0]"] == "x"', dialect=dialect, json_variables=DYN)


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        ('tree.rows[1u].a.b == "r"', "tree->'rows'->1->'a'->>'b' = 'r'"),
        ('tree.rows[1.0].a.b == "r"', "tree->'rows'->1->'a'->>'b' = 'r'"),
        ('tree.rows[-1].a.b == "s"', "NULL = 's'"),
        ('tree.rows[1.5].a.b == "s"', "NULL = 's'"),
        ('tree.rows[18446744073709551615u].a.b == "s"', "NULL = 's'"),
        (
            '!(tree.rows[-1].a.b == "s")',
            "NOT (CASE WHEN jsonb_typeof(NULL) = 'null' THEN FALSE ELSE NULL = 's' END)",
        ),
        ("has(tree.rows[-1].a.b)", "NULL"),
    ],
)
def test_literal_indexes(cel: str, want: str) -> None:
    assert convert(cel, json_variables=DYN) == want


def test_opensearch_refuses_an_index_that_reads_nothing() -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert('tree.rows[-1].a == "s"', dialect=OpenSearchDialect(), json_variables=DYN)


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (
            PostgresDialect(),
            "CASE WHEN jsonb_typeof(tree->'labels') = 'array' THEN tree->'labels'->>"
            "(CASE WHEN age - 29 BETWEEN 0 AND 2147483647 THEN CAST(age - 29 AS INTEGER) END)"
            " END = 'y'",
        ),
        (
            SQLiteDialect(),
            "json_extract(tree, '$.labels[' || (CASE WHEN age - 29 BETWEEN 0 AND 2147483647"
            " THEN age - 29 END) || ']') = 'y'",
        ),
        (
            BigQueryDialect(),
            "JSON_VALUE(JSON_QUERY_ARRAY(tree, '$.labels')[SAFE_OFFSET(CASE WHEN age - 29"
            " BETWEEN 0 AND 2147483647 THEN age - 29 END)]) = 'y'",
        ),
    ],
)
def test_computed_int_index(dialect: Dialect, want: str) -> None:
    assert (
        convert(
            'tree.labels[age - 29] == "y"', dialect=dialect, json_variables=DYN, schemas=AGE
        )
        == want
    )


def test_computed_json_index_mysql() -> None:
    assert convert('tree.labels[tree.n] == "y"', dialect=MySQLDialect(), json_variables=DYN) == (
        "CASE WHEN JSON_TYPE(tree->'$.labels') = 'ARRAY' THEN JSON_UNQUOTE(JSON_EXTRACT(tree,"
        " CONCAT('$.labels[', CASE WHEN JSON_TYPE(tree->'$.n') IN ('INTEGER', 'UNSIGNED INTEGER',"
        " 'DOUBLE', 'DECIMAL') THEN CASE WHEN (tree->>'$.n') + 0 BETWEEN 0 AND 2147483647 AND"
        " (tree->>'$.n') + 0 = FLOOR((tree->>'$.n') + 0) THEN CAST((tree->>'$.n') + 0 AS SIGNED)"
        " END END, ']'))) END = 'y'"
    )


def test_string_index_stays_a_key() -> None:
    # An index of CEL type string is a key of a map, no list step.
    out = convert('tree.rows[name] == "y"', json_variables=DYN)
    assert "BETWEEN" not in out


def test_computed_index_parameterized() -> None:
    result = convert_parameterized(
        'tree.labels[age - 29] == "y"', json_variables=DYN, schemas=AGE
    )
    assert result.sql.count("BETWEEN 0 AND 2147483647") == 1
    assert "y" in result.parameters


def test_nested_computed_indexes_stop_at_the_output_limit() -> None:
    # Each level writes its index more than once; the output limit stops the
    # growth.
    cel = "tree.n"
    for _ in range(30):
        cel = f"tree.rows[{cel}]"
    with pytest.raises(Exception) as info:
        convert(f'{cel} == "x"', json_variables=DYN)
    assert type(info.value).__name__ in ("MaxOutputLengthExceededError", "MaxDepthExceededError")


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (
            PostgresDialect(),
            "CASE jsonb_typeof(tree->'q') WHEN 'array' THEN 'a' = ANY(ARRAY(SELECT"
            " jsonb_array_elements_text(tree->'q'))) WHEN 'object' THEN tree->'q'->'a'"
            " IS NOT NULL END",
        ),
        (
            DuckDBDialect(),
            "CASE json_type(tree->'q') WHEN 'ARRAY' THEN EXISTS (SELECT 1 FROM"
            " json_each(tree->'q') WHERE json_extract_string(value, '$') = 'a') WHEN 'OBJECT'"
            " THEN list_contains(json_keys(tree->'q'), 'a') END",
        ),
    ],
)
def test_in_over_a_dyn_value(dialect: Dialect, want: str) -> None:
    assert convert('"a" in tree.q', dialect=dialect, json_variables=DYN) == want


def test_bad_index_elsewhere_is_refused() -> None:
    with pytest.raises(InvalidArgumentsError):
        convert('"x" in tree.rows[-1]', json_variables=DYN)


def test_spark_refuses_in_over_a_trailing_index() -> None:
    # A string element holding JSON text reads as that text (key_chains/index_in).
    with pytest.raises(UnsupportedDialectFeatureError):
        convert('"c" in tree.grid[1]', dialect=SparkDialect(), json_variables=DYN)


def test_size_of_an_element() -> None:
    assert convert("size(tree.grid[0]) == 2", json_variables=DYN) == (
        "jsonb_array_length(CASE WHEN jsonb_typeof(tree->'grid') = 'array' THEN"
        " tree->'grid'->0 END) = 2"
    )


def test_json_index_wins_over_a_table_of_the_same_name() -> None:
    # A JSON variable named as a table whose column n is an int: tree.n is
    # still read from JSON.
    schemas = {"tree": Schema([FieldSchema("n", "bigint")])}
    out = convert('tree.rows[tree.n] == "x"', schemas=schemas, json_variables=DYN)
    assert "jsonb_typeof(tree->'n') = 'number'" in out


# Review follow-ups (the Copilot findings on the Rust port's v0.34 PR).


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (
            PostgresDialect(),
            "EXISTS (SELECT 1 FROM jsonb_array_elements(tree->'rows') AS r WHERE CASE"
            " jsonb_typeof(r) WHEN 'array' THEN 'q' = ANY(ARRAY(SELECT"
            " jsonb_array_elements_text(r))) WHEN 'object' THEN r->'q' IS NOT NULL END)",
        ),
        (
            DuckDBDialect(),
            "EXISTS (SELECT 1 FROM UNNEST(CAST(tree->'rows' AS JSON[])) AS _t(r) WHERE CASE"
            " json_type(r) WHEN 'ARRAY' THEN EXISTS (SELECT 1 FROM json_each(r) WHERE"
            " json_extract_string(value, '$') = 'q') WHEN 'OBJECT' THEN"
            " list_contains(json_keys(r), 'q') END)",
        ),
    ],
)
def test_membership_in_the_loop_element_is_dyn(dialect: Dialect, want: str) -> None:
    # 1. The element itself is a dyn JSON value, read as JSON.
    assert convert('tree.rows.exists(r, "q" in r)', dialect=dialect, json_variables=DYN) == want


@pytest.mark.parametrize("cel", ['tree.rows.exists(r, "q" in r)', 'tree.rows.exists(r, !("q" in r))'])
def test_spark_refuses_membership_in_the_loop_element(cel: str) -> None:
    # 2. A string element holding JSON text reads as an object on Spark.
    with pytest.raises(UnsupportedDialectFeatureError):
        convert(cel, dialect=SparkDialect(), json_variables=DYN)


def test_sqlite_membership_in_the_loop_element_tests_its_type() -> None:
    # 3. r.type, never json_type(r.value), which parses a string's text.
    assert convert(
        'tree.rows.exists(r, has(r.a) || "a" in r)', dialect=SQLiteDialect(), json_variables=DYN
    ) == (
        "EXISTS (SELECT 1 FROM json_each(json_extract(tree, '$.rows')) AS r WHERE CASE WHEN"
        " r.type = 'object' THEN json_type(r.value, '$.a') IS NOT NULL END OR CASE r.type"
        " WHEN 'array' THEN EXISTS (SELECT 1 FROM json_each(r.value) WHERE value = 'a')"
        " WHEN 'object' THEN EXISTS (SELECT 1 FROM json_each(r.value) WHERE key = 'a') END)"
    )


KEY_COLUMNS = {"t": Schema([FieldSchema("key", "text"), FieldSchema("value", "text")])}


@pytest.mark.parametrize(
    ("dialect", "cel", "want"),
    [
        (
            SQLiteDialect(),
            "key in tree.page",
            "CASE json_type(tree, '$.page') WHEN 'array' THEN COALESCE(key IN (SELECT value"
            " FROM json_each(json_extract(tree, '$.page')) WHERE value IS NOT NULL), FALSE)"
            " WHEN 'object' THEN COALESCE(key IN (SELECT key FROM json_each(json_extract(tree,"
            " '$.page')) WHERE key IS NOT NULL), FALSE) END",
        ),
        (
            DuckDBDialect(),
            "value in tree.page",
            "CASE json_type(tree->'page') WHEN 'ARRAY' THEN COALESCE(value IN (SELECT"
            " json_extract_string(value, '$') FROM json_each(tree->'page') WHERE"
            " json_extract_string(value, '$') IS NOT NULL), FALSE) WHEN 'OBJECT' THEN"
            " COALESCE(list_contains(json_keys(tree->'page'), value), FALSE) END",
        ),
    ],
)
def test_outer_column_named_like_json_each_is_not_shadowed(
    dialect: Dialect, cel: str, want: str
) -> None:
    # 4. A bare column key or value is written outside the json_each subquery.
    assert convert(cel, dialect=dialect, json_variables=DYN, schemas=KEY_COLUMNS) == want


def test_column_alias_named_like_json_each_is_not_shadowed() -> None:
    out = convert(
        "k in tree.page", dialect=SQLiteDialect(), json_variables=DYN, column_aliases={"k": "key"}
    )
    assert "WHERE key = key" not in out and "COALESCE(key IN (SELECT key FROM json_each(" in out


def test_depth_through_a_computed_index() -> None:
    # 5. The chain inside the index counts toward max_depth.
    cel = "tree.rows[tree.n" + ".a" * 110 + '].b == "x"'
    with pytest.raises(MaxDepthExceededError):
        convert(cel, json_variables=DYN)


@pytest.mark.parametrize("index", ["1u", "1.0", "tree.n", "-1", "1.5"])
def test_depth_in_has_after_an_index(index: str) -> None:
    # 6. has() through any kind of index is held to max_depth.
    with pytest.raises(MaxDepthExceededError):
        convert(f"has(tree.a.b[{index}].c)", json_variables=DYN, max_depth=3)



# Copilot review of the Python PR, and the cross-library items.

def test_json_value_in_a_dyn_value_takes_the_case() -> None:
    # 1 / L: the CASE follows the list's type, whatever the value is.
    assert convert('doc.k in doc.o', json_variables={"doc": "dyn"}) == (
        "CASE WHEN doc->>'k' IS NOT NULL THEN CASE jsonb_typeof(doc->'o') WHEN 'array' THEN"
        " doc->>'k' = ANY(ARRAY(SELECT jsonb_array_elements_text(doc->'o'))) WHEN 'object'"
        " THEN doc->'o'->(doc->>'k') IS NOT NULL END END"
    )


@pytest.mark.parametrize("dialect", [SQLiteDialect(), DuckDBDialect()], ids=lambda d: type(d).__name__)
def test_method_on_a_bare_column_is_not_shadowed(dialect: Dialect) -> None:
    # 2 / K: LOWER(key) still names key.
    out = convert(
        "key.lowerAscii() in tree.page", dialect=dialect, json_variables=DYN, schemas=KEY_COLUMNS
    )
    assert "= LOWER(key)" not in out and "COALESCE(LOWER(key) IN (SELECT" in out


def test_index_that_is_a_json_column_is_refused() -> None:
    # 3 / M: never a bare NULL index.
    schemas = {"t": Schema([FieldSchema("n", "jsonb", is_json=True, is_jsonb=True)])}
    for dialect in ALL:
        with pytest.raises(UnsupportedDialectFeatureError):
            convert('tree.labels[t.n] == "x"', dialect=dialect, json_variables=DYN, schemas=schemas)


def test_compound_key_is_parenthesized_on_postgres() -> None:
    # 4 / B: -> binds more tightly than ||.
    assert convert('"a" + "b" in tree', json_variables=DYN).endswith(
        "WHEN 'object' THEN tree->('a' || 'b') IS NOT NULL END"
    )
    result = convert_parameterized('"a" + "b" in tree', json_variables=DYN)
    assert "tree->($3 || $4)::text IS NOT NULL" in result.sql
    # A simple key is unchanged.
    assert convert('"a" in tree', json_variables=DYN).endswith("THEN tree->'a' IS NOT NULL END")
    assert "tree->$2::text IS NOT NULL" in convert_parameterized('"a" in tree', json_variables=DYN).sql


@pytest.mark.parametrize("dialect", [SQLiteDialect(), DuckDBDialect()], ids=lambda d: type(d).__name__)
@pytest.mark.parametrize("column", ["key", "value"])
def test_null_outer_column_is_false(dialect: Dialect, column: str) -> None:
    # 5, 6 / J: COALESCE to FALSE, as the EXISTS form was.
    out = convert(f"!({column} in tree.page)", dialect=dialect, json_variables=DYN, schemas=KEY_COLUMNS)
    assert f"COALESCE({column} IN (SELECT" in out and out.count(", FALSE)") == 2


def test_cross_library_items_already_held() -> None:
    # A: a typed JSON index goes through the number index writer.
    out = convert('tree.labels[m.one] == "x"', json_variables={"tree": "dyn", "m": "int"})
    assert "jsonb_typeof(m->'one') = 'number'" in out
    # C: a json column writes json_typeof.
    schemas = {"t": Schema([FieldSchema("j", "json", is_json=True, is_jsonb=False)])}
    out = convert('"a" in t.j.x', schemas=schemas)
    assert "jsonb_typeof" not in out and "json_typeof(t.j->'x')" in out
    # D: size() of a string element stays a string length.
    out = convert("size(d.labels[0]) == 1", json_variables={"d": "list<string>"})
    assert out.startswith("LENGTH(")
    # E: an index computed from a JSON read in index form, as in field form.
    assert convert('tree.rows[tree["n"]]["a"]["b"] == "x"', json_variables=DYN) == convert(
        'tree.rows[tree.n].a.b == "x"', json_variables=DYN
    )
    # F: has() through a computed index on a loop element keeps the element check.
    cel = "tree.rows.exists(r, has(r.children[age].a.b))"
    assert "r.type = 'object'" in convert(
        cel, dialect=SQLiteDialect(), json_variables=DYN, schemas=AGE
    )
    with pytest.raises(UnsupportedDialectFeatureError):
        convert(cel, dialect=SparkDialect(), json_variables=DYN, schemas=AGE)


def test_postgres_key_read_from_json_is_parenthesized() -> None:
    # N: any right operand of -> that is not a literal is parenthesized.
    out = convert("tree.a in page", json_variables={"tree": "dyn", "page": "dyn"})
    assert "page->(tree->>'a') IS NOT NULL" in out
    out = convert("key in tree.page", json_variables=DYN, schemas=KEY_COLUMNS)
    assert "tree->'page'->(key) IS NOT NULL" in out


@pytest.mark.parametrize("dialect", [PostgresDialect(), BigQueryDialect()], ids=lambda d: type(d).__name__)
def test_missing_sought_value_stays_null_in_the_array_branch(dialect: Dialect) -> None:
    # O: the array branch's COALESCE sits inside the test that the value is
    # there, so !(tree.k in tree.o) with tree.k missing is NULL.
    out = convert("!(tree.k in tree.o)", dialect=dialect, json_variables=DYN)
    guard = out.index("IS NOT NULL THEN CASE")
    assert guard < out.index("COALESCE(")


P_CEL = 'tree.rows.exists(r, r == "x" || "q" in r)'


@pytest.mark.parametrize(
    ("dialect", "scalar"),
    [
        (PostgresDialect(), "(r #>> '{}') = 'x'"),
        (MySQLDialect(), "r.value->>'$' = 'x'"),
        (DuckDBDialect(), "json_extract_string(r, '$') = 'x'"),
        (BigQueryDialect(), "JSON_VALUE(r) = 'x'"),
        (SQLiteDialect(), "r.value = 'x'"),
    ],
    ids=lambda v: type(v).__name__ if isinstance(v, Dialect) else "",
)
def test_loop_element_as_scalar_and_in_membership(dialect: Dialect, scalar: str) -> None:
    # P: an element held as JSON for membership is its text as a scalar.
    out = convert(P_CEL, dialect=dialect, json_variables=DYN)
    assert scalar in out
    # Membership and key reads still take the element as JSON.
    if isinstance(dialect, PostgresDialect):
        assert "jsonb_typeof(r)" in out
        number = convert("tree.rows.exists(r, r.a == 1 || r > 3)", json_variables=DYN)
        assert "((r #>> '{}'))::numeric > 3" in number
        assert "r->>'a'" in number


@pytest.mark.parametrize("name", ["rowid", "_rowid_", "oid", "ROWID"])
def test_sqlite_row_id_names_are_kept_outside_json_each(name: str) -> None:
    # R: json_each also has rowid, _rowid_ and oid.
    schemas = {"t": Schema([FieldSchema(name, "text")])}
    out = convert(f"{name} in tree.page", dialect=SQLiteDialect(), json_variables=DYN, schemas=schemas)
    assert f"COALESCE({name} IN (SELECT" in out
    assert f"WHERE value = {name}" not in out


def test_nested_membership_in_the_sought_value_is_bounded() -> None:
    # Q: the column probe reads the AST; conversion time follows the output,
    # which the output limit stops early.
    cel = '"q"'
    for i in range(14):
        cel = f'(({cel} in tree.p{i}) ? key : "n")'
    schemas = {"t": Schema([FieldSchema("key", "text")])}
    with pytest.raises(Exception) as err:
        convert(f"{cel} in tree.page", dialect=SQLiteDialect(), json_variables=DYN, schemas=schemas)
    assert type(err.value).__name__ == "MaxOutputLengthExceededError"


def test_depth_counts_through_a_computed_index_in_the_membership_list() -> None:
    # S: a deep index inside the list of a membership is counted.
    deep = "tree.n" + " + 1" * 120
    for dialect in ALL:
        with pytest.raises(MaxDepthExceededError):
            convert(f'"x" in tree.rows[{deep}].b', dialect=dialect, json_variables=DYN)


def test_parenthesized_index_read_from_json_is_a_computed_index() -> None:
    # A computed index in parentheses takes the JSON-number checks, as
    # without them; it was written as a native subscript.
    for dialect in ALL:
        assert convert('tree.rows[(tree.n)] == "x"', dialect=dialect, json_variables=DYN) == convert(
            'tree.rows[tree.n] == "x"', dialect=dialect, json_variables=DYN
        )
        assert convert('"x" in tree.rows[((tree.n))].b', dialect=dialect, json_variables=DYN) == convert(
            '"x" in tree.rows[tree.n].b', dialect=dialect, json_variables=DYN
        )


def test_null_column_is_in_no_map() -> None:
    # A NULL column sought in a map is FALSE (MySQL object branch, Spark map
    # branch); MySQL's list branch keeps JSON_OVERLAPS, as CEL's null in
    # [null] is true.
    schemas = {"t": Schema([FieldSchema("name", "text")])}
    out = convert("t.name in tree.a", dialect=MySQLDialect(), json_variables=DYN, schemas=schemas)
    assert "JSON_OVERLAPS(JSON_ARRAY(t.name), tree->'$.a')" in out
    assert (
        "COALESCE(t.name MEMBER OF(JSON_KEYS(tree->'$.a')), CASE WHEN tree->'$.a' IS NOT NULL"
        " THEN FALSE END)"
    ) in out
    out = convert("t.name in tree.a", dialect=SparkDialect(), json_variables=DYN, schemas=schemas)
    assert "COALESCE(map_contains_key(" in out
    assert "IS NOT NULL THEN FALSE END)" in out
    # A literal keeps the pinned forms.
    out = convert('"q" in tree.a', dialect=MySQLDialect(), json_variables=DYN)
    assert "COALESCE" not in out


ITEMS = {
    "t": Schema([FieldSchema("items", "jsonb", is_json=True, repeated=True, element_type="jsonb")])
}


@pytest.mark.parametrize(
    ("dialect", "raw"),
    [
        (PostgresDialect(), "ARRAY(SELECT i FROM json_array_elements(t.items) AS i)"),
        (DuckDBDialect(), "ARRAY(SELECT i FROM UNNEST(CAST(t.items AS JSON[])) AS _t(i))"),
        (MySQLDialect(), "JSON_ARRAYAGG(i.value)"),
        (BigQueryDialect(), "ARRAY(SELECT i FROM UNNEST(JSON_QUERY_ARRAY(t.items)) AS i)"),
    ],
    ids=lambda v: type(v).__name__ if isinstance(v, Dialect) else "",
)
def test_identity_map_keeps_json_elements(dialect: Dialect, raw: str) -> None:
    # The text of a loop element is for comparisons only: map(i, i) over a
    # list of objects gives the JSON elements, as before.
    out = convert("t.items.map(i, i).size() > 0", dialect=dialect, schemas=ITEMS)
    assert raw in out
    out = convert('t.items.map(i, i.sku == "a" ? i : i).size() > 0', dialect=dialect, schemas=ITEMS)
    assert "#>>" not in out and "json_extract_string(i" not in out
    assert "JSON_VALUE(i)" not in out and "i.value->>'$'" not in out


def test_bigquery_int_index_from_a_json_variable_is_cast_to_int64() -> None:
    # SAFE_OFFSET takes no FLOAT64: an int read from a JSON variable in the
    # index arithmetic is cast to INT64.
    out = convert(
        'tree.labels[m.n + 1] == "x"',
        dialect=BigQueryDialect(),
        json_variables={"tree": "dyn", "m": "int"},
    )
    assert "SAFE_OFFSET(CASE WHEN CAST(JSON_VALUE(m, '$.n') AS INT64) + 1 BETWEEN" in out
    assert "FLOAT64" not in out
