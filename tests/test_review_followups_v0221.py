"""Review follow-ups to conformance suite v0.22.1: duration totals in integer
division on DuckDB and PostgreSQL, the Spark filter() guard of a filter()
chain, and an element of a typed list in a JSON variable (a number where the
list holds numbers; parenthesized right of || on PostgreSQL). Also pins forms the review of other ports found wrong and this
library already writes right: a concatenation written more than once keeps
its NULL guard, a schema field joined with an empty list stays NULL, and an
empty concatenation does not hide a map()/filter() operand or the NULL guard
of a membership test."""

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import UnsupportedDialectFeatureError
from pycel2sql.dialect.bigquery import BigQueryDialect
from pycel2sql.dialect.duckdb import DuckDBDialect
from pycel2sql.dialect.mysql import MySQLDialect
from pycel2sql.dialect.postgres import PostgresDialect
from pycel2sql.dialect.spark import SparkDialect
from pycel2sql.dialect.sqlite import SQLiteDialect
from pycel2sql.schema import FieldSchema, Schema

_SCHEMAS = {
    "t": Schema(
        [
            FieldSchema(name="string_list", type="text", repeated=True),
            FieldSchema(name="matrix", type="text", repeated=True, dimensions=2),
            FieldSchema(name="page", type="jsonb", is_json=True),
            FieldSchema(name="created_at", type="timestamp"),
            FieldSchema(name="updated_at", type="timestamp"),
        ]
    ),
    "product": Schema([FieldSchema(name="sizes", type="text", repeated=True)]),
}
_JSON = {"page": "string"}


def _sql(cel: str, dialect) -> str:
    return convert(cel, dialect=dialect, schemas=_SCHEMAS, json_variables=_JSON)


# ---- Duration totals in integer / and % ----

_DUCK_30S = "epoch_us(INTERVAL 30 SECOND) // 1000000"
_PG_30S = "TRUNC(EXTRACT(EPOCH FROM INTERVAL '30 SECOND'))"


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        # epoch_us(d) // N is a BIGINT already (conformance v0.23.0): no
        # cast, and the division is parenthesized as an operand.
        (
            'duration("30s").getSeconds() / 4 == 7',
            f"({_DUCK_30S}) // 4 = 7",
        ),
        (
            'duration("30s").getSeconds() % 4 == 2',
            f"MOD({_DUCK_30S}, 4) = 2",
        ),
        (
            'duration("90m").getMinutes() / 4 == 22',
            "(epoch_us(INTERVAL 90 MINUTE) // 60000000) // 4 = 22",
        ),
        (
            "(updated_at - created_at).getSeconds() / 4 == 18",
            "(epoch_us(updated_at - created_at) // 1000000) // 4 = 18",
        ),
        (
            '(duration("30s").getSeconds() % 4) / 2 == 1',
            f"(MOD({_DUCK_30S}, 4)) // 2 = 1",
        ),
        ('duration("30s").getSeconds() == 30', f"{_DUCK_30S} = 30"),
        ('duration("30s").getSeconds() * 2 == 60', f"({_DUCK_30S}) * 2 = 60"),
        # 1001 ms is exact: EXTRACT(EPOCH ...) was a DOUBLE and gave 1000.
        (
            'duration("1001ms").getMilliseconds() == 1001',
            "epoch_us(INTERVAL 1001 MILLISECOND) // 1000 = 1001",
        ),
        # A timestamp accessor is a BIGINT on DuckDB already.
        ("created_at.getSeconds() / 4 == 1", "EXTRACT(SECOND FROM created_at) // 4 = 1"),
    ],
)
def test_duckdb_duration_total_in_integer_division(cel: str, want: str) -> None:
    assert _sql(cel, DuckDBDialect()) == want


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        ('duration("30s").getSeconds() / 4 == 7', f"CAST({_PG_30S} AS BIGINT) / 4 = 7"),
        # TRUNC(...) is a numeric there; % casts it as / does.
        ('duration("30s").getSeconds() % 4 == 2', f"MOD(CAST({_PG_30S} AS BIGINT), 4) = 2"),
        (
            '(duration("30s").getSeconds() % 4) / 2 == 1',
            f"(MOD(CAST({_PG_30S} AS BIGINT), 4)) / 2 = 1",
        ),
        ('duration("30s").getSeconds() == 30', f"{_PG_30S} = 30"),
    ],
)
def test_postgres_duration_total_in_integer_division(cel: str, want: str) -> None:
    assert _sql(cel, PostgresDialect()) == want


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        # Already integers: no cast.
        (
            BigQueryDialect(),
            "MOD(DIV(UNIX_MICROS(TIMESTAMP_MICROS(0) + INTERVAL 30 SECOND), 1000000), 4) = 2",
        ),
        (
            SparkDialect(),
            "MOD(unix_micros(timestamp_micros(0) + INTERVAL 30 SECOND) div 1000000, 4) = 2",
        ),
    ],
)
def test_integer_duration_totals_are_not_cast(dialect, want: str) -> None:
    assert _sql('duration("30s").getSeconds() % 4 == 2', dialect) == want


def test_duration_total_cast_parameterized() -> None:
    result = convert_parameterized(
        'duration("30s").getSeconds() / 4 == 7',
        dialect=DuckDBDialect(),
        schemas=_SCHEMAS,
    )
    assert result.sql == f"({_DUCK_30S}) // $1 = $2"
    assert result.parameters == [4, 7]


# ---- Spark: a filter() chain is guarded where its own predicate can fail ----

_TITLE = "get_json_object(page, '$.title')"
_NE_TITLE = f"CASE WHEN {_TITLE} IS NOT NULL THEN NOT (x <=> {_TITLE}) END"
_EMPTY = "CAST(array() AS ARRAY<STRING>)"


def _agg(lst: str, var: str, pred: str) -> str:
    """The single-pass filter() of conformance v0.23.0."""
    return (
        f"aggregate({lst}, {_EMPTY}, (__result__, {var}) -> CASE {pred}"
        f" WHEN TRUE THEN concat(__result__, array({var})) WHEN FALSE THEN __result__ END)"
    )


_NE_Y = f"CASE WHEN {_TITLE} IS NOT NULL THEN NOT (y <=> {_TITLE}) END"
_INNER = _agg("string_list", "x", _NE_TITLE)


def test_spark_filter_chain_guards_only_the_failing_predicate() -> None:
    # The outer filter()'s predicate has no failure test: it is not guarded,
    # and the inner filter() is written once.
    assert (
        _sql("string_list.filter(x, x != page.title).filter(y, true).size() == 0", SparkDialect())
        == f"array_size(filter({_INNER}, y -> TRUE)) = 0"
    )


def test_spark_filter_chain_guards_the_outer_predicate() -> None:
    assert (
        _sql("string_list.filter(x, true).filter(y, y != page.title).size() == 0", SparkDialect())
        == f"array_size({_agg('filter(string_list, x -> TRUE)', 'y', _NE_Y)}) = 0"
    )


def test_spark_filter_chain_guards_both_predicates() -> None:
    # Each list and predicate is written once: the SQL grows linearly.
    assert (
        _sql(
            "string_list.filter(x, x != page.title).filter(y, y != page.title).size() == 0",
            SparkDialect(),
        )
        == f"array_size({_agg(_INNER, 'y', _NE_Y)}) = 0"
    )


def test_spark_filter_chain_grows_linearly() -> None:
    # Three filters chained: the comprehension depth limit.
    lengths = []
    for n in range(1, 4):
        cel = "string_list" + ".filter(x, x != page.title)" * n + ".size() == 0"
        lengths.append(len(_sql(cel, SparkDialect())))
    steps = [b - a for a, b in zip(lengths, lengths[1:])]
    assert len(set(steps)) == 1, lengths


def test_spark_filter_chain_parameterized() -> None:
    result = convert_parameterized(
        'string_list.filter(x, x != page.title).filter(y, y != "a").size() == 0',
        dialect=SparkDialect(),
        schemas=_SCHEMAS,
        json_variables=_JSON,
    )
    assert result.sql.count("aggregate(") == 1
    assert result.parameters == ["a", 0]


# ---- Forms that keep their NULL guard (pinned) ----


def test_postgres_nested_size_keeps_the_guard_in_both_copies() -> None:
    concat = "CASE WHEN matrix IS NOT NULL THEN matrix || ARRAY[ARRAY['x', 'y']] END"
    assert (
        _sql('size(matrix + [["x","y"]]) == 2', PostgresDialect())
        == f"COALESCE(ARRAY_LENGTH({concat}, 1), CARDINALITY({concat})) = 2"
    )


def test_postgres_split_receiver_keeps_the_guard_in_every_copy() -> None:
    sql = _sql('(["x"] + string_list).join(",").split(" ", 2)[0] == "x"', PostgresDialect())
    guard = "CASE WHEN string_list IS NOT NULL THEN ARRAY['x'] || string_list END"
    assert sql.count("ARRAY['x'] || string_list") == 4
    assert sql.count(guard) == 4


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (PostgresDialect(), "CARDINALITY(product.sizes) = 0"),
        (MySQLDialect(), "JSON_LENGTH(product.sizes) = 0"),
        (SQLiteDialect(), "json_array_length(product.sizes) = 0"),
        (DuckDBDialect(), "array_length(product.sizes) = 0"),
    ],
)
def test_schema_field_with_empty_list_stays_null(dialect, want: str) -> None:
    # Never COALESCE(..., 0): a NULL list has no size.
    assert _sql("size(product.sizes + []) == 0", dialect) == want
    assert _sql("size([] + product.sizes) == 0", dialect) == want


_MY_FILTER = (
    "SELECT JSON_ARRAYAGG(x.value) FROM JSON_TABLE(string_list, '$[*]' COLUMNS(value TEXT"
    " PATH '$')) AS x WHERE NOT (x.value <=> 'unique')"
)
_DUCK_FILTER = "ARRAY(SELECT x FROM UNNEST(string_list) AS _t(x) WHERE x IS DISTINCT FROM 'unique')"


@pytest.mark.parametrize(
    ("dialect", "cel", "want"),
    [
        (
            MySQLDialect(),
            'size((string_list.filter(x, x != "unique") + []) + ["z"]) == 1',
            f"JSON_LENGTH(JSON_MERGE_PRESERVE(CASE WHEN string_list IS NOT NULL THEN"
            f" COALESCE((({_MY_FILTER})), JSON_ARRAY()) END, JSON_ARRAY('z'))) = 1",
        ),
        (
            DuckDBDialect(),
            'size((string_list.filter(x, x != "unique") + []) + ["z"]) == 1',
            f"array_length(CASE WHEN string_list IS NOT NULL THEN ({_DUCK_FILTER}) END"
            " || ['z']) = 1",
        ),
        (
            MySQLDialect(),
            'size(([] + string_list.filter(x, x != "unique")) + ["z"]) == 1',
            f"JSON_LENGTH(JSON_MERGE_PRESERVE(CASE WHEN string_list IS NOT NULL THEN"
            f" COALESCE((({_MY_FILTER})), JSON_ARRAY()) END, JSON_ARRAY('z'))) = 1",
        ),
        (
            MySQLDialect(),
            'size((true ? string_list.filter(x, x != "unique") + [] : []) + ["z"]) == 1',
            f"JSON_LENGTH(JSON_MERGE_PRESERVE(CASE TRUE WHEN TRUE THEN CASE WHEN string_list"
            f" IS NOT NULL THEN COALESCE(({_MY_FILTER}), JSON_ARRAY()) END WHEN FALSE THEN"
            " JSON_ARRAY() END, JSON_ARRAY('z'))) = 1",
        ),
        (
            DuckDBDialect(),
            'size((true ? string_list.filter(x, x != "unique") + [] : []) + ["z"]) == 1',
            f"array_length((CASE TRUE WHEN TRUE THEN CASE WHEN string_list IS NOT NULL THEN"
            f" {_DUCK_FILTER} END WHEN FALSE THEN [] END) || ['z']) = 1",
        ),
    ],
)
def test_empty_concatenation_keeps_the_comprehension_guard(dialect, cel: str, want: str) -> None:
    assert _sql(cel, dialect) == want


# ---- An element of a typed list in a JSON variable ----

_TYPED = {"nums_doc": "list<int>", "doc": "list<string>", "ratios": "list<double>"}


def _typed(cel: str, dialect) -> str:
    return convert(cel, dialect=dialect, schemas=_SCHEMAS, json_variables=_TYPED)


@pytest.mark.parametrize(
    ("dialect", "cel", "want"),
    [
        # Was nums_doc->'nums'->>0 = 1: text compared with an integer.
        (PostgresDialect(), "nums_doc.nums[0] == 1", "(CASE WHEN jsonb_typeof(nums_doc->'nums') = 'array' THEN nums_doc->'nums'->>0 END)::numeric = 1"),
        (PostgresDialect(), "nums_doc.nums[0] + 1 == 2", "(CASE WHEN jsonb_typeof(nums_doc->'nums') = 'array' THEN nums_doc->'nums'->>0 END)::numeric + 1 = 2"),
        (
            PostgresDialect(),
            "nums_doc.nums[0] / 2 == 0",
            "CAST(CASE WHEN jsonb_typeof(nums_doc->'nums') = 'array' THEN nums_doc->'nums'->>0 END AS BIGINT) / 2 = 0",
        ),
        (PostgresDialect(), "ratios.r[0] > 0.5", "(CASE WHEN jsonb_typeof(ratios->'r') = 'array' THEN ratios->'r'->>0 END)::numeric > 0.5"),
        (DuckDBDialect(), "nums_doc.nums[0] == 1", "(nums_doc->'nums'->>0)::DOUBLE = 1"),
        (MySQLDialect(), "nums_doc.nums[0] == 1", "(CASE WHEN JSON_TYPE(nums_doc->'$.nums') = 'ARRAY' THEN nums_doc->>'$.nums[0]' END) + 0 = 1"),
        (
            SQLiteDialect(),
            "nums_doc.nums[0] == 1",
            "(json_extract(nums_doc, '$.nums[0]')) + 0 = 1",
        ),
        # A string element stays text.
        (PostgresDialect(), 'doc.labels[0] == "a"', "CASE WHEN jsonb_typeof(doc->'labels') = 'array' THEN doc->'labels'->>0 END = 'a'"),
    ],
)
def test_typed_json_list_element_is_a_number(dialect, cel: str, want: str) -> None:
    assert _typed(cel, dialect) == want


@pytest.mark.parametrize(
    ("dialect", "cel", "want"),
    [
        # Was 'prefix' || doc->'labels'->>0, read as ('prefix' || doc)->...
        (
            PostgresDialect(),
            '"prefix" + doc.labels[0] == "prefixa"',
            "'prefix' || (CASE WHEN jsonb_typeof(doc->'labels') = 'array' THEN doc->'labels'->>0 END) = 'prefixa'",
        ),
        (
            PostgresDialect(),
            'doc.labels[0] + "x" == "ax"',
            "CASE WHEN jsonb_typeof(doc->'labels') = 'array' THEN doc->'labels'->>0 END || 'x' = 'ax'",
        ),
        (
            DuckDBDialect(),
            '"prefix" + doc.labels[0] == "prefixa"',
            "'prefix' || (doc->'labels'->>0) = 'prefixa'",
        ),
    ],
)
def test_json_list_element_right_of_concatenation(dialect, cel: str, want: str) -> None:
    assert _typed(cel, dialect) == want


# ---- Membership in a list joined with [] keeps the NULL guard (pinned) ----


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (
            SQLiteDialect(),
            "NOT (CASE WHEN string_list IS NOT NULL THEN 'a' IN (SELECT value FROM"
            " json_each(string_list)) END)",
        ),
        (
            DuckDBDialect(),
            "NOT (CASE WHEN string_list IS NOT NULL THEN 'a' = ANY(string_list) END)",
        ),
    ],
)
def test_membership_in_empty_concatenation_keeps_the_guard(dialect, want: str) -> None:
    assert _sql('!("a" in string_list + [])', dialect) == want
    assert _sql('!("a" in [] + string_list)', dialect) == want
    assert _sql('!("a" in string_list)', dialect) == want


def test_comprehension_over_empty_concatenation_keeps_the_guard() -> None:
    assert _sql('!(string_list + []).exists(x, x == "a")', SQLiteDialect()) == (
        "NOT (CASE WHEN (string_list) IS NOT NULL THEN EXISTS (SELECT 1 FROM"
        " json_each(string_list) AS x WHERE x.value = 'a') END)"
    )


# ---- A list held in JSON concatenated with a native list ----

_JSON_LISTS = {
    "product": Schema(
        [
            FieldSchema(
                name="notes", type="jsonb", is_json=True, is_jsonb=True, repeated=True,
                element_type="text",
            ),
            FieldSchema(name="aliases", type="json", is_json=True, repeated=True),
        ]
    ),
    "t": _SCHEMAS["t"],
}


def _json_lists(cel: str, dialect) -> str:
    return convert(
        cel, dialect=dialect, schemas=_JSON_LISTS, json_variables={"doc": "list<string>"}
    )


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        # Was product.notes || ARRAY['x']: PostgreSQL has no jsonb || text[].
        (
            PostgresDialect(),
            "CARDINALITY(CASE WHEN product.notes IS NOT NULL THEN ARRAY(SELECT"
            " jsonb_array_elements_text(product.notes)) || ARRAY['x'] END) = 1",
        ),
        (DuckDBDialect(), "array_length(CAST(product.notes AS VARCHAR[]) || ['x']) = 1"),
        (BigQueryDialect(), "ARRAY_LENGTH(JSON_VALUE_ARRAY(product.notes) || ['x']) = 1"),
        (
            SparkDialect(),
            "array_size(from_json(product.notes, 'ARRAY<STRING>') || array('x')) = 1",
        ),
        (MySQLDialect(), "JSON_LENGTH(JSON_MERGE_PRESERVE(product.notes, JSON_ARRAY('x'))) = 1"),
    ],
)
def test_repeated_json_column_in_concatenation(dialect, want: str) -> None:
    assert _json_lists('size(product.notes + ["x"]) == 1', dialect) == want


def test_json_column_of_json_type_in_concatenation() -> None:
    # No element_type: refused like a dyn variable since v0.24.0.
    with pytest.raises(UnsupportedDialectFeatureError):
        _json_lists('size(["x"] + product.aliases) == 1', PostgresDialect())


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (
            PostgresDialect(),
            "'y' = ANY(CASE WHEN doc->'labels' IS NOT NULL THEN ARRAY(SELECT"
            " jsonb_array_elements_text(doc->'labels')) || ARRAY['z'] END)",
        ),
        (DuckDBDialect(), "'y' = ANY((CAST(doc->'labels' AS VARCHAR[])) || ['z'])"),
        (
            BigQueryDialect(),
            "'y' IN UNNEST(JSON_VALUE_ARRAY(JSON_QUERY(doc, '$.labels')) || ['z'])",
        ),
        (
            MySQLDialect(),
            "JSON_OVERLAPS(JSON_ARRAY('y'), JSON_MERGE_PRESERVE(doc->'$.labels',"
            " JSON_ARRAY('z')))",
        ),
    ],
)
def test_json_key_list_in_concatenation(dialect, want: str) -> None:
    assert _json_lists('"y" in doc.labels + ["z"]', dialect) == want


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        # = ANY(NULL || ['z']) is false on DuckDB: NOT made it true.
        (
            '!("y" in string_list + ["z"])',
            "NOT (CASE WHEN string_list IS NOT NULL THEN 'y' = ANY(string_list || ['z']) END)",
        ),
        (
            '!("y" in doc.labels + ["z"])',
            "NOT (CASE WHEN (doc->'labels') IS NOT NULL THEN"
            " 'y' = ANY((CAST(doc->'labels' AS VARCHAR[])) || ['z']) END)",
        ),
        # A literal list needs no guard.
        ('!("y" in ["a"] + ["z"])', "NOT ('y' = ANY(['a'] || ['z']))"),
    ],
)
def test_duckdb_membership_in_concatenation_is_guarded(cel: str, want: str) -> None:
    assert _json_lists(cel, DuckDBDialect()) == want


# ---- JSON lists of numbers are refused in a concatenation ----

_NUMBER_LISTS = {
    "t": Schema(
        [
            FieldSchema(
                name="notes", type="jsonb", is_json=True, is_jsonb=True, repeated=True,
                element_type="text",
            ),
            FieldSchema(
                name="ids", type="jsonb", is_json=True, is_jsonb=True, repeated=True,
                element_type="bigint",
            ),
            FieldSchema(name="items", type="jsonb", is_json=True, is_jsonb=True, repeated=True),
        ]
    )
}
_NUMBER_VARS = {"nums_doc": "list<int>", "ratios": "list<double>", "doc": "list<string>"}


def _numbers(cel: str, dialect) -> str:
    return convert(cel, dialect=dialect, schemas=_NUMBER_LISTS, json_variables=_NUMBER_VARS)


@pytest.mark.parametrize(
    "dialect", [PostgresDialect(), DuckDBDialect(), BigQueryDialect(), SparkDialect()]
)
@pytest.mark.parametrize(
    "cel",
    [
        # A repeated JSON column of numbers (element_type bigint) is a typed
        # native array since v0.24.0, as a JSON variable's list of numbers is
        # since v0.23.0.
        "size(ids + [1]) == 2",
        "size(t.ids + [1]) == 2",
    ],
)
def test_json_list_of_numbers_in_concatenation_is_typed(dialect, cel: str) -> None:
    sql = _numbers(cel, dialect)
    assert any(t in sql for t in ("BIGINT[]", "INT64", "ARRAY<BIGINT>")), sql


def test_mysql_keeps_json_lists_of_numbers() -> None:
    assert _numbers("size(nums_doc.nums + [1]) == 2", MySQLDialect()) == (
        "JSON_LENGTH(JSON_MERGE_PRESERVE(nums_doc->'$.nums', JSON_ARRAY(1))) = 2"
    )


@pytest.mark.parametrize(
    "cel",
    [
        'size(doc.labels + ["x"]) == 2',
        'size(notes + ["x"]) == 2',
    ],
)
def test_json_lists_of_strings_are_converted(cel: str) -> None:
    assert "ARRAY(SELECT jsonb_array_elements_text(" in _numbers(cel, PostgresDialect())


def test_untyped_repeated_json_column_in_concatenation_is_refused() -> None:
    # No element type: refused like a dyn variable since v0.24.0.
    with pytest.raises(UnsupportedDialectFeatureError):
        _numbers('size(items + ["x"]) == 2', PostgresDialect())


# ---- A repeated JSON column named by itself ----


@pytest.mark.parametrize(
    ("dialect", "cel", "want"),
    [
        (
            PostgresDialect(),
            'size(notes + ["x"]) == 1',
            "CARDINALITY(CASE WHEN notes IS NOT NULL THEN ARRAY(SELECT"
            " jsonb_array_elements_text(notes)) || ARRAY['x'] END) = 1",
        ),
        (
            PostgresDialect(),
            '"y" in ["z"] + notes',
            "'y' = ANY(CASE WHEN notes IS NOT NULL THEN ARRAY['z'] || ARRAY(SELECT"
            " jsonb_array_elements_text(notes)) END)",
        ),
        (DuckDBDialect(), 'size(notes + ["x"]) == 1', "array_length(CAST(notes AS VARCHAR[]) || ['x']) = 1"),
        (
            DuckDBDialect(),
            '!("y" in notes + ["z"])',
            "NOT (CASE WHEN notes IS NOT NULL THEN 'y' = ANY(CAST(notes AS VARCHAR[]) || ['z']) END)",
        ),
        (
            MySQLDialect(),
            'size(notes + ["x"]) == 1',
            "JSON_LENGTH(JSON_MERGE_PRESERVE(notes, JSON_ARRAY('x'))) = 1",
        ),
    ],
)
def test_bare_repeated_json_column_in_concatenation(dialect, cel: str, want: str) -> None:
    assert _numbers(cel, dialect) == want
