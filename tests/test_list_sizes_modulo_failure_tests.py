"""Review follow-ups to conformance suite v0.21.0: the size of a concatenation
of lists of lists on PostgreSQL, an empty map()/filter() in a concatenation
on MySQL, % in integer division on SQLite, Spark's failure test F(e), JSON
ints in conditionals, and conditional durations in membership."""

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

_SCHEMAS = {
    "t": Schema(
        [
            FieldSchema(name="age", type="bigint"),
            FieldSchema(name="active", type="boolean"),
            FieldSchema(name="name", type="text"),
            FieldSchema(name="scores", type="bigint", repeated=True),
            FieldSchema(name="tags", type="text", repeated=True),
            FieldSchema(name="grid", type="bigint", repeated=True, dimensions=2),
            FieldSchema(
                name="rows",
                type="record",
                repeated=True,
                schema=[FieldSchema(name="name", type="text")],
            ),
        ]
    )
}


# ---- size() of a list of lists on PostgreSQL ----


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        (
            "size([[1, 2], [3, 4]] + [[5, 6]]) == 3",
            "COALESCE(ARRAY_LENGTH(ARRAY[ARRAY[1, 2], ARRAY[3, 4]] || ARRAY[ARRAY[5, 6]], 1), "
            "CARDINALITY(ARRAY[ARRAY[1, 2], ARRAY[3, 4]] || ARRAY[ARRAY[5, 6]])) = 3",
        ),
        (
            "size(grid + grid) == 4",
            "COALESCE(ARRAY_LENGTH(CASE WHEN grid IS NOT NULL AND grid IS NOT NULL THEN grid"
            " || grid END, 1), CARDINALITY(CASE WHEN grid IS NOT NULL AND grid IS NOT NULL THEN"
            " grid || grid END)) = 4",
        ),
        ("size(grid) == 2", "COALESCE(ARRAY_LENGTH(grid, 1), CARDINALITY(grid)) = 2"),
        # A list of scalars keeps CARDINALITY.
        (
            "size(scores + scores) == 4",
            "CARDINALITY(CASE WHEN scores IS NOT NULL AND scores IS NOT NULL THEN scores || scores"
            " END) = 4",
        ),
        ("size(scores) == 2", "CARDINALITY(scores) = 2"),
    ],
)
def test_postgres_list_of_lists_size(cel: str, want: str) -> None:
    assert convert(cel, dialect=PostgresDialect(), schemas=_SCHEMAS) == want


@pytest.mark.parametrize(
    ("function_form", "method_form"),
    [
        ("size(grid) == 2", "grid.size() == 2"),
        ("size(grid + grid) == 4", "(grid + grid).size() == 4"),
        ("size(scores) == 2", "scores.size() == 2"),
        ("size([[1, 2], [3, 4]] + [[5, 6]]) == 3", "([[1, 2], [3, 4]] + [[5, 6]]).size() == 3"),
        (
            "size((active ? [[1, 2]] : [[3, 4]]) + (active ? [[5, 6]] : [[7, 8]])) == 2",
            "((active ? [[1, 2]] : [[3, 4]]) + (active ? [[5, 6]] : [[7, 8]])).size() == 2",
        ),
    ],
)
def test_size_method_counts_as_size_function(function_form: str, method_form: str) -> None:
    """x.size() is written as size(x) is (the method form keeps CEL's
    parentheses around x, which change nothing)."""
    function_sql = convert(function_form, dialect=PostgresDialect(), schemas=_SCHEMAS)
    method_sql = convert(method_form, dialect=PostgresDialect(), schemas=_SCHEMAS)
    nested = "[[" in function_form or "grid" in function_form
    assert ("ARRAY_LENGTH(" in method_sql) == nested, method_sql
    assert ("ARRAY_LENGTH(" in function_sql) == nested, function_sql


def test_list_of_lists_in_conditional_branches() -> None:
    cel = "size((active ? [[1, 2]] : [[3, 4]]) + (active ? [[5, 6]] : [[7, 8]])) == 2"
    sql = convert(cel, dialect=PostgresDialect(), schemas=_SCHEMAS)
    # The NULL test of a conditional of literals is its condition's.
    assert sql.startswith(
        "COALESCE(ARRAY_LENGTH(CASE WHEN active IS NOT NULL AND active IS NOT NULL THEN "
        "(CASE active WHEN TRUE THEN ARRAY[ARRAY[1, 2]]"
    )
    assert "CARDINALITY(CASE WHEN active IS NOT NULL" in sql
    # One branch a list of lists is enough.
    one = convert("size(active ? grid : grid) == 2", dialect=PostgresDialect(), schemas=_SCHEMAS)
    assert "ARRAY_LENGTH(grid, 1)" in one


def test_list_of_lists_size_elsewhere_unchanged() -> None:
    assert (
        convert("size(grid + grid) == 4", dialect=DuckDBDialect(), schemas=_SCHEMAS)
        == "array_length(grid || grid) = 4"
    )


# ---- An empty map()/filter() in a concatenation on MySQL ----


def test_mysql_empty_comprehension_in_concatenation_is_empty_list() -> None:
    assert convert("size([1].filter(x, x > 1) + [2]) == 1", dialect=MySQLDialect()) == (
        "JSON_LENGTH(JSON_MERGE_PRESERVE(COALESCE((SELECT JSON_ARRAYAGG(x.value) FROM "
        "JSON_TABLE(JSON_ARRAY(1), '$[*]' COLUMNS(value TEXT PATH '$')) AS x WHERE "
        "x.value > 1), JSON_ARRAY()), JSON_ARRAY(2))) = 1"
    )


def test_empty_literal_operand_is_left_out() -> None:
    # l + [] is l on every dialect (SPEC.md, "NULL lists in a concatenation").
    assert convert("size(scores + []) == 0", dialect=PostgresDialect(), schemas=_SCHEMAS) == (
        "CARDINALITY(scores) = 0"
    )
    assert convert("size([] + scores) == 0", dialect=SQLiteDialect(), schemas=_SCHEMAS) == (
        "json_array_length(scores) = 0"
    )
    assert convert("1 in [] + [] + [1]", dialect=PostgresDialect()) == "1 = ANY(ARRAY[1])"


def test_mysql_comprehension_over_null_list_stays_null_in_concatenation() -> None:
    sql = convert(
        "size(scores.filter(x, x > 1) + [7]) == 1", dialect=MySQLDialect(), schemas=_SCHEMAS
    )
    assert sql.startswith(
        "JSON_LENGTH(JSON_MERGE_PRESERVE(CASE WHEN scores IS NOT NULL THEN COALESCE((SELECT "
        "JSON_ARRAYAGG("
    )
    assert sql.endswith(", JSON_ARRAY()) END, JSON_ARRAY(7))) = 1")


def test_comprehension_in_concatenation_unchanged_elsewhere() -> None:
    sql = convert("size([1].filter(x, x > 1) + [2]) == 1", dialect=PostgresDialect())
    assert "COALESCE" not in sql and "CASE" not in sql


# ---- % on SQLite ----


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        # % of two INTEGERs is an INTEGER, so / truncates; MOD() was a REAL,
        # wrong above 2^53 (SPEC.md, "Integer division").
        ("(7 % 4) / 2 == 1", "(7 % 4) / 2 = 1"),
        ("7 / (age % 4) == 2", "7 / NULLIF(age % 4, 0) = 2"),
        ("(age % 4 + 1) / 2 == 1", "(age % 4 + 1) / 2 = 1"),
        ("age % 4 == 1", "age % 4 = 1"),
        ("(age / 2) % 4 == 1", "(age / 2) % 4 = 1"),
        ("(age + 9007199254740995) % 4 / 2 == 1", "(age + 9007199254740995) % 4 / 2 = 1"),
    ],
)
def test_sqlite_modulo_in_division_is_integer(cel: str, want: str) -> None:
    assert convert(cel, dialect=SQLiteDialect(), schemas=_SCHEMAS) == want


def test_modulo_in_division_unchanged_elsewhere() -> None:
    assert convert("(7 % 4) / 2 == 1", dialect=PostgresDialect()) == "(MOD(7, 4)) / 2 = 1"
    assert convert("(7 % 4) / 2 == 1", dialect=MySQLDialect()) == "(MOD(7, 4)) DIV 2 = 1"


# ---- Spark's failure test F(e) ----


def test_spark_failure_test_of_negation_is_grouped() -> None:
    sql = convert("[true].exists(x, x != !active)", dialect=SparkDialect(), schemas=_SCHEMAS)
    assert sql.startswith("exists(array(TRUE), x -> CASE WHEN (NOT active) IS NOT NULL THEN ")


def test_spark_failure_test_of_conditional_on_negation() -> None:
    sql = convert(
        'tags.exists(x, x != (!active ? name : "x"))', dialect=SparkDialect(), schemas=_SCHEMAS
    )
    assert sql.startswith("exists(tags, x -> CASE WHEN (NOT active) IS NOT NULL THEN ")


def test_spark_row_element_field_tests_the_row() -> None:
    # m iterates t.rows, a repeated field whose schema describes one row. CEL
    # fails on a field of a null row, and a NULL field of a row that is there
    # is CEL's null: the test is m IS NOT NULL (SPEC.md, "Comprehensions on
    # Spark").
    assert convert(
        "t.rows.exists(m, t.tags.exists(x, x != m.name))", dialect=SparkDialect(), schemas=_SCHEMAS
    ) == "exists(t.rows, m -> exists(t.tags, x -> CASE WHEN m IS NOT NULL THEN NOT (x <=> m.name) END))"
    assert convert(
        "t.rows.exists(m, t.tags.all(x, x == m.name))", dialect=SparkDialect(), schemas=_SCHEMAS
    ) == "exists(t.rows, m -> forall(t.tags, x -> CASE WHEN m IS NOT NULL THEN x <=> m.name END))"


def test_spark_list_of_rows_by_element_type() -> None:
    # recs: list<object<rec>>, rec a table of the schemas.
    schemas = {
        "rec": Schema([FieldSchema(name="name", type="text")]),
        "env": Schema(
            [FieldSchema(name="recs", repeated=True, element_type="object<rec>")]
        ),
    }
    assert convert(
        '!recs.exists(r, ["a"].exists(x, x == r.name))', dialect=SparkDialect(), schemas=schemas
    ) == (
        "NOT exists(recs, r -> exists(array('a'), x -> CASE WHEN r IS NOT NULL THEN "
        "x <=> r.name END))"
    )


# ---- A JSON int in the branches of a conditional ----


@pytest.mark.parametrize(
    ("dialect", "want"),
    [
        (
            MySQLDialect(),
            "(CASE active WHEN TRUE THEN CAST(m->>'$.one' AS SIGNED) WHEN FALSE THEN "
            "CAST(m->>'$.two' AS SIGNED) END) DIV 2 = 1",
        ),
        (
            BigQueryDialect(),
            "DIV(CASE active WHEN TRUE THEN CAST(JSON_VALUE(m, '$.one') AS INT64) WHEN FALSE "
            "THEN CAST(JSON_VALUE(m, '$.two') AS INT64) END, 2) = 1",
        ),
    ],
)
def test_json_int_in_conditional_division(dialect: object, want: str) -> None:
    cel = "(active ? m.one : m.two) / 2 == 1"
    assert convert(cel, dialect=dialect, json_variables={"m": "int"}) == want  # type: ignore[arg-type]


def test_json_int_in_conditional_timestamp() -> None:
    assert convert(
        "timestamp(active ? m.one : m.two)", dialect=PostgresDialect(), json_variables={"m": "int"}
    ) == (
        "to_timestamp(CASE active WHEN TRUE THEN CAST(m->>'one' AS BIGINT) WHEN FALSE THEN "
        "CAST(m->>'two' AS BIGINT) END)"
    )


# ---- A conditional duration in membership ----

_COND_DURATION_IN = '(active ? duration("1h") : duration("2h")) in [duration("1h")]'


@pytest.mark.parametrize("dialect", [MySQLDialect(), SQLiteDialect(), OpenSearchDialect()])
def test_conditional_duration_membership_refused(dialect: object) -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert(_COND_DURATION_IN, dialect=dialect)  # type: ignore[arg-type]
    with pytest.raises(UnsupportedDialectFeatureError):
        convert_parameterized(_COND_DURATION_IN, dialect=dialect)  # type: ignore[arg-type]
    with pytest.raises(UnsupportedDialectFeatureError):
        convert('(active ? duration("1h") : duration("2h")) == duration("1h")', dialect=dialect)  # type: ignore[arg-type]


def test_conditional_duration_membership_on_postgres() -> None:
    assert convert(_COND_DURATION_IN, dialect=PostgresDialect()) == (
        "(CASE active WHEN TRUE THEN INTERVAL '1 HOUR' WHEN FALSE THEN INTERVAL '2 HOUR' END)"
        " = ANY(ARRAY[INTERVAL '1 HOUR'])"
    )
