"""The rules of conformance suite v0.16.0 in forms the suite has no case for.
tests/integration/test_null_columns.py executes them.

- "NULL columns": a column or an element of a list of scalars compared with a
  literal, a parameter or another such value: ``!=`` null-safe wherever it is,
  ``==`` and ``in`` a literal list null-safe below the top.
- "NULL list columns": ``size()`` without COALESCE, ``all()`` guarded
  everywhere, ``exists()``/``exists_one()`` away from the top, membership away
  from the top on SQLite and DuckDB; never on BigQuery.
- "Comparisons with true and false": a condition that is not a column is
  ``(e) != TRUE`` everywhere and ``(e) = TRUE`` below the top.
- ``exists_one()`` over a list of objects, ``time()``, PostgreSQL's split.
"""

from __future__ import annotations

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

PG, MY, SQ, DU, BQ, SP, OS = (
    PostgresDialect(),
    MySQLDialect(),
    SQLiteDialect(),
    DuckDBDialect(),
    BigQueryDialect(),
    SparkDialect(),
    OpenSearchDialect(),
)

# A row-typed table: a scalar, a native list column and a JSON column.
SCHEMAS = {
    "t": Schema(
        [
            FieldSchema("name", type="text"),
            FieldSchema("arr", type="text", repeated=True),
            FieldSchema("meta", type="jsonb", is_json=True, is_jsonb=True),
        ]
    )
}


def _t(cel: str, dialect) -> str:
    return convert(cel, dialect=dialect, schemas=SCHEMAS)


class TestNullColumns:
    @pytest.mark.parametrize(
        ("dialect", "ne", "eq_below_top"),
        [
            (PG, "name IS DISTINCT FROM 'a'", "NOT (name IS NOT DISTINCT FROM 'a')"),
            (DU, "name IS DISTINCT FROM 'a'", "NOT (name IS NOT DISTINCT FROM 'a')"),
            (BQ, "name IS DISTINCT FROM 'a'", "NOT (name IS NOT DISTINCT FROM 'a')"),
            (MY, "NOT (name <=> 'a')", "NOT (name <=> 'a')"),
            (SP, "NOT (name <=> 'a')", "NOT (name <=> 'a')"),
            (SQ, "name IS NOT 'a'", "NOT (name IS 'a')"),
            (OS, "NOT name = 'a'", "NOT name = 'a'"),
        ],
    )
    def test_undeclared_identifier_is_a_column(self, dialect, ne: str, eq_below_top: str) -> None:
        # No schema: a bare identifier is written as a column, and is one.
        assert convert('name != "a"', dialect=dialect) == ne
        assert convert('!(name == "a")', dialect=dialect) == eq_below_top
        # At the top == keeps its form.
        assert convert('name == "a"', dialect=dialect) == "name = 'a'"

    def test_field_of_a_row(self) -> None:
        assert _t('t.name != "a"', PG) == "t.name IS DISTINCT FROM 'a'"
        assert _t('t.name != "a"', MY) == "NOT (t.name <=> 'a')"

    def test_literal_on_the_left(self) -> None:
        assert convert('"a" != name', dialect=PG) == "'a' IS DISTINCT FROM name"

    def test_two_columns(self) -> None:
        assert convert("age != height", dialect=SQ) == "age IS NOT height"

    def test_parameters(self) -> None:
        result = convert_parameterized('name != "a" || !(age == 1)', dialect=MY)
        assert result.sql == "NOT (name <=> ?) OR NOT (age <=> ?)"
        assert result.parameters == ["a", 1]

    @pytest.mark.parametrize(
        "cel",
        [
            # Any other expression is NULL only where CEL fails.
            'size(name) != 3',
            'name + "x" != "ax"',
            # A JSON value follows "Missing keys and JSON null".
            't.meta.brand != "x"',
            # null and booleans have their own forms.
            "name != null",
        ],
    )
    def test_other_operands_are_plain(self, cel: str) -> None:
        assert "DISTINCT" not in _t(cel, PG)

    def test_json_variable_is_not_a_column(self) -> None:
        assert convert(
            'ctx.k != "a"', dialect=PG, json_variables={"ctx": "string"}
        ) == "ctx->>'k' != 'a'"

    @pytest.mark.parametrize(
        ("dialect", "want"),
        [
            (PG, "NOT (CASE WHEN age IS NULL THEN FALSE ELSE age = ANY(ARRAY[1, 2]) END)"),
            (SP, "NOT (CASE WHEN age IS NULL THEN FALSE ELSE array_contains(array(1, 2), age) END)"),
            # JSON_OVERLAPS(JSON_ARRAY(NULL), ...) is already false.
            (MY, "NOT (JSON_OVERLAPS(JSON_ARRAY(age), JSON_ARRAY(1, 2)))"),
            (OS, "NOT age = 1 AND NOT age = 2"),
        ],
    )
    def test_in_a_literal_list_below_the_top(self, dialect, want: str) -> None:
        assert convert("!(age in [1, 2])", dialect=dialect) == want
        assert "CASE" not in convert("age in [1, 2]", dialect=dialect)

    def test_element_in_a_literal_list(self) -> None:
        assert convert('["a", "b"].all(x, x in ["a"])', dialect=PG) == (
            "NOT EXISTS (SELECT 1 FROM UNNEST(ARRAY['a', 'b']) AS x WHERE NOT"
            " (CASE WHEN x IS NULL THEN FALSE ELSE x = ANY(ARRAY['a']) END))"
        )

    def test_element_compared_with_a_column(self) -> None:
        assert convert('["a", "b"].exists(x, x == name)', dialect=PG) == (
            "EXISTS (SELECT 1 FROM UNNEST(ARRAY['a', 'b']) AS x WHERE x IS NOT DISTINCT FROM name)"
        )
        assert convert('["a", "b"].exists_one(x, x != name)', dialect=PG) == (
            "(SELECT COUNT(*) FROM UNNEST(ARRAY['a', 'b']) AS x WHERE x IS DISTINCT FROM name) = 1"
        )

    def test_field_of_an_object_element_is_a_json_value(self) -> None:
        # Not an element of a list of scalars: the JSON null test instead.
        assert _t('t.meta.variants.exists(v, v.color != "red")', PG) == (
            "EXISTS (SELECT 1 FROM jsonb_array_elements(t.meta->'variants') AS v WHERE"
            " CASE WHEN jsonb_typeof(v->'color') = 'null' THEN TRUE ELSE v->>'color' != 'red' END)"
        )

    def test_opensearch_inverse_of_not_equals_is_equals(self) -> None:
        assert convert('!(name != "a")', dialect=OS) == "name = 'a'"

    def test_opensearch_case_condition(self) -> None:
        result = convert_parameterized('(name == "a" ? 1 : 0) == 0', dialect=OS)
        assert result.sql == (
            "(CASE name IS NOT NULL AND name = ? WHEN TRUE THEN ? WHEN FALSE THEN ? END) = ?"
        )


class TestNullListColumns:
    @pytest.mark.parametrize(
        ("dialect", "want"),
        [
            (PG, "CARDINALITY(t.arr)"),
            (MY, "JSON_LENGTH(t.arr)"),
            (SQ, "json_array_length(t.arr)"),
            (DU, "array_length(t.arr)"),
            (BQ, "ARRAY_LENGTH(t.arr)"),
            (SP, "array_size(t.arr)"),
        ],
    )
    def test_size_of_a_field(self, dialect, want: str) -> None:
        assert _t("t.arr.size()", dialect) == want
        assert _t("size(t.arr)", dialect) == want

    def test_size_of_a_computed_list_keeps_coalesce(self) -> None:
        # map()/filter() of a NULL list is an empty subquery, so its size is
        # guarded (conformance SPEC.md, "NULL list columns").
        assert _t('size(t.arr.filter(x, x != "a"))', PG) == (
            "CASE WHEN t.arr IS NOT NULL THEN COALESCE(ARRAY_LENGTH(ARRAY(SELECT x FROM"
            " UNNEST(t.arr) AS x WHERE x IS DISTINCT FROM 'a'), 1), 0) END"
        )
        # A list literal is never NULL: no guard.
        assert _t('size([1, 2].filter(x, x > 1))', PG).startswith("COALESCE(ARRAY_LENGTH(")

    @pytest.mark.parametrize(
        ("dialect", "want"),
        [
            (
                PG,
                "CASE WHEN t.arr IS NOT NULL THEN COALESCE(ARRAY_LENGTH(ARRAY(SELECT y FROM"
                " UNNEST(ARRAY(SELECT x FROM UNNEST(t.arr) AS x WHERE x IS DISTINCT FROM"
                " 'a')) AS y), 1), 0) END = 0",
            ),
            (
                DU,
                "CASE WHEN t.arr IS NOT NULL THEN COALESCE(array_length(ARRAY(SELECT y FROM"
                " UNNEST(ARRAY(SELECT x FROM UNNEST(t.arr) AS _t(x) WHERE x IS DISTINCT FROM"
                " 'a')) AS _t(y))), 0) END = 0",
            ),
        ],
    )
    def test_size_of_a_chain_is_guarded_on_its_source(self, dialect, want: str) -> None:
        # map() of filter() of a list that may be NULL: the guard tests the
        # list the chain starts from.
        assert _t('size(t.arr.filter(x, x != "a").map(y, y)) == 0', dialect) == want
        assert _t('t.arr.filter(x, x != "a").map(y, y).size() == 0', dialect) == want

    @pytest.mark.parametrize("dialect", [MY, SQ])
    def test_size_of_a_chain_is_guarded_json_text(self, dialect) -> None:
        sql = _t('size(t.arr.map(x, x).filter(y, y != "a").map(z, z)) == 0', dialect)
        assert sql.startswith("CASE WHEN t.arr IS NOT NULL THEN COALESCE(")
        assert sql.endswith(" END = 0")

    @pytest.mark.parametrize("dialect", [PG, MY, SQ, DU])
    @pytest.mark.parametrize(
        "cel",
        [
            'size((t.arr.filter(x, x != "a")).map(y, y)) == 0',
            'size(((t.arr).filter(x, x != "a")).map(y, y)) == 0',
            '((t.arr.filter(x, x != "a"))).map(y, y).size() == 0',
        ],
    )
    def test_size_of_a_parenthesized_chain_is_guarded(self, dialect, cel: str) -> None:
        sql = _t(cel, dialect)
        assert sql.startswith("CASE WHEN t.arr IS NOT NULL THEN COALESCE(")
        assert sql.endswith(" END = 0")

    @pytest.mark.parametrize("dialect", [BQ, SP])
    def test_size_of_a_chain_unguarded(self, dialect) -> None:
        assert "CASE" not in _t('size(t.arr.filter(x, x != "a").map(y, y)) == 0', dialect)

    def test_size_of_a_chain_over_a_literal_unguarded(self) -> None:
        assert _t('size([1, 2].filter(x, x > 1).map(y, y)) == 0', PG).startswith(
            "COALESCE(ARRAY_LENGTH("
        )

    def test_all_of_a_field_is_guarded_at_the_top(self) -> None:
        assert _t('t.arr.all(x, x.startsWith("a"))', DU) == (
            "CASE WHEN t.arr IS NOT NULL THEN NOT EXISTS (SELECT 1 FROM UNNEST(t.arr) AS _t(x)"
            " WHERE NOT (x LIKE 'a%' ESCAPE '\\')) END"
        )

    def test_exists_one_in_a_disjunction_below_not(self) -> None:
        assert _t('!(t.arr.exists_one(x, x == "a") || t.name == "b")', SQ) == (
            "NOT (CASE WHEN t.arr IS NOT NULL THEN (SELECT COUNT(*) FROM json_each(t.arr) AS x"
            " WHERE x.value = 'a') = 1 END OR t.name IS 'b')"
        )

    def test_exists_at_the_top_is_not_guarded(self) -> None:
        assert _t('t.arr.exists(x, x == "a") || t.name == "b"', PG) == (
            "EXISTS (SELECT 1 FROM UNNEST(t.arr) AS x WHERE x = 'a') OR t.name = 'b'"
        )

    @pytest.mark.parametrize(
        ("dialect", "want"),
        [
            (SQ, "NOT (CASE WHEN t.arr IS NOT NULL THEN 'a' IN (SELECT value FROM json_each(t.arr)) END)"),
            (DU, "NOT (CASE WHEN t.arr IS NOT NULL THEN 'a' = ANY(t.arr) END)"),
            # NULL for a NULL list already.
            (PG, "NOT ('a' = ANY(t.arr))"),
            (MY, "NOT (JSON_OVERLAPS(JSON_ARRAY('a'), t.arr))"),
            (SP, "NOT (array_contains(t.arr, 'a'))"),
        ],
    )
    def test_membership_below_the_top(self, dialect, want: str) -> None:
        assert _t('!("a" in t.arr)', dialect) == want

    def test_bigquery_is_never_guarded(self) -> None:
        # A NULL written to an ARRAY column is read back as an empty array.
        assert _t('!t.arr.exists(x, x == "a")', BQ) == (
            "NOT EXISTS (SELECT 1 FROM UNNEST(t.arr) AS x WHERE x = 'a')"
        )
        assert _t('t.arr.all(x, x == "a")', BQ).startswith("NOT EXISTS")

    def test_repeated_json_column_is_guarded(self) -> None:
        schemas = {
            "p": Schema([FieldSchema("tags", type="jsonb", repeated=True, is_json=True, is_jsonb=True)])
        }
        got = convert('p.tags.all(t, t != "x")', dialect=PG, schemas=schemas)
        assert got.startswith("CASE WHEN p.tags IS NOT NULL THEN NOT EXISTS")

    def test_opensearch_negated_exists_fails(self) -> None:
        with pytest.raises(UnsupportedDialectFeatureError):
            _t('!t.arr.exists(x, x == "a")', OS)


class TestComparisonsWithTrueAndFalse:
    @pytest.mark.parametrize(
        ("cel", "want"),
        [
            ('name.startsWith("a") != true', "(name LIKE 'a%' ESCAPE E'\\\\') != TRUE"),
            ('name.startsWith("a") == false', "name LIKE 'a%' ESCAPE E'\\\\' IS FALSE"),
            ('!(name.startsWith("a") == false)', "NOT ((name LIKE 'a%' ESCAPE E'\\\\') = FALSE)"),
            ("(age > 1 || age < 0) != false", "(age > 1 OR age < 0) != FALSE"),
            # A boolean column keeps IS: its NULL is CEL's null.
            ("adult != true", "adult IS NOT TRUE"),
            ("!(adult == false)", "NOT (adult IS FALSE)"),
        ],
    )
    def test_postgres(self, cel: str, want: str) -> None:
        schemas = {"p": Schema([FieldSchema("adult", type="bool")])}
        assert convert(cel, dialect=PG, schemas=schemas) == want

    def test_opensearch(self) -> None:
        assert convert('name.startsWith("a") != true', dialect=OS) == "(LOCATE('a', name) = 1) != true"
        assert convert('!(name.startsWith("a") != true)', dialect=OS) == (
            "(LOCATE('a', name) = 1) = true"
        )


class TestExistsOneOverObjects:
    def test_list_read_from_a_json_key(self) -> None:
        assert _t('!t.meta.items.exists_one(i, i.qty > 5)', SQ) == (
            "NOT (CASE WHEN json_extract(t.meta, '$.items') IS NOT NULL THEN (SELECT CASE WHEN"
            " COUNT(*) = COUNT((json_extract(i.value, '$.qty')) + 0 > 5) THEN COUNT(CASE WHEN"
            " (json_extract(i.value, '$.qty')) + 0 > 5 THEN 1 END) = 1 END FROM"
            " json_each(json_extract(t.meta, '$.items')) AS i) END)"
        )

    def test_predicate_bound_twice(self) -> None:
        result = convert_parameterized('t.meta.items.exists_one(i, i.qty > 5)', dialect=PG, schemas=SCHEMAS)
        assert result.parameters == [5, 5]


class TestTimes:
    @pytest.mark.parametrize(
        ("dialect", "want"),
        [
            (PG, "CAST('08:30:00' AS TIME) + INTERVAL '1 HOUR'"),
            (MY, "CAST('08:30:00' AS TIME) + INTERVAL 1 HOUR"),
            (SQ, "time(TIME('08:30:00'), '+'||1||' hours')"),
            (BQ, "TIME_ADD(CAST('08:30:00' AS TIME), INTERVAL 1 HOUR)"),
            (SP, "CAST('08:30:00' AS TIME) + INTERVAL 1 HOUR"),
            (OS, "CAST(DATE_ADD(CAST('08:30:00' AS TIME), INTERVAL 1 HOUR) AS TIME)"),
        ],
    )
    def test_time_plus_interval(self, dialect, want: str) -> None:
        assert convert('time("08:30:00") + interval(1, HOUR)', dialect=dialect) == want

    def test_bigquery_time_minus(self) -> None:
        assert convert('time("08:30:00") - interval(2, MINUTE)', dialect=BQ) == (
            "TIME_SUB(CAST('08:30:00' AS TIME), INTERVAL 2 MINUTE)"
        )


class TestPostgresSplit:
    def test_delimiter_is_bound(self) -> None:
        result = convert_parameterized('name.split(",")[0] == "a"', dialect=PG)
        assert result.sql == "(regexp_split_to_array(name, '***=' || $1))[1] = $2"
        assert result.parameters == [",", "a"]


# exists_one() as the operand of a comparison, and size() of a conditional
# of lists (review follow-ups to suite v0.20.0).
_COND_SCHEMAS = {
    "t": Schema(
        [
            FieldSchema("string_list", type="text", repeated=True),
            FieldSchema("active", type="bool"),
        ]
    )
}


def _c(cel: str, dialect) -> str:
    return convert(cel, dialect=dialect, schemas=_COND_SCHEMAS)


class TestExistsOneOperand:
    @pytest.mark.parametrize(
        ("dialect", "want"),
        [
            (SP, "active = (array_size(filter(string_list, x -> x = 'a')) = 1)"),
            (BQ, "active = ((SELECT COUNT(*) FROM UNNEST(string_list) AS x WHERE x = 'a') = 1)"),
            (
                PG,
                "active = CASE WHEN string_list IS NOT NULL THEN (SELECT COUNT(*) FROM"
                " UNNEST(string_list) AS x WHERE x = 'a') = 1 END",
            ),
        ],
    )
    def test_compared(self, dialect, want: str) -> None:
        assert _c('active == string_list.exists_one(x, x == "a")', dialect) == want

    def test_left_operand_and_in(self) -> None:
        assert _c('string_list.exists_one(x, x == "a") != active', SP) == (
            "(array_size(filter(string_list, x -> x = 'a')) = 1) != active"
        )
        assert _c('string_list.exists_one(x, x == "a") in [true]', SP) == (
            "array_contains(array(TRUE), (array_size(filter(string_list, x -> x = 'a')) = 1))"
        )

    @pytest.mark.parametrize(
        ("dialect", "form"),
        [
            (SP, "array_size(filter(string_list, x -> x = 'a')) = 1"),
            (BQ, "(SELECT COUNT(*) FROM UNNEST(string_list) AS x WHERE x = 'a') = 1"),
        ],
    )
    def test_not_an_operand_unchanged(self, dialect, form: str) -> None:
        # AND and OR bind more loosely than =: no parentheses there.
        assert _c('string_list.exists_one(x, x == "a") && active', dialect) == f"{form} AND active"
        assert _c('string_list.exists_one(x, x == "a")', dialect) == form


class TestSizeOfAConditionalList:
    """size(c ? a : b) of lists is CASE c WHEN TRUE THEN size(a) WHEN FALSE
    THEN size(b) END: each branch takes its own length form."""

    @pytest.mark.parametrize(
        ("dialect", "want"),
        [
            (
                SP,
                "CASE active WHEN TRUE THEN array_size(string_list)"
                " WHEN FALSE THEN COALESCE(array_size(array('a')), 0) END = 0",
            ),
            (
                PG,
                "CASE active WHEN TRUE THEN CARDINALITY(string_list)"
                " WHEN FALSE THEN COALESCE(ARRAY_LENGTH(ARRAY['a'], 1), 0) END = 0",
            ),
            (
                MY,
                "CASE active WHEN TRUE THEN JSON_LENGTH(string_list)"
                " WHEN FALSE THEN COALESCE(JSON_LENGTH(JSON_ARRAY('a')), 0) END = 0",
            ),
            (
                SQ,
                "CASE active WHEN TRUE THEN json_array_length(string_list)"
                " WHEN FALSE THEN COALESCE(json_array_length(json_array('a')), 0) END = 0",
            ),
            (
                DU,
                "CASE active WHEN TRUE THEN array_length(string_list)"
                " WHEN FALSE THEN COALESCE(array_length(['a']), 0) END = 0",
            ),
            (
                BQ,
                "CASE active WHEN TRUE THEN ARRAY_LENGTH(string_list)"
                " WHEN FALSE THEN ARRAY_LENGTH(['a']) END = 0",
            ),
        ],
    )
    def test_null_list_branch_has_no_coalesce(self, dialect, want: str) -> None:
        # A NULL list in the branch taken is NULL, not 0.
        assert _c('size(active ? string_list : ["a"]) == 0', dialect) == want

    def test_list_of_lists_counts_the_outer_list_on_postgres(self) -> None:
        # CARDINALITY would count all four scalars.
        assert _c("size(active ? [[1, 2], [3, 4]] : [[5, 6]]) == 2", PG) == (
            "CASE active WHEN TRUE THEN COALESCE(ARRAY_LENGTH(ARRAY[ARRAY[1, 2], ARRAY[3, 4]], 1), 0)"
            " WHEN FALSE THEN COALESCE(ARRAY_LENGTH(ARRAY[ARRAY[5, 6]], 1), 0) END = 2"
        )

    def test_empty_filter_branch_is_zero_on_mysql(self) -> None:
        # JSON_ARRAYAGG over no rows is NULL: the branch keeps its COALESCE.
        assert _c('size(active ? ["a"].filter(x, x == "b") : ["c"]) == 0', MY) == (
            "CASE active WHEN TRUE THEN COALESCE(JSON_LENGTH((SELECT JSON_ARRAYAGG(x.value) FROM"
            " JSON_TABLE(JSON_ARRAY('a'), '$[*]' COLUMNS(value TEXT PATH '$')) AS x"
            " WHERE x.value = 'b')), 0) WHEN FALSE THEN COALESCE(JSON_LENGTH(JSON_ARRAY('c')), 0)"
            " END = 0"
        )

    @pytest.mark.parametrize("dialect", [PG, MY, SQ, DU])
    def test_filter_of_a_list_column_branch_is_guarded(self, dialect) -> None:
        sql = _c('size(active ? string_list.filter(x, x != "x") : ["c"]) == 0', dialect)
        assert sql.startswith(
            "CASE active WHEN TRUE THEN CASE WHEN string_list IS NOT NULL THEN COALESCE("
        )

    @pytest.mark.parametrize(
        ("cel", "want"),
        [
            (
                '(active ? ["a"] : string_list).size() > 1',
                "CASE active WHEN TRUE THEN COALESCE(array_size(array('a')), 0)"
                " WHEN FALSE THEN array_size(string_list) END > 1",
            ),
            (
                'size((active ? (["a"]) : (string_list))) > 1',
                "CASE active WHEN TRUE THEN COALESCE(array_size((array('a'))), 0)"
                " WHEN FALSE THEN array_size((string_list)) END > 1",
            ),
        ],
    )
    def test_method_form_and_parentheses(self, cel: str, want: str) -> None:
        assert _c(cel, SP) == want

    def test_parenthesized_literal_branches(self) -> None:
        assert _c("size(active ? ([1, 2]) : ([3])) == 2", PG).startswith(
            "CASE active WHEN TRUE THEN COALESCE(ARRAY_LENGTH((ARRAY[1, 2]), 1), 0)"
        )

    def test_nested_conditionals(self) -> None:
        assert _c(
            "size(active ? (active ? [1] : [2]) : (active ? [3] : [4, 5])) == 1", PG
        ) == (
            "CASE active WHEN TRUE THEN CASE active WHEN TRUE THEN"
            " COALESCE(ARRAY_LENGTH(ARRAY[1], 1), 0) WHEN FALSE THEN"
            " COALESCE(ARRAY_LENGTH(ARRAY[2], 1), 0) END WHEN FALSE THEN CASE active WHEN TRUE"
            " THEN COALESCE(ARRAY_LENGTH(ARRAY[3], 1), 0) WHEN FALSE THEN"
            " COALESCE(ARRAY_LENGTH(ARRAY[4, 5], 1), 0) END END = 1"
        )

    def test_conditional_strings_keep_string_length(self) -> None:
        assert _c('size(active ? "a" : "bc") == 1', PG).startswith("LENGTH(")
        assert _c('size(active ? (active ? "a" : "b") : "cd") == 1', PG).startswith("LENGTH(")


class TestConditionalListSizeDepth:
    """Each level of a nested conditional list under size() counts in the
    depth, as it does outside size(): the smallest max_depth that converts
    grows with the nesting."""

    @staticmethod
    def _nest(n: int) -> str:
        e = "[1]"
        for _ in range(n):
            e = f"(active ? {e} : [2])"
        return e

    @staticmethod
    def _threshold(cel: str) -> int:
        from pycel2sql._errors import MaxDepthExceededError

        for depth in range(1, 500):
            try:
                convert(
                    cel, dialect=PG, schemas=_COND_SCHEMAS, max_depth=depth
                )
            except MaxDepthExceededError:
                continue
            return depth
        raise AssertionError("no max_depth converts")

    @pytest.mark.parametrize("form", ["size({}) == 1", "{}.size() == 1"])
    def test_threshold_grows_with_nesting(self, form: str) -> None:
        thresholds = [self._threshold(form.format(self._nest(n))) for n in range(1, 5)]
        assert all(b > a for a, b in zip(thresholds, thresholds[1:])), thresholds
        # As much as the same nesting costs outside size().
        plain = [self._threshold(f"{self._nest(n)} == [1]") for n in range(1, 5)]
        assert [b - a for a, b in zip(thresholds, thresholds[1:])] == [
            b - a for a, b in zip(plain, plain[1:])
        ]


class TestSizeOfTheEmptyList:
    """size() of [] is 0 on every dialect: PostgreSQL cannot type ARRAY[]
    ("cannot determine type of empty array"), even in a branch not taken."""

    @pytest.mark.parametrize("dialect", [PG, MY, SQ, DU, BQ, SP, OS])
    @pytest.mark.parametrize(
        "cel", ["size([]) == 0", "[].size() == 0", "size(([])) == 0", "size([].map(x, x)) == 0"]
    )
    def test_zero(self, dialect, cel: str) -> None:
        assert _c(cel, dialect) == "0 = 0"

    @pytest.mark.parametrize(
        ("dialect", "want"),
        [
            (PG, "CASE active WHEN TRUE THEN CARDINALITY(string_list) WHEN FALSE THEN 0 END = 0"),
            (SP, "CASE active WHEN TRUE THEN array_size(string_list) WHEN FALSE THEN 0 END = 0"),
        ],
    )
    def test_empty_branch(self, dialect, want: str) -> None:
        assert _c("size(active ? string_list : []) == 0", dialect) == want


class TestEmptyListFoldLimits:
    """Folding size() of [] (or of map()/filter() of it) to 0 keeps the
    argument checks and the limits the visit would have applied."""

    @pytest.mark.parametrize(
        "cel",
        [
            "[].map(x).size() == 0",
            "size([].map(x)) == 0",
            "[].filter(x).size() == 0",
            "size([].filter(x)) == 0",
            "size([].map(x, x, x, x)) == 0",
            "size([].filter(x, x > 1, x)) == 0",
            "size([].map(y, y).filter(x)) == 0",
        ],
    )
    def test_invalid_macro_arity_raises(self, cel: str) -> None:
        from pycel2sql._errors import InvalidArgumentsError

        with pytest.raises(InvalidArgumentsError):
            _c(cel, PG)

    @pytest.mark.parametrize(
        "cel", ["size([].map(x, x, x)) == 0", "size([].filter(x, x > 1).map(y, y)) == 0"]
    )
    def test_valid_chain_folds(self, cel: str) -> None:
        assert _c(cel, PG) == "0 = 0"

    @pytest.mark.parametrize("n", [1200, 5000])
    @pytest.mark.parametrize("form", ["size([]{}) == 0", "[]{}.size() == 0"])
    def test_long_chain_raises_a_controlled_error(self, form: str, n: int) -> None:
        # No RecursionError: the chain is read iteratively and its levels are
        # checked before the fold.
        from pycel2sql._errors import (
            MaxComprehensionDepthExceededError,
            MaxDepthExceededError,
        )

        cel = form.format(".map(x, x)" * n)
        with pytest.raises(MaxDepthExceededError):
            convert(cel, dialect=PG, schemas=_COND_SCHEMAS)
        with pytest.raises(MaxComprehensionDepthExceededError):
            convert(cel, dialect=PG, schemas=_COND_SCHEMAS, max_depth=100_000)

    @pytest.mark.parametrize("form", ["size([]{}) == 0", "[]{}.size() == 0"])
    def test_skipped_levels_count_against_max_depth(self, form: str) -> None:
        from pycel2sql._errors import MaxDepthExceededError

        def threshold(cel: str) -> int:
            for depth in range(1, 400):
                try:
                    convert(cel, dialect=PG, schemas=_COND_SCHEMAS, max_depth=depth)
                except MaxDepthExceededError:
                    continue
                return depth
            raise AssertionError("no max_depth converts")

        thresholds = [threshold(form.format(".map(x, x)" * n)) for n in range(4)]
        assert all(b > a for a, b in zip(thresholds, thresholds[1:])), thresholds
