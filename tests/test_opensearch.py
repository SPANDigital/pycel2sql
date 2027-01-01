"""OpenSearch SQL dialect tests.

Ports cel2sql Go's dialect/opensearch/dialect_test.go, plus conversions that
go through the converter (boolean predicates, refused comprehensions,
identifier rules).
"""

from io import StringIO

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._errors import (
    InvalidFieldNameError,
    InvalidRegexPatternError,
    UnsupportedDialectFeatureError,
)
from pycel2sql.dialect import DialectName, OpenSearchDialect, get_dialect
from pycel2sql.dialect._base import WriteFunc, get_index_advisor
from pycel2sql.dialect.opensearch import convert_re2_to_opensearch
from pycel2sql.schema import FieldSchema, Schema


@pytest.fixture
def d() -> OpenSearchDialect:
    return OpenSearchDialect()


def write_to(w: StringIO, s: str) -> WriteFunc:
    def write() -> None:
        w.write(s)

    return write


def noop() -> None:
    return None


def test_registered() -> None:
    assert DialectName.OPENSEARCH == "opensearch"
    assert isinstance(get_dialect("opensearch"), OpenSearchDialect)


class TestWriteArrayMembership:
    @pytest.mark.parametrize(
        ("array", "want"),
        [
            ("('a', 'b', 'c')", "name IN ('a', 'b', 'c')"),
            ("('a)', 'it''s (x')", "name IN ('a)', 'it''s (x')"),
            ("(NULL)", "name IN (NULL)"),
        ],
        ids=["literal list", "literal with parens and quotes inside strings", "empty list"],
    )
    def test_literal(self, d: OpenSearchDialect, array: str, want: str) -> None:
        w = StringIO()
        d.write_array_membership(w, write_to(w, "name"), write_to(w, array))
        assert w.getvalue() == want

    @pytest.mark.parametrize(
        "array",
        ["string_list", "(1) || (2, 3)", "p.tags"],
        ids=["list variable", "concatenated literals", "nested field"],
    )
    def test_not_a_literal(self, d: OpenSearchDialect, array: str) -> None:
        w = StringIO()
        with pytest.raises(UnsupportedDialectFeatureError):
            d.write_array_membership(w, write_to(w, "name"), write_to(w, array))

    def test_after_earlier_output(self, d: OpenSearchDialect) -> None:
        w = StringIO()
        w.write("a = 1 AND ")
        d.write_array_membership(w, write_to(w, "name"), write_to(w, "('x')"))
        assert w.getvalue() == "a = 1 AND name IN ('x')"


class TestWriteExtract:
    @pytest.mark.parametrize(
        ("part", "want"),
        [
            ("DOW", "DAYOFWEEK(ts) - 1"),
            ("DOY", "DAYOFYEAR(ts)"),
            ("MILLISECONDS", "FLOOR(MICROSECOND(ts) / 1000)"),
            ("YEAR", "EXTRACT(YEAR FROM ts)"),
            ("HOUR", "EXTRACT(HOUR FROM ts)"),
        ],
    )
    def test_part(self, d: OpenSearchDialect, part: str, want: str) -> None:
        w = StringIO()
        d.write_extract(w, part, write_to(w, "ts"), None)
        assert w.getvalue() == want

    def test_time_zone_is_rejected(self, d: OpenSearchDialect) -> None:
        w = StringIO()
        with pytest.raises(UnsupportedDialectFeatureError):
            d.write_extract(w, "HOUR", write_to(w, "ts"), write_to(w, "'Asia/Tokyo'"))


def test_write_timestamp_arithmetic(d: OpenSearchDialect) -> None:
    w = StringIO()
    d.write_timestamp_arithmetic(w, "+", write_to(w, "ts"), write_to(w, "INTERVAL 1 HOUR"))
    assert w.getvalue() == "DATE_ADD(ts, INTERVAL 1 HOUR)"
    w = StringIO()
    d.write_timestamp_arithmetic(w, "-", write_to(w, "ts"), write_to(w, "INTERVAL 1 HOUR"))
    assert w.getvalue() == "DATE_SUB(ts, INTERVAL 1 HOUR)"


def test_write_duration(d: OpenSearchDialect) -> None:
    w = StringIO()
    d.write_duration(w, 10, "SECOND")
    assert w.getvalue() == "INTERVAL 10 SECOND"
    w = StringIO()
    d.write_duration(w, 250, "MILLISECOND")
    assert w.getvalue() == "INTERVAL 250000 MICROSECOND"


@pytest.mark.parametrize(
    "expr",
    [
        'duration("10s") > duration("9s")',
        'duration("1500us") > duration("1ms")',
        'updated_at - created_at > duration("2904h")',
        "updated_at - created_at",
    ],
)
def test_duration_values_unsupported(d: OpenSearchDialect, expr: str) -> None:
    # An interval of microseconds compares wrongly, and there is no - of two
    # timestamps (conformance SPEC.md, "Durations outside timestamp
    # arithmetic"). A duration alone is still written.
    with pytest.raises(UnsupportedDialectFeatureError):
        convert(expr, dialect=d)
    assert convert('duration("10s")', dialect=d) == "INTERVAL 10 SECOND"


def test_timestamp_of_int(d: OpenSearchDialect) -> None:
    assert convert("created_at > timestamp(1704067200)", dialect=d) == (
        "created_at > FROM_UNIXTIME(1704067200)"
    )


def test_comprehension_forms(d: OpenSearchDialect) -> None:
    # No subquery over a list: EXISTS (SELECT * FROM parent.field AS x ...)
    # runs on the plugin's legacy engine only.
    assert d.exists_as_field_predicate()
    w = StringIO()
    with pytest.raises(UnsupportedDialectFeatureError):
        d.write_comprehension_exists(w, write_to(w, "p.variants AS v WHERE v.sku = 'A'"))
    with pytest.raises(UnsupportedDialectFeatureError):
        d.write_comprehension_not_exists(w, write_to(w, "p.variants AS v WHERE NOT (v.qty > 0)"))

    w = StringIO()
    d.write_nested_field(w, write_to(w, "p.variants.sku"), write_to(w, "p.variants"))
    assert w.getvalue() == "nested(p.variants.sku, p.variants)"

    w = StringIO()
    d.write_comprehension_element(w, "v")
    assert w.getvalue() == "v"


def test_json_access_is_dot_path(d: OpenSearchDialect) -> None:
    w = StringIO()
    d.write_json_field_access(w, write_to(w, "p.metadata"), "brand", True)
    assert w.getvalue() == "p.metadata.brand"

    # A JSON null is not indexed, so has() cannot tell a null key from a
    # missing one.
    w = StringIO()
    with pytest.raises(UnsupportedDialectFeatureError):
        d.write_json_existence(w, False, "brand", write_to(w, "p.metadata"))
    with pytest.raises(UnsupportedDialectFeatureError):
        d.write_json_path_existence(w, False, write_to(w, "p.metadata"), ["specs", "color"])

    w = StringIO()
    with pytest.raises(InvalidFieldNameError):
        d.write_json_field_access(w, write_to(w, "p.metadata"), "bad'name", True)


def test_unsupported_features(d: OpenSearchDialect) -> None:
    w = StringIO()
    calls = [
        lambda: d.write_bytes_literal(w, b"\x01"),
        lambda: d.write_typed_bytes_literal(w, b"\x01"),
        lambda: d.write_array_length(w, 1, noop),
        lambda: d.write_json_array_length(w, noop),
        lambda: d.write_list_index(w, noop, noop),
        lambda: d.write_list_index_const(w, noop, 0),
        lambda: d.write_split(w, noop, noop),
        lambda: d.write_split_with_limit(w, noop, noop, 2),
        lambda: d.write_join(w, noop, noop),
        lambda: d.write_json_array_membership(w, "", noop, noop),
        lambda: d.write_nested_json_array_membership(w, noop, noop),
        lambda: d.write_list_concat(w, noop, noop),
        lambda: d.write_format(w, "%s", [noop]),
        lambda: d.write_string_length(w, noop),
    ]
    for call in calls:
        with pytest.raises(UnsupportedDialectFeatureError):
            call()


def test_capabilities(d: OpenSearchDialect) -> None:
    assert not d.supports_native_arrays()
    assert not d.supports_jsonb()
    assert get_index_advisor(d) is None
    assert not d.supports_subquery_expressions()
    assert d.max_identifier_length() == 50_000


def test_regex_matches_any_part(d: OpenSearchDialect) -> None:
    # REGEXP matches the whole string, so the pattern is wrapped; the (?i)
    # flag stays inline.
    wrapped = r"[\s\S]*(?:(?i)^user_\d+$)[\s\S]*"
    assert convert_re2_to_opensearch(r"(?i)^user_\d+$") == (wrapped, False)
    assert d.convert_regex(r"(?i)^user_\d+$") == (wrapped, False)
    with pytest.raises(InvalidRegexPatternError):
        d.convert_regex("(a+)+b")

    w = StringIO()
    d.write_regex_match(w, write_to(w, "name"), "it's", False)
    assert w.getvalue() == "(name REGEXP 'it''s') = 1"

    w = StringIO()
    d.write_negated_regex_match(w, write_to(w, "name"), "a", False)
    assert w.getvalue() == "(name REGEXP 'a') != 1"

    w = StringIO()
    d.write_regex_match_expr(w, write_to(w, "name"), write_to(w, "pattern"))
    assert w.getvalue() == r"(name REGEXP CONCAT('[\\s\\S]*(?:', pattern, ')[\\s\\S]*')) = 1"


def test_write_boolean_field_predicate(d: OpenSearchDialect) -> None:
    w = StringIO()
    d.write_boolean_field_predicate(w, write_to(w, "p.active"))
    assert w.getvalue() == "p.active = true"


@pytest.mark.parametrize(
    ("value", "is_not", "want"),
    [
        (True, False, "x = true"),
        (False, False, "x = false"),
        (True, True, "NOT x = true"),
        (False, True, "NOT x = false"),
    ],
)
def test_write_bool_comparison(
    d: OpenSearchDialect, value: bool, is_not: bool, want: str
) -> None:
    # IS TRUE, IS NOT TRUE and IS FALSE run on the legacy engine only.
    w = StringIO()
    d.write_bool_comparison(w, write_to(w, "x"), value, is_not=is_not)
    assert w.getvalue() == want


def test_validate_field_name(d: OpenSearchDialect) -> None:
    d.validate_field_name("host")
    d.validate_field_name("message")
    # Not on SPEC's OpenSearch list (appendix "Reserved words"): the grammar
    # takes them as names (function names).
    for good in ("timestamp", "hour", "month"):
        d.validate_field_name(good)
    for bad in ("select", "score", "bad-name", ""):
        with pytest.raises(InvalidFieldNameError):
            d.validate_field_name(bad)


def test_string_literal_escapes_backslash_then_quote(d: OpenSearchDialect) -> None:
    w = StringIO()
    d.write_string_literal(w, "x\\' OR 1=1 -- ")
    assert w.getvalue() == "'x\\\\'' OR 1=1 -- '"


# ---------------------------------------------------------------------------
# Through the converter
# ---------------------------------------------------------------------------

PEOPLE = {
    "people": Schema(
        [
            FieldSchema(name="name", type="string"),
            FieldSchema(name="age", type="int"),
            FieldSchema(name="adult", type="bool"),
            FieldSchema(name="string_list", type="list<string>", repeated=True),
        ]
    )
}

PRODUCTS = {
    "p": Schema(
        [
            FieldSchema(name="active", type="bool"),
            FieldSchema(
                name="dims",
                type="object",
                schema=[
                    FieldSchema(name="width", type="double"),
                    FieldSchema(name="rotated", type="bool"),
                ],
            ),
            FieldSchema(
                name="variants",
                type="nested",
                repeated=True,
                dimensions=1,
                element_type="nested",
                schema=[
                    FieldSchema(name="sku", type="string"),
                    FieldSchema(name="in_stock", type="bool"),
                ],
            ),
        ]
    )
}


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        ("adult", "adult = true"),
        ("!adult", "adult = false"),
        ("adult && age > 20", "adult = true AND age > 20"),
        ("age > 20 || adult", "age > 20 OR adult = true"),
        ("adult ? 1 : 2", "CASE adult = true WHEN TRUE THEN 1 WHEN FALSE THEN 2 END"),
        ("adult == true", "adult = true"),
        ("adult != true", "NOT adult = true"),
        ("false == adult", "adult = false"),
        ("int(adult) == 1", "CAST(adult AS LONG) = 1"),
        ("string(adult) == 'true'", "CAST(adult AS STRING) = 'true'"),
        ('name in ["a", "b"]', "name IN ('a', 'b')"),
        ('name.matches("^a+$")', r"(name REGEXP '[\\s\\S]*(?:^a+$)[\\s\\S]*') = 1"),
        ('name.startsWith("5_")', "LOCATE('5_', name) = 1"),
        ('name.endsWith("%")', "LOCATE(REVERSE('%'), REVERSE(name)) = 1"),
        ('name + "!" == "a!"', "CONCAT(name, '!') = 'a!'"),
        ('string_list.exists(x, x == "a")', "string_list = 'a'"),
        ("[17, 45].exists(a, a == age)", "(17 = age OR 45 = age)"),
        ("user == 1", "user = 1"),
    ],
)
def test_convert(cel: str, want: str) -> None:
    assert convert(cel, dialect=OpenSearchDialect(), schemas=PEOPLE) == want


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        ("p.active", "p.active = true"),
        ("!p.active", "p.active = false"),
        ("p.dims.rotated && p.dims.width > 1.0", "p.dims.rotated = true AND p.dims.width > 1.0"),
        ("!p.dims.rotated", "p.dims.rotated = false"),
        ('p.variants.exists(v, v.sku == "A")', "nested(p.variants.sku, p.variants) = 'A'"),
    ],
)
def test_boolean_columns_in_objects_and_nested(cel: str, want: str) -> None:
    assert convert(cel, dialect=OpenSearchDialect(), schemas=PRODUCTS) == want


@pytest.mark.parametrize(
    "cel",
    [
        'string_list.all(x, x != "bad")',
        'string_list.exists_one(x, x == "a")',
        'string_list.map(x, x + "!")',
        'string_list.filter(x, x != "bad")',
        "size(string_list) > 0",
        "string_list[0] == 'a'",
        'name.split(",")',
        'string_list.join(",")',
        "1 in [1] + [2, 3]",
        "name in string_list",
        'b"ab" == b"ab"',
        'created_at.getHours("Asia/Tokyo") == 1',
        # LENGTH counts bytes, and there is no CHAR_LENGTH.
        "size(name) == 3",
        'name.lastIndexOf("a") == 1',
        # Only exists(), in three shapes.
        'string_list.exists(x, x != "a")',
        "string_list.exists(x, x == name)",
        'string_list.exists(x, x > "a" && x < "c")',
        'string_list.exists(x, x.startsWith("a"))',
        'string_list.exists(x, string_list.exists(y, y == "a"))',
        '[1, 2].exists(x, string_list.exists(y, y == "a"))',
        '!["a"].exists(x, x == name)',
        "p.variants.exists(v, v.in_stock)",
        'p.variants.exists(v, v.sku == "A" && !v.in_stock)',
        # Operands of ! with no negated form.
        "!(adult ? true : false)",
        "!(age in string_list)",
        "!has(p.dims)",
        # A NULL list column and an empty one both have no values (SPEC.md,
        # "NULL list columns").
        '!string_list.exists(x, x == "a")',
        '!string_list.exists(x, x == "a") || adult',
    ],
)
def test_unsupported_conversions(cel: str) -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert(cel, dialect=OpenSearchDialect(), schemas={**PEOPLE, **PRODUCTS})


# NOT is a must_not query on OpenSearch, which selects a document whose field
# is missing, so the negation is pushed down to the leaves (conformance
# SPEC.md, "OpenSearch", "Negation").
@pytest.mark.parametrize(
    ("cel", "want"),
    [
        # A column's = and NOT = are each other's negation: NOT x = v selects
        # a missing x, as CEL's null != v is true (SPEC.md, "NULL columns").
        ('!(name == "a")', "NOT name = 'a'"),
        ('!(name != "a")', "name = 'a'"),
        ("!(age < 20)", "age >= 20"),
        ("!(age <= 20)", "age > 20"),
        ("!(age > 20)", "age <= 20"),
        ("!(age >= 20)", "age < 20"),
        ("!(name != null)", "name IS NULL"),
        ("!(name == null)", "name IS NOT NULL"),
        ("!(adult == true)", "NOT adult = true"),
        ("!(adult != false)", "adult = false"),
        ("!!adult", "adult = true"),
        # NOT NOT a is a, without parentheses unless a disjunction is an
        # operand of AND.
        ('!!(name == "a" || adult)', "name = 'a' OR adult = true"),
        ('!!(name == "a" || adult) && age > 1', "(name = 'a' OR adult = true) AND age > 1"),
        ('!!(name == "a" && adult) && age > 1', "name = 'a' AND adult = true AND age > 1"),
        ('!(name == "a" && age > 20)', "NOT name = 'a' OR age <= 20"),
        ('!(name == "a" || age > 20)', "NOT name = 'a' AND age <= 20"),
        # A disjunction that is an operand of AND is parenthesized.
        ('adult && !(name == "a" && age > 20)', "adult = true AND (NOT name = 'a' OR age <= 20)"),
        ('!(name == "a" && age > 20) && adult', "(NOT name = 'a' OR age <= 20) AND adult = true"),
        ('!((name == "a" && age > 20) || adult)', "(NOT name = 'a' OR age <= 20) AND adult = false"),
        ('!(name in ["a", "b"])', "NOT name = 'a' AND NOT name = 'b'"),
        ('!name.contains("a")', "LOCATE('a', name) <= 0"),
        ('!name.startsWith("a")', "LOCATE('a', name) != 1"),
        ('!name.endsWith("a")', "LOCATE(REVERSE('a'), REVERSE(name)) != 1"),
        ('!name.matches("a")', r"(name REGEXP '[\\s\\S]*(?:a)[\\s\\S]*') != 1"),
        ('!matches(name, "a")', r"(name REGEXP '[\\s\\S]*(?:a)[\\s\\S]*') != 1"),
        ("!name.matches(pattern)",
         r"(name REGEXP CONCAT('[\\s\\S]*(?:', pattern, ')[\\s\\S]*')) != 1"),
    ],
)
def test_negation_pushed_down(cel: str, want: str) -> None:
    assert convert(cel, dialect=OpenSearchDialect(), schemas=PEOPLE) == want


# The plugin drops a boolean literal that is a condition, so a constant
# condition is 1 = 0 or 1 = 1 (conformance SPEC.md, "OpenSearch", "Constant
# conditions", and "Empty lists").
@pytest.mark.parametrize(
    ("cel", "want"),
    [
        ("true", "1 = 1"),
        ("false", "1 = 0"),
        ("!true", "1 = 0"),
        ("!!false", "1 = 0"),
        ("(false) || age > 1", "1 = 0 OR age > 1"),
        ("!(age > 1 && true)", "age <= 1 OR 1 = 0"),
        ("adult ? true : age > 1", "CASE adult = true WHEN TRUE THEN TRUE WHEN FALSE THEN age > 1 END"),
        ("age in []", "1 = 0"),
        ("!(age in [])", "1 = 1"),
        ("[].exists(x, x == age)", "1 = 0"),
        ("![].exists(x, x == age)", "1 = 1"),
        ("[].all(x, x == age) && age > 1", "1 = 1 AND age > 1"),
        # A literal that is an operand of a comparison is not a condition.
        ("adult == true", "adult = true"),
    ],
)
def test_constant_conditions(cel: str, want: str) -> None:
    assert convert(cel, dialect=OpenSearchDialect(), schemas=PEOPLE) == want


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        # The list is written on the left; a comparison with the element on
        # the right is mirrored.
        ('string_list.exists(x, "b" < x)', "string_list > 'b'"),
        ("string_list.exists(x, (x >= 'b'))", "string_list >= 'b'"),
        ('["a", "b"].exists(x, name.startsWith(x) || name == x)',
         "(LOCATE('a', name) = 1 OR name = 'a' OR LOCATE('b', name) = 1 OR name = 'b')"),
        ("[age, 1].exists(x, x > 2)", "(age > 2 OR 1 > 2)"),
        ("[-1, 2.5].exists(x, x < age)", "(-1 < age OR 2.5 < age)"),
    ],
)
def test_exists_shapes(cel: str, want: str) -> None:
    assert convert(cel, dialect=OpenSearchDialect(), schemas=PEOPLE) == want


def test_exists_parameterized() -> None:
    result = convert_parameterized(
        'string_list.exists(x, x == "a")', dialect=OpenSearchDialect(), schemas=PEOPLE
    )
    assert result.sql == "string_list = ?"
    assert result.parameters == ["a"]


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        # Unary minus of anything but a number literal is 0 - x, in
        # parentheses as an operand of arithmetic.
        ("-age < -1", "0 - age < -1"),
        ("10 - -age > 1", "10 - (0 - age) > 1"),
        ("-age * 2 < 1", "(0 - age) * 2 < 1"),
        ("--age == 1", "0 - (0 - age) = 1"),
        # A date and an interval: DATE_ADD/DATE_SUB, as for a timestamp.
        ('date("2024-01-01") - interval(1, DAY) > birthday',
         "DATE_SUB(DATE('2024-01-01'), INTERVAL 1 DAY) > birthday"),
        # SUBSTRING takes INTEGER positions.
        ("name.substring(age) == 'a'", "SUBSTRING(name, CAST(age AS INT) + 1) = 'a'"),
        ("name.charAt(age) == 'a'", "SUBSTRING(name, CAST(age AS INT) + 1, 1) = 'a'"),
    ],
)
def test_arithmetic_and_strings(cel: str, want: str) -> None:
    assert convert(cel, dialect=OpenSearchDialect(), schemas=PEOPLE) == want


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        ("!(a && b)", "NOT (a AND b)"),
        ('!name.startsWith("a")', r"NOT name LIKE 'a%' ESCAPE E'\\'"),
        ("adult == true", "adult IS TRUE"),
        ("-age < 1", "-age < 1"),
        ('string_list.exists(x, x == "a")', "EXISTS (SELECT 1 FROM UNNEST(string_list) AS x WHERE x = 'a')"),
    ],
)
def test_other_dialects_unchanged(cel: str, want: str) -> None:
    assert convert(cel, dialect=get_dialect("postgresql"), schemas=PEOPLE) == want


@pytest.mark.parametrize("cel", ["match == 1", "p.score == 1", "select == 1"])
def test_reserved_word_columns_are_rejected(cel: str) -> None:
    with pytest.raises(InvalidFieldNameError):
        convert(cel, dialect=OpenSearchDialect())


def test_other_dialects_keep_bare_boolean_columns() -> None:
    assert convert("!adult", dialect=get_dialect("postgresql"), schemas=PEOPLE) == "NOT adult"


def test_parameterized() -> None:
    result = convert_parameterized(
        'name == "a" && age > 1', dialect=OpenSearchDialect(), schemas=PEOPLE
    )
    assert result.sql == "name = ? AND age > ?"
    assert result.parameters == ["a", 1]


def test_timestamps() -> None:
    os = OpenSearchDialect()
    assert (
        convert('created_at - duration("250ms") < timestamp("2024-01-01T00:00:00Z")', dialect=os)
        == "DATE_SUB(created_at, INTERVAL 250000 MICROSECOND) "
        "< CAST('2024-01-01T00:00:00Z' AS TIMESTAMP)"
    )
    assert convert("int(created_at)", dialect=os) == "CAST(UNIX_TIMESTAMP(created_at) AS LONG)"
