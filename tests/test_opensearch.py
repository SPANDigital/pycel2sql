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


def test_comprehension_forms(d: OpenSearchDialect) -> None:
    w = StringIO()

    def body() -> None:
        d.write_unnest(w, write_to(w, "p.variants"))
        w.write(" AS v WHERE v.sku = 'A'")

    d.write_comprehension_exists(w, body)
    assert w.getvalue() == "EXISTS (SELECT * FROM p.variants AS v WHERE v.sku = 'A')"

    w = StringIO()
    with pytest.raises(UnsupportedDialectFeatureError):
        d.write_comprehension_not_exists(w, write_to(w, "p.variants AS v WHERE NOT (v.qty > 0)"))

    w = StringIO()
    d.write_comprehension_element(w, "v")
    assert w.getvalue() == "v"


def test_json_access_is_dot_path(d: OpenSearchDialect) -> None:
    w = StringIO()
    d.write_json_field_access(w, write_to(w, "p.metadata"), "brand", True)
    assert w.getvalue() == "p.metadata.brand"

    w = StringIO()
    d.write_json_existence(w, False, "brand", write_to(w, "p.metadata"))
    assert w.getvalue() == "p.metadata.brand IS NOT NULL"

    w = StringIO()
    d.write_json_path_existence(w, False, write_to(w, "p.metadata"), ["specs", "color"])
    assert w.getvalue() == "p.metadata.specs.color IS NOT NULL"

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
    ]
    for call in calls:
        with pytest.raises(UnsupportedDialectFeatureError):
            call()


def test_capabilities(d: OpenSearchDialect) -> None:
    assert not d.supports_native_arrays()
    assert not d.supports_jsonb()
    assert get_index_advisor(d) is None
    assert not d.supports_subquery_expressions()
    assert d.max_identifier_length() == 0


def test_regex_pass_through(d: OpenSearchDialect) -> None:
    assert convert_re2_to_opensearch(r"(?i)^user_\d+$") == (r"(?i)^user_\d+$", False)
    assert d.convert_regex(r"(?i)^user_\d+$") == (r"(?i)^user_\d+$", False)
    with pytest.raises(InvalidRegexPatternError):
        d.convert_regex("(a+)+b")

    w = StringIO()
    d.write_regex_match(w, write_to(w, "name"), "it's", False)
    assert w.getvalue() == "(name REGEXP 'it''s') = 1"


def test_write_boolean_field_predicate(d: OpenSearchDialect) -> None:
    w = StringIO()
    d.write_boolean_field_predicate(w, write_to(w, "p.active"))
    assert w.getvalue() == "p.active = true"


def test_validate_field_name(d: OpenSearchDialect) -> None:
    d.validate_field_name("host")
    d.validate_field_name("message")
    for bad in ("select", "timestamp", "bad-name", ""):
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
        ("!adult", "NOT adult = true"),
        ("adult && age > 20", "adult = true AND age > 20"),
        ("age > 20 || adult", "age > 20 OR adult = true"),
        ("adult ? 1 : 2", "CASE WHEN adult = true THEN 1 ELSE 2 END"),
        ("adult == true", "adult IS TRUE"),
        ("int(adult) == 1", "CAST(adult AS LONG) = 1"),
        ("string(adult) == 'true'", "CAST(adult AS STRING) = 'true'"),
        ('name in ["a", "b"]', "name IN ('a', 'b')"),
        ('name.matches("^a+$")', "(name REGEXP '^a+$') = 1"),
        ('name.startsWith("5_")', "name LIKE '5\\\\_%'"),
        ('name + "!" == "a!"', "CONCAT(name, '!') = 'a!'"),
        ('string_list.exists(x, x == "a")', "EXISTS (SELECT * FROM string_list AS x WHERE x = 'a')"),
        ('!string_list.exists(x, x == "a")', "NOT EXISTS (SELECT * FROM string_list AS x WHERE x = 'a')"),
        ("[17, 45].exists(a, a == age)", "EXISTS (SELECT * FROM (17, 45) AS a WHERE a = age)"),
        ("user == 1", "user = 1"),
    ],
)
def test_convert(cel: str, want: str) -> None:
    assert convert(cel, dialect=OpenSearchDialect(), schemas=PEOPLE) == want


@pytest.mark.parametrize(
    ("cel", "want"),
    [
        ("p.active", "p.active = true"),
        ("!p.active", "NOT p.active = true"),
        ("p.dims.rotated && p.dims.width > 1.0", "p.dims.rotated = true AND p.dims.width > 1.0"),
        (
            "p.variants.exists(v, v.in_stock)",
            "EXISTS (SELECT * FROM p.variants AS v WHERE v.in_stock = true)",
        ),
        (
            'p.variants.exists(v, v.sku == "A" && !v.in_stock)',
            "EXISTS (SELECT * FROM p.variants AS v WHERE v.sku = 'A' AND NOT v.in_stock = true)",
        ),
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
    ],
)
def test_unsupported_conversions(cel: str) -> None:
    with pytest.raises(UnsupportedDialectFeatureError):
        convert(cel, dialect=OpenSearchDialect(), schemas=PEOPLE)


@pytest.mark.parametrize("cel", ["match == 1", "p.timestamp == 1", "select == 1"])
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
