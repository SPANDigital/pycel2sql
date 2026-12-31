"""Conformance suite v0.30.0: each dialect's reserved words are SPEC.md's
list for it (appendix "Reserved words"), matched ignoring case, for field
names and iteration variables alike; a word off the list is accepted.

The appendix is read from conformance/SPEC.md, the copy of SPEC.md that
scripts/sync-conformance.sh pins; src/pycel2sql/_reserved_words.py is
generated from it by scripts/gen_reserved_words.py.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from pycel2sql import _reserved_words, convert, convert_parameterized
from pycel2sql._errors import InvalidFieldNameError
from pycel2sql.dialect import get_dialect
from pycel2sql.dialect._base import Dialect

SPEC = Path(__file__).parent.parent / "conformance" / "SPEC.md"

# SPEC heading -> (dialect name, module constant, count SPEC states)
DIALECTS = {
    "PostgreSQL": ("postgresql", _reserved_words.POSTGRESQL, 101),
    "MySQL": ("mysql", _reserved_words.MYSQL, 264),
    "SQLite": ("sqlite", _reserved_words.SQLITE, 63),
    "DuckDB": ("duckdb", _reserved_words.DUCKDB, 105),
    "BigQuery": ("bigquery", _reserved_words.BIGQUERY, 97),
    "Spark": ("spark", _reserved_words.SPARK, 83),
    "OpenSearch": ("opensearch", _reserved_words.OPENSEARCH, 163),
}


def _appendix_lists() -> dict[str, list[str]]:
    spec = SPEC.read_text()
    m = re.search(r"^## Reserved words\n.*?(?=^## |\Z)", spec, re.S | re.M)
    assert m, "conformance/SPEC.md has no appendix 'Reserved words'"
    text = m.group(0)
    return {
        m.group(1): m.group(2).split()
        for m in re.finditer(r"^### (\S+)\n.*?^```text\n(.*?)^```", text, re.S | re.M)
    }


SPEC_LISTS = _appendix_lists()
ALL_WORDS = sorted(set().union(*(set(v) for v in SPEC_LISTS.values())))


def test_appendix_has_every_dialect() -> None:
    assert set(SPEC_LISTS) == set(DIALECTS)


@pytest.mark.parametrize("heading", list(DIALECTS))
def test_list_equals_spec(heading: str) -> None:
    name, words, count = DIALECTS[heading]
    spec = SPEC_LISTS[heading]
    assert len(spec) == count == len(set(spec))
    assert words == frozenset(spec)
    assert get_dialect(name).reserved_words() == frozenset(spec)


def _field_refused(dialect: Dialect, word: str) -> bool:
    try:
        dialect.validate_column_name(word)
    except InvalidFieldNameError:
        return True
    return False


def _loop_variable_refused(dialect: Dialect, word: str) -> bool:
    try:
        dialect.validate_iteration_variable_name(word)
    except InvalidFieldNameError:
        return True
    return False


@pytest.mark.parametrize("heading", list(DIALECTS))
def test_every_listed_word_and_only_those_refused(heading: str) -> None:
    # Over every word on any dialect's list: refused exactly where it is on
    # this dialect's list, as a column and as an iteration variable, in any
    # case. (No word on a list is past a length limit or not a plain name.)
    name, words, _ = DIALECTS[heading]
    dialect = get_dialect(name)
    for word in ALL_WORDS:
        for form in (word, word.upper()):
            want = word in words
            assert _field_refused(dialect, form) is want, (name, form)
            assert _loop_variable_refused(dialect, form) is want, (name, form)
            try:
                dialect.validate_field_name(form)
                got = False
            except InvalidFieldNameError:
                got = True
            assert got is want, (name, form)


@pytest.mark.parametrize(
    ("dialect", "word"),
    [
        ("postgresql", "system_user"),
        ("postgresql", "lateral"),
        ("mysql", "qualify"),
        ("mysql", "lateral"),
        ("duckdb", "qualify"),
        ("bigquery", "qualify"),
        ("spark", "lateral"),
        ("sqlite", "update"),
        ("opensearch", "score"),
    ],
)
def test_listed_word_refused_through_converter(dialect: str, word: str) -> None:
    cel = f'string_list.exists({word}, {word} == "b")'
    with pytest.raises(InvalidFieldNameError):
        convert(cel, dialect=get_dialect(dialect))
    with pytest.raises(InvalidFieldNameError):
        convert_parameterized(cel, dialect=get_dialect(dialect))


@pytest.mark.parametrize(
    ("dialect", "word"),
    [
        # Words the library refused before v0.30.0, on no list of the dialect.
        ("postgresql", "update"),
        ("postgresql", "index"),
        ("duckdb", "update"),
        ("spark", "update"),
        ("spark", "hour"),
        ("spark", "month"),
        ("opensearch", "hour"),
        ("opensearch", "month"),
        ("opensearch", "timestamp"),
        ("sqlite", "key"),
        ("sqlite", "action"),
        ("sqlite", "replace"),
        ("sqlite", "plan"),
        ("mysql", "member"),
        ("bigquery", "insert"),
    ],
)
def test_unlisted_word_accepted(dialect: str, word: str) -> None:
    d = get_dialect(dialect)
    assert convert(f'string_list.exists({word}, {word} == "b")', dialect=d)
    assert convert(f"{word} > 12", dialect=d) == f"{word} > 12"


def test_column_alias_target_is_checked_not_cel_name() -> None:
    # The rule applies to the SQL name a field is written as.
    d = get_dialect("postgresql")
    assert convert("lateral > 1", dialect=d, column_aliases={"lateral": "lat"}) == "lat > 1"
    with pytest.raises(InvalidFieldNameError):
        convert("lat > 1", dialect=d, column_aliases={"lat": "lateral"})
