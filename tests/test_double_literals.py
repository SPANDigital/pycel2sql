"""Double literals: the text of conformance SPEC.md, "Double literals".

Shortest round-trip digits; positional with a point for zero and
1e-4 <= |x| < 1e15, otherwise ``d[.ddd]e[-]X``; the same on every dialect
however the CEL source spells the number.
"""

from __future__ import annotations

import math
import random
import re
import struct
import sys

import pytest

from pycel2sql import convert, convert_parameterized
from pycel2sql._utils import format_double
from pycel2sql.dialect import get_dialect

DIALECTS = ["postgresql", "mysql", "sqlite", "duckdb", "bigquery", "spark"]

POSITIONAL = re.compile(r"-?(0|[1-9][0-9]*)\.[0-9]+")
EXPONENT = re.compile(r"-?[1-9](\.[0-9]*[1-9])?e-?[1-9][0-9]*")


@pytest.mark.parametrize(
    ("value", "text"),
    [
        # 1e-4: the smallest magnitude written with a point, and just below it.
        (0.0001, "0.0001"),
        (9.999e-5, "9.999e-5"),
        (math.nextafter(1e-4, 0), "9.999999999999999e-5"),
        # 1e15: the first magnitude written with an exponent, and just below it.
        (999999999999999.0, "999999999999999.0"),
        (math.nextafter(1e15, 0), "999999999999999.9"),
        (1e15, "1e15"),
        # Zero keeps its sign and point.
        (0.0, "0.0"),
        (-0.0, "-0.0"),
        # The extremes: the smallest subnormal and the largest finite double.
        (5e-324, "5e-324"),
        (sys.float_info.max, "1.7976931348623157e308"),
        (-sys.float_info.max, "-1.7976931348623157e308"),
        # Ordinary values, never a bare integer.
        (2.0, "2.0"),
        (-1.0, "-1.0"),
        (1.5, "1.5"),
        (50000.5, "50000.5"),
        (100000.0, "100000.0"),
        (10000000.0, "10000000.0"),
        (123456789.5, "123456789.5"),
        (0.1, "0.1"),
        (1e16, "1e16"),
        (-1.5e16, "-1.5e16"),
        (1e-5, "1e-5"),
        (1.2345e-7, "1.2345e-7"),
        (1e21, "1e21"),
    ],
)
def test_format_double(value: float, text: str) -> None:
    assert format_double(value) == text


@pytest.mark.parametrize("value", [math.inf, -math.inf, math.nan])
def test_format_double_rejects_non_finite(value: float) -> None:
    with pytest.raises(ValueError):
        format_double(value)


def _check_round_trip(value: float) -> None:
    text = format_double(value)
    back = float(text)
    # The same double, bit for bit (so -0.0 stays -0.0).
    assert struct.pack("<d", back) == struct.pack("<d", value), (value, text)
    magnitude = abs(value)
    if magnitude == 0.0 or 1e-4 <= magnitude < 1e15:
        assert POSITIONAL.fullmatch(text), (value, text)
    else:
        assert EXPONENT.fullmatch(text), (value, text)
    # The shortest digits: those of repr, without a sign, point or exponent.
    want = re.sub(r"e.*", "", repr(magnitude)).replace(".", "").strip("0")
    got = re.sub(r"e.*", "", text.lstrip("-")).replace(".", "").strip("0")
    assert got == want, (value, text)


def test_format_double_round_trips_random_doubles() -> None:
    rng = random.Random(20261218)
    for _ in range(20000):
        # Any finite double, from its bits.
        (value,) = struct.unpack("<d", struct.pack("<Q", rng.getrandbits(64)))
        if math.isfinite(value):
            _check_round_trip(value)
    for _ in range(20000):
        # Magnitudes around the two thresholds and in between.
        value = rng.choice([1e-4, 1e15, 1.0]) * 10 ** rng.uniform(-3, 3)
        _check_round_trip(rng.choice([1, -1]) * value)
    for threshold in (1e-4, 1e15):
        for step in range(-50, 51):
            value = threshold
            direction = math.inf if step > 0 else 0.0
            for _ in range(abs(step)):
                value = math.nextafter(value, direction)
            _check_round_trip(value)


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize(
    ("cel", "sql"),
    [
        ("salary == 50000.50", "salary = 50000.5"),
        ("salary < 1.0e7", "salary < 10000000.0"),
        ("salary < 100000000000000000000.0", "salary < 1e20"),
        ("salary < 1E21", "salary < 1e21"),
        ("salary < 1e+22", "salary < 1e22"),
        ("salary < 10000000000000000.0 * 10000000000000000.0", "salary < 1e16 * 1e16"),
        ("salary >= 0.0000000001 * 0.0000000001", "salary >= 1e-10 * 1e-10"),
        ("salary > 0.00009999", "salary > 9.999e-5"),
        ("salary > 0.000", "salary > 0.0"),
        ("height > -0.0", "height > -0.0"),
        ("salary > -15000000000000000.0", "salary > -1.5e16"),
        ("salary >= 4.9e-324", "salary >= 5e-324"),
    ],
)
def test_convert_writes_double_literals(dialect: str, cel: str, sql: str) -> None:
    assert convert(cel, dialect=get_dialect(dialect)) == sql


@pytest.mark.parametrize("dialect", DIALECTS)
def test_double_out_of_range_is_copied(dialect: str) -> None:
    # 1e400 reads as infinity, which has no finite text; it is copied as
    # written, as it was before the literal text was fixed.
    assert convert("salary < 1e400", dialect=get_dialect(dialect)) == "salary < 1e400"


def test_parameterized_binds_the_double() -> None:
    result = convert_parameterized("salary < 1.0e7 && salary > 0.00001")
    assert result.sql == "salary < $1 AND salary > $2"
    assert result.parameters == [1e7, 1e-5]
