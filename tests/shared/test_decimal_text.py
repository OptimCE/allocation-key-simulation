"""Numbers written as text, and what a file says of its decimal separator."""

import math

import pytest

from shared.decimal_text import NO_MARK, mark_of, marks_in_csv, parse_number


@pytest.mark.parametrize(
    ("text", "mark"),
    [
        ("0,5", ","),
        ("0.5", "."),
        (",5", ","),
        ("0,125", ","),
        ("-12,75", ","),
        ("1.2345", "."),
        ("1234,567", ","),
        ("1.234,567", ","),
        ("1,234,567.891", "."),
        (" 0,5 ", ","),
        # One reading too many, or none.
        ("1.234", None),
        ("12,500", None),
        ("1.234.567", None),
        ("1234", None),
        ("01/03/2025", None),
        ("n/a", None),
    ],
)
def test_which_separator_a_number_proves(text, mark):
    assert mark_of(text) == mark


@pytest.mark.parametrize(
    ("value", "marks", "number"),
    [
        ("0,5", NO_MARK, 0.5),
        ("1.234", NO_MARK, 1.234),
        ("1.234", frozenset("."), 1.234),
        ("1.234", frozenset(","), math.nan),
        ("1,234", frozenset("."), math.nan),
        ("1,234", frozenset(","), 1.234),
        # Both kinds in one file: each number that can only be read one way still is.
        ("0.5", frozenset(".,"), 0.5),
        ("0,5", frozenset(".,"), 0.5),
        ("1,234", frozenset(".,"), math.nan),
        # Not ambiguous: no thousands are written like this.
        ("0.125", frozenset(","), 0.125),
        ("1234.567", frozenset(","), 1234.567),
        ("1.2345", frozenset(","), 1.2345),
        ("1.234,5", frozenset(","), 1234.5),
        ("1.234.567", frozenset(","), math.nan),
        ("1\u00a0234,5", NO_MARK, 1234.5),
        (3, NO_MARK, 3),
        (None, NO_MARK, math.nan),
    ],
)
def test_reading_a_number(value, marks, number):
    assert parse_number(value, marks) == pytest.approx(number, nan_ok=True)


@pytest.mark.parametrize(
    ("rows", "delimiter", "marks"),
    [
        (b"0,5;1\n", ";", ","),
        (b"1;0.5\n", ";", "."),
        (b"1\t0,5", "\t", ","),
        (b"0.5,1\n", ",", "."),
        (b'"0,5",1\n', ",", ","),
        (b"0,5;0.25\n", ";", ",."),
        # A comma between two fields is no decimal one; nor does a date prove a point.
        (b"0,5\n", ",", ""),
        (b"01.03.2025;1\n", ";", ""),
        (b"1,234;2.345\n", ";", ""),
        (b"0;0\n" * 5000 + b"0;0,5\n", ";", ","),
    ],
)
def test_the_separators_of_a_whole_csv(rows, delimiter, marks):
    header = b"A;0,1\n"

    assert marks_in_csv(header + rows, len(header), delimiter) == frozenset(marks)
