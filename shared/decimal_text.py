"""Numbers written as text, and which of "," and "." a file uses for decimals.

One separator in a number is read as the decimal one: "0,5" and "0.5" are both a
half. The trap is "1.234": a Belgian spreadsheet means 1234, a DSO's file 1.234,
and the digits alone do not say. The rest of the file does, once it holds a
number that can only be read one way ("0,5", "12,75"). A number that then uses
the OTHER separator in front of exactly three digits is refused, not guessed:
the two readings are a factor of a thousand apart.

Framework-free and pandas-free.
"""

import re

# The separators a file has shown it writes decimals with.
DecimalMarks = frozenset[str]

NO_MARK: DecimalMarks = frozenset()

_NUMBER = re.compile(r"[+-]?(\d+\.?\d*|\.\d+)(e[+-]?\d+)?", re.IGNORECASE)

# "1.234" or "12,500": a decimal number, or thousands.
_AMBIGUOUS = re.compile(r"[+-]?[1-9]\d{0,2}([.,])\d{3}")

_OTHER = {",": ".", ".": ","}


def _decisive(mark: str) -> str:
    """Numbers in which ``mark`` can only be the decimal separator.

    Nothing or zeros in front, other than three digits behind, more than three
    digits in front, or thousands already grouped with the other separator.
    """
    decimal, grouping = re.escape(mark), re.escape(_OTHER[mark])
    return (
        rf"[+-]?(?:0*{decimal}\d+|\d+{decimal}(?:\d{{1,2}}|\d{{4,}})|\d{{4,}}{decimal}\d+"
        rf"|\d{{1,3}}(?:{grouping}\d{{3}})+{decimal}\d+)"
    )


_DECISIVE = {mark: re.compile(_decisive(mark)) for mark in _OTHER}


def mark_of(text: str) -> str | None:
    """The decimal separator of a number that can only be read one way."""
    text = "".join(text.split())
    return next((mark for mark, pattern in _DECISIVE.items() if pattern.fullmatch(text)), None)


def marks_in_csv(content: bytes, start: int, delimiter: str) -> DecimalMarks:
    """The decimal separators of a CSV's rows, which start at ``start``.

    Looks at all of them, not at a sample: a meter can stay at 0 for days.
    """
    return frozenset(
        mark
        for mark in _OTHER
        # Most files have one of the two nowhere, which this settles at once.
        if content.find(mark.encode(), start) >= 0
        # From the end of the line before: a field is recognised by what is around it.
        and _fields_with(mark, delimiter).search(content, max(start - 1, 0))
    )


def _fields_with(mark: str, delimiter: str) -> re.Pattern[bytes]:
    number = rf"[ ]*{_decisive(mark)}[ ]*"
    if mark == delimiter:
        # Between quotes, or it would have cut the number in two.
        return re.compile(f'"{number}"'.encode())
    edge = f'{re.escape(delimiter)}"\r\n'
    return re.compile(f"[{edge}]{number}(?=[{edge}]|$)".encode())


def parse_number(value: object, marks: DecimalMarks = NO_MARK) -> float:
    """A cell nothing has read as a number yet; NaN when it is not one.

    With both separators the last one is the decimal one ("1.234,5", "1,234.5").
    Twice the same and nothing else ("1.234.567") is not a number, nor is an
    ambiguous one in a file whose ``marks`` hold the other separator.
    """
    if isinstance(value, int | float):
        return float(value)
    if not isinstance(value, str):
        return float("nan")
    text = "".join(value.split())
    ambiguous = _AMBIGUOUS.fullmatch(text)
    if ambiguous and _OTHER[ambiguous.group(1)] in marks:
        return float("nan")
    comma, point = text.rfind(","), text.rfind(".")
    if comma >= 0 and point >= 0:
        text = text.replace(".", "") if comma > point else text.replace(",", "")
    text = text.replace(",", ".")
    return float(text) if _NUMBER.fullmatch(text) else float("nan")
