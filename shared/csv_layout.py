"""Where the table of a CSV upload starts, and how its fields are separated.

Nobody tells the service what a file looks like: the canonical file of the CRM
opens with a ``#`` comment line and uses commas, a Belgian Excel writes
semicolons (the comma is its decimal separator) and a UTF-8 BOM. Both readers of
an upload need the same answer: the API, which counts the rows before storing the
file (``upload_shape``), and the worker, which parses it (``data_loading``).

The fields are counted here, never parsed: ``csv.reader`` refuses a field over
131,072 characters, which a long line is under every delimiter it does not have.

Framework-free and pandas-free: the API imports it.
"""

import codecs
import re
import unicodedata
from collections.abc import Iterable, Sequence
from typing import NamedTuple

_UTF8_BOM = b"\xef\xbb\xbf"

# In order of preference when two of them cut the file equally well. The comma
# comes last: it is also a decimal separator, and can be part of a label.
DELIMITERS = (";", "\t", ",")

# The canonical CSV's comment. Recognised by its text: a spreadsheet cuts it into
# cells at its semicolons.
_CANONICAL_COMMENT = "#optimce-"

# Headers of a first column that dates the rows, as label_key() folds them. The
# same as the CRM's (crm-backend, consumption-files/wide.ts).
_TIMESTAMP_KEYS = frozenset(
    {"timestamp", "date", "datetime", "horodatage", "dateheure", "dateetheure", "datum"}
)

# "2025-03-01", "2025-03-01T00:15:00Z", "01/03/2025 00:15", "1.3.2025".
_DATE_TEXT = re.compile(
    r"\s*(?:\d{4}-\d{1,2}-\d{1,2}|\d{1,2}[/.-]\d{1,2}[/.-]\d{4})(?:[T ,].*)?", re.DOTALL
)

_LINE_END = re.compile(rb"\r\n|\n|\r")
_QUOTED = re.compile(r'"[^"]*"')

# Blank and comment lines looked through for the header: a bound, not a format.
_MAX_LINES_ABOVE = 100

# How many data lines the delimiter and the first column are judged on.
_COMPARED_LINES = 10

_DECODED_CHUNK_BYTES = 1024 * 1024


class CsvLayout(NamedTuple):
    offset: int  # of the header line, past the BOM, blank lines and comments
    rows_offset: int  # of the line after it
    encoding: str
    delimiter: str
    columns: int
    dated: bool  # the first column says when each row is


# ---------------------------------------------------------------------------
# What a column of dates looks like, in a CSV or a workbook
# ---------------------------------------------------------------------------


def is_timestamp_label(label: object) -> bool:
    folded = unicodedata.normalize("NFD", str(label)).lower()
    return re.sub(r"[^a-z0-9]", "", folded) in _TIMESTAMP_KEYS


def mostly_dates(cells: Iterable[bool]) -> bool:
    """Whether more than half of a column's filled cells, given as "is a date", are.

    Not all of them, for a "Total" under the dates; not the first one alone,
    which says nothing of the others.
    """
    flags = list(cells)
    return 2 * sum(flags) > len(flags)


def is_date_text(text: str) -> bool:
    return _DATE_TEXT.fullmatch(text) is not None


# ---------------------------------------------------------------------------
# Comments
# ---------------------------------------------------------------------------


def is_comment(first: str, others: int) -> bool:
    """Whether a row above the table is a comment: ``#...`` and nothing beside it.

    ``others`` is how many other cells the row fills. With some, its ``#`` is the
    header of a first column (``#id``, ``A``, ``P``).
    """
    return first.startswith("#") and (others == 0 or first.startswith(_CANONICAL_COMMENT))


def _is_comment_line(line: str, under: str | None) -> bool:
    """The same of a CSV line, whose cells depend on a delimiter nobody gave yet.

    It has several cells when a delimiter cuts it and the line ``under`` it too:
    a semicolon in the comment of a file separated by commas cuts nothing.
    """
    first = line.lstrip('"')
    if not first.startswith("#"):
        return False
    if under is None:
        return True
    others = [
        _filled_fields(line, delimiter) - 1
        for delimiter in DELIMITERS
        if count_fields(under, delimiter) > 1
    ]
    return is_comment(first, max(others, default=0))


# ---------------------------------------------------------------------------
# The layout
# ---------------------------------------------------------------------------


def read_layout(content: bytes) -> CsvLayout | None:
    """The layout of a CSV, or ``None`` when it holds no header line."""
    offset = len(_UTF8_BOM) if content.startswith(_UTF8_BOM) else 0
    encoding = _encoding(content)

    for _ in range(_MAX_LINES_ABOVE):
        if offset >= len(content):
            return None
        line, rows_offset = _line_at(content, offset, encoding)
        if line.strip():
            rows = _sample(content, rows_offset, encoding)
            if not _is_comment_line(line, rows[0] if rows else None):
                break
        offset = rows_offset
    else:
        return None

    delimiter = detect_delimiter(line, rows)
    cells = [cell for row in rows if (cell := _first_field(row, delimiter)).strip()]
    return CsvLayout(
        offset=offset,
        rows_offset=rows_offset,
        encoding=encoding,
        delimiter=delimiter,
        columns=count_fields(line, delimiter),
        dated=is_timestamp_label(_first_field(line, delimiter))
        or mostly_dates(is_date_text(cell) for cell in cells),
    )


def detect_delimiter(header: str, rows: Sequence[str]) -> str:
    """The separator that cuts the header into the most fields.

    One that also cuts each of ``rows`` into as many fields wins: a label such as
    ``Solar 1,5 kW`` must not pass for two columns of a semicolon file. A file
    with a single column has none, and the comma is as good as any.
    """
    counts = {
        delimiter: count
        for delimiter in DELIMITERS
        if (count := count_fields(header, delimiter)) > 1
    }
    agreeing = {
        delimiter: count
        for delimiter, count in counts.items()
        if all(count_fields(row, delimiter) == count for row in rows)
    }
    candidates = agreeing or counts
    return max(candidates, key=lambda delimiter: candidates[delimiter], default=",")


def count_fields(line: str, delimiter: str) -> int:
    return _QUOTED.sub("", line).count(delimiter) + 1


def _filled_fields(line: str, delimiter: str) -> int:
    """Without the empty ones a spreadsheet pads a short line with."""
    masked = _QUOTED.sub("x", line)
    return sum(1 for field in masked.split(delimiter) if field.strip())


def _first_field(line: str, delimiter: str) -> str:
    if line.startswith('"'):
        quoted = _QUOTED.match(line)
        return quoted.group()[1:-1] if quoted else line[1:]
    return line.split(delimiter, 1)[0]


def _encoding(content: bytes) -> str:
    """UTF-8, or else the Windows code page, which is what Excel's plain CSV uses."""
    # In pieces: an upload may be 50 MB, and its text is not needed here.
    decoder = codecs.getincrementaldecoder("utf-8")()
    try:
        for start in range(0, len(content), _DECODED_CHUNK_BYTES):
            decoder.decode(content[start : start + _DECODED_CHUNK_BYTES])
        decoder.decode(b"", final=True)
    except UnicodeDecodeError:
        return "cp1252"
    return "utf-8"


def count_lines(content: bytes, start: int) -> int:
    """Lines from ``start`` on, whichever way they end (Excel for Mac wrote ``\\r``)."""
    ends = max(content.count(b"\n", start), content.count(b"\r", start))
    return ends + (0 if content.endswith((b"\n", b"\r")) else 1)


def _line_at(content: bytes, start: int, encoding: str) -> tuple[str, int]:
    """The line starting at ``start``, and where the next one starts."""
    found = _LINE_END.search(content, start)
    end, following = found.span() if found else (len(content), len(content))
    return content[start:end].decode(encoding, errors="replace"), following


def _sample(content: bytes, start: int, encoding: str) -> list[str]:
    """The first non-blank lines from ``start`` on."""
    lines: list[str] = []
    while start < len(content) and len(lines) < _COMPARED_LINES:
        line, start = _line_at(content, start, encoding)
        if line.strip():
            lines.append(line)
    return lines
