"""Parsing an uploaded file: its layout, its columns, and why it is refused."""

import datetime
from io import BytesIO

import numpy as np
import openpyxl
import pandas as pd
import pytest

from shared import data_loading
from shared.column_mapping import ColumnMapping
from shared.const import FileErrorCode
from shared.data_loading import DataFileError, load

_CANONICAL = (
    b"#optimce-consumption-v1;format=resa;restored_cells=0\n"
    b"timestamp,consumption:541448200000000001,consumption:541448200000000002,"
    b"injection:541448200000000001,injection:541448200000000003\n"
    b"2025-03-01T00:00:00Z,0.125,0.000,1.5,0.5\n"
    b"2025-03-01T00:15:00Z,0.250,1.000,0,2\n"
)


def _xlsx(*rows: list[object]) -> bytes:
    workbook = openpyxl.Workbook()
    for row in rows:
        workbook.active.append(row)
    buffer = BytesIO()
    workbook.save(buffer)
    return buffer.getvalue()


def _assert_refused(
    code: FileErrorCode, params: dict | None, content: bytes, file_name: str = "data.csv", **kwargs
) -> None:
    arguments = {"injection_name": "P", "consumer_names": ["A", "B"], **kwargs}
    with pytest.raises(DataFileError) as refusal:
        load(content, file_name, **arguments)
    assert refusal.value.code == code
    assert refusal.value.params == params


# ---------------------------------------------------------------------------
# The legacy wide format: headers are the participants' names
# ---------------------------------------------------------------------------


def test_wide_file_by_names_follows_the_keys_order_and_ignores_other_columns():
    raw = load(b"P,note,B,A\n10,x,3,1\n20,y,4,2\n", "data.csv", "P", ["A", "B"])

    assert raw.consumer_names == ["A", "B"]
    assert raw.C.tolist() == [[1, 2], [3, 4]]
    assert raw.VA.tolist() == [[10, 20], [10, 20]]


@pytest.mark.parametrize(
    "content",
    [
        b"A,B,P\n0.5,3,1.25\n1,4,2\n",
        b"A;B;P\n0.5;3;1.25\n1;4;2\n",
        b"A\tB\tP\n0.5\t3\t1.25\n1\t4\t2\n",
        b"A;B;P\n0,5;3;1,25\n1;4;2\n",
        b"A\tB\tP\r\n0,5\t3\t1,25\r\n1\t4\t2\r\n",
        b'A,B,P\n"0,5",3,"1,25"\n1,4,2\n',
        b"\xef\xbb\xbfA;B;P\n0,5;3;1,25\n1;4;2\n",
        b"\xef\xbb\xbf# a comment\n\n# another one\nA,B,P\n0.5,3,1.25\n1,4,2\n",
    ],
    ids=[
        "comma",
        "semicolon",
        "tab",
        "semicolon-decimal-comma",
        "tab-decimal-comma-crlf",
        "comma-quoted-decimal-comma",
        "bom",
        "comments",
    ],
)
def test_reads_the_layouts_a_csv_comes_in(content):
    raw = load(content, "data.csv", "P", ["A", "B"])

    assert raw.C.tolist() == [[0.5, 1], [3, 4]]
    assert raw.VA[0].tolist() == [1.25, 2]


def test_a_comma_in_a_header_does_not_hide_the_semicolons():
    raw = load(b"A;Solar 1,5 kW\n0,5;2\n", "data.csv", "Solar 1,5 kW", ["A"])

    assert raw.C.tolist() == [[0.5]]
    assert raw.VA.tolist() == [[2]]


def test_a_decimal_comma_past_the_sampled_lines_is_still_read():
    content = b"A;P\n" + b"1;1\n" * 500 + b"0,5;1.234,5\n"

    raw = load(content, "data.csv", "P", ["A"])

    assert raw.C[0, -2:].tolist() == [1, 0.5]
    assert raw.VA[0, -1] == 1234.5


@pytest.mark.parametrize(
    ("content", "column"),
    [
        # A Belgian spreadsheet means 1234, and shows it with its other number.
        (b"A;P\n0,5;1.234\n", "P"),
        (b'A,P\n0.5,"1,234"\n', "P"),
        (b'A,P\n"0,5",1.234\n', "P"),
        # The proof can come long after.
        (b"A;P\n1.234;1\n" + b"0;1\n" * 500 + b"0;0,5\n", "A"),
    ],
    ids=["point-among-commas", "comma-among-points", "quoted", "proof-at-the-end"],
)
def test_a_number_the_file_makes_ambiguous_is_refused(content, column):
    _assert_refused(
        FileErrorCode.NON_NUMERIC_VALUE, {"column": column, "row": 1}, content, consumer_names=["A"]
    )


def test_a_number_with_three_decimals_is_read_when_nothing_contradicts_it():
    assert load(b"A;P\n1.234;0.5\n", "data.csv", "P", ["A"]).C.tolist() == [[1.234]]
    assert load(b"A;P\n1,234;0,5\n", "data.csv", "P", ["A"]).C.tolist() == [[1.234]]


def test_text_numbers_of_a_workbook_follow_the_same_rule():
    _assert_refused(
        FileErrorCode.NON_NUMERIC_VALUE,
        {"column": "P", "row": 1},
        _xlsx(["A", "P"], ["0,5", "1.234"]),
        "data.xlsx",
        consumer_names=["A"],
    )


def test_reads_the_windows_code_page():
    raw = load("Régis;P\n0,5;1\n".encode("cp1252"), "data.csv", "P", ["Régis"])

    assert raw.C.tolist() == [[0.5]]


@pytest.mark.parametrize("label", ["#", "#id", "# meter"])
def test_a_header_starting_with_a_hash_is_not_a_comment(label):
    content = f"# exported by hand;;\n{label};A;P\n1;0,5;2\n"

    assert load(content.encode(), "data.csv", "P", ["A"]).C.tolist() == [[0.5]]
    workbook = _xlsx(["# exported by hand"], [label, "A", "P"], [1, 0.5, 2])
    assert load(workbook, "data.xlsx", "P", ["A"]).C.tolist() == [[0.5]]


def test_a_header_starting_with_a_hash_over_decimal_commas_alone():
    # Every row has more commas than semicolons.
    raw = load(b"#A;P\n0,5;0,7\n1,5;1,7\n", "data.csv", "P", ["#A"])

    assert raw.C.tolist() == [[0.5, 1.5]]


def test_a_comment_may_hold_the_other_delimiters():
    raw = load(b"# made by hand; twice\nA,P\n0.5,1\n", "data.csv", "P", ["A"])

    assert raw.C.tolist() == [[0.5]]


def test_a_canonical_comment_cut_into_cells_by_a_spreadsheet_is_still_one():
    content = b"#optimce-consumption-v1;format=ores;restored_cells=0\ntimestamp;A;P\n;0,5;2\n"

    assert load(content, "data.csv", "P", ["A"]).C.tolist() == [[0.5]]


def test_reads_a_workbook_with_decimals_typed_as_text():
    raw = load(_xlsx(["A", "B", "P"], [0.5, "1,5", 2], [1, 3, "2.5"]), "x.xlsx", "P", ["A", "B"])

    assert raw.C.tolist() == [[0.5, 1], [1.5, 3]]
    assert raw.VA[0].tolist() == [2, 2.5]


@pytest.mark.parametrize(
    "comment",
    [
        ["#optimce-consumption-v1;format=ores;restored_cells=0"],
        ["#optimce-consumption-v1", "format=ores", "restored_cells=0"],
    ],
    ids=["one-cell", "cut-at-the-semicolons"],
)
def test_reads_the_canonical_file_saved_as_a_workbook(comment):
    content = _xlsx(comment, ["timestamp", "A", "P"], ["t", 1, 2])

    assert load(content, "data.xlsx", "P", ["A"]).C.tolist() == [[1]]


# ---------------------------------------------------------------------------
# The column of dates
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "header", ["timestamp", "Date", "DATETIME", " Horodatage ", "Date/Heure", "Datum"]
)
def test_a_leading_timestamp_column_is_never_data(header):
    content = f"{header},A,P\n2025-03-01T00:00:00Z,1,2\n".encode()

    assert load(content, "data.csv", "P", ["A"]).C.tolist() == [[1]]
    _assert_refused(
        FileErrorCode.CONSUMER_COLUMNS_MISSING,
        {"columns": [header]},
        content,
        consumer_names=[header],
    )


def test_a_leading_workbook_column_of_dates_is_never_data():
    first = datetime.datetime(2025, 3, 1)
    content = _xlsx(["Quand", "A", "P"], [first, 1, 2], [first + datetime.timedelta(hours=1), 3, 4])

    assert load(content, "data.xlsx", "P", ["A"]).C.tolist() == [[1, 3]]
    _assert_refused(
        FileErrorCode.INJECTION_COLUMN_NOT_FOUND,
        {"columns": ["Quand"]},
        content,
        "data.xlsx",
        injection_name="Quand",
        consumer_names=["A"],
    )


@pytest.mark.parametrize("header", ["Time", "Quart d'heure", ""])
@pytest.mark.parametrize("first", ["2025-03-01 00:00:00", "01/03/2025 00:00", "1.3.2025"])
def test_a_leading_csv_column_is_dates_by_its_content(header, first):
    # An empty header is what pandas writes above its index.
    content = f"{header};A;P\n{first};1;2\n{first};3;4\nTotal;5;6\n".encode()

    raw = load(content, "data.csv", "P", ["A"])

    assert raw.consumer_names == ["A"]
    assert raw.C.tolist() == [[1, 3, 5]]


def test_one_date_does_not_make_a_column_of_dates():
    first = datetime.datetime(2025, 3, 1)
    content = _xlsx(["A", "P"], [first, 1], [2, 1], [3, 1])

    _assert_refused(
        FileErrorCode.NON_NUMERIC_VALUE,
        {"column": "A", "row": 1},
        content,
        "data.xlsx",
        consumer_names=["A"],
    )


def test_the_timestamps_of_a_file_without_dates_may_be_empty():
    raw = load(b"timestamp,A,P\n,1,2\n,3,4\n", "data.csv", "P", ["A"])

    assert raw.C.tolist() == [[1, 3]]


# ---------------------------------------------------------------------------
# With a column mapping
# ---------------------------------------------------------------------------


def test_mapping_renames_the_columns_and_sums_the_injection():
    mapping = ColumnMapping(
        consumers={
            "Alice": "consumption:541448200000000001",
            "Bob": "consumption:541448200000000002",
            "Not in the key": "consumption:unknown",
        },
        injection=["injection:541448200000000001", "injection:541448200000000003"],
    )

    raw = load(_CANONICAL, "data.csv", "ignored", ["Bob", "Alice"], mapping)

    assert raw.consumer_names == ["Bob", "Alice"]
    assert raw.C.tolist() == [[0, 1], [0.125, 0.25]]
    assert raw.VA.tolist() == [[2, 2], [2, 2]]


def test_mapping_names_the_file_columns_that_are_missing():
    _assert_refused(
        FileErrorCode.CONSUMER_COLUMNS_MISSING,
        {"columns": ["b", "c"]},
        b"a,p\n1,2\n",
        consumer_names=["A", "B", "C"],
        column_mapping=ColumnMapping(consumers={"A": "a", "B": "b", "C": "c"}, injection=["p"]),
    )
    _assert_refused(
        FileErrorCode.INJECTION_COLUMN_NOT_FOUND,
        {"columns": ["q"]},
        b"a,p\n1,2\n",
        consumer_names=["A"],
        column_mapping=ColumnMapping(consumers={"A": "a"}, injection=["p", "q"]),
    )


def test_mapping_that_no_longer_covers_the_key():
    # The key gained a participant between POST / and the run. `columns` names
    # columns of the file, and none is missing: the participant is told apart.
    _assert_refused(
        FileErrorCode.CONSUMER_COLUMNS_MISSING,
        {"columns": [], "consumers": ["B"]},
        b"a,p\n1,2\n",
        column_mapping=ColumnMapping(consumers={"A": "a"}, injection=["p"]),
    )


def test_mapping_reports_the_file_column_of_a_bad_cell():
    _assert_refused(
        FileErrorCode.NON_NUMERIC_VALUE,
        {"column": "q", "row": 2},
        b"a,p,q\n1,2,3\n1,2,n/a\n",
        consumer_names=["A"],
        column_mapping=ColumnMapping(consumers={"A": "a"}, injection=["p", "q"]),
    )


# ---------------------------------------------------------------------------
# Refusals
# ---------------------------------------------------------------------------


def test_unsupported_format():
    _assert_refused(FileErrorCode.UNSUPPORTED_FORMAT, None, b"A,B,P\n1,2,3\n", "data.ods")


@pytest.mark.parametrize(
    "content", [b"", b"\xef\xbb\xbf\n\n", b"# only a comment\n", b"A,B,P\n", b"A,B,P\n\n\n"]
)
def test_empty_file(content):
    _assert_refused(FileErrorCode.EMPTY, None, content)


@pytest.mark.parametrize("rows", [[["A", "B", "P"]], [], [[None, None]], [["# a comment"]]])
def test_empty_workbook(rows):
    _assert_refused(FileErrorCode.EMPTY, None, _xlsx(*rows), "data.xlsx")


def test_legacy_workbook():
    ole = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\0" * 504
    _assert_refused(FileErrorCode.UNSUPPORTED_FORMAT, None, ole, "data.xls")


def test_missing_columns():
    _assert_refused(FileErrorCode.INJECTION_COLUMN_NOT_FOUND, {"columns": ["P"]}, b"A,B,Q\n1,2,3\n")
    _assert_refused(FileErrorCode.CONSUMER_COLUMNS_MISSING, {"columns": ["B"]}, b"A,P\n1,2\n")


@pytest.mark.parametrize("cell", ["", "n/a", "inf", "-inf", "nan", "1.2.3", "12h", "1,2 kWh"])
def test_non_numeric_cell(cell):
    _assert_refused(
        FileErrorCode.NON_NUMERIC_VALUE,
        {"column": "B", "row": 2},
        f"A;B;P\n1;2;3\n1;{cell};3\n".encode(),
    )


def test_a_decimal_comma_between_commas_is_refused_not_misread():
    # Two cells for "0,5": pandas alone would read A = 5 and P = 1.
    _assert_refused(FileErrorCode.UNREADABLE, None, b"A,P\n0,5,1\n", consumer_names=["A"])


def test_a_damaged_workbook_raises_something_the_dispatcher_codes_itself():
    # The worker reports anything it did not foresee as FILE_UNREADABLE.
    with pytest.raises(Exception) as refusal:  # noqa: PT011  # whatever openpyxl raises
        load(b"not a workbook", "data.xlsx", "P", ["A"])
    assert not isinstance(refusal.value, DataFileError)


# ---------------------------------------------------------------------------
# The converter alone, on a frame that no file gave
# ---------------------------------------------------------------------------


def test_a_frame_is_converted_by_column_name():
    # What shared.crm_timeseries builds: EANs and the injection, all floats.
    frame = pd.DataFrame({"1": [0.5], "2": [1.0], "__injection__": [3.0]})

    raw = data_loading.to_simulation_raw_data(frame, "__injection__", ["2", "1"])

    assert np.array_equal(raw.C, [[1], [0.5]])
    assert np.array_equal(raw.VA, [[3], [3]])
