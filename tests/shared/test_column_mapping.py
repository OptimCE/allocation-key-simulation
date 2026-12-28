"""The ``column_mapping`` form field, as the API and the worker read it."""

import json

import pytest

from shared.column_mapping import ColumnMapping, InvalidColumnMappingError, parse_column_mapping


def test_reads_a_mapping():
    mapping = parse_column_mapping(
        '{"consumers": {"Alice": "consumption:1", "Bob": "consumption:2"},'
        ' "injection": ["injection:1", "injection:2"]}'
    )

    assert mapping.consumers == {"Alice": "consumption:1", "Bob": "consumption:2"}
    assert mapping.injection == ["injection:1", "injection:2"]
    assert mapping.repeated_columns() == []


@pytest.mark.parametrize(
    "text",
    [
        "not json",
        "[]",
        "null",
        '{"consumers": {"A": "a"}}',
        '{"injection": ["p"]}',
        '{"consumers": {}, "injection": ["p"]}',
        '{"consumers": {"A": "a"}, "injection": []}',
        '{"consumers": {"A": "a"}, "injection": "p"}',
        '{"consumers": {"A": 1}, "injection": ["p"]}',
        '{"consumers": {" ": "a"}, "injection": ["p"]}',
        '{"consumers": {"A": ""}, "injection": ["p"]}',
        '{"consumers": {"A": "a"}, "injection": [""]}',
        '{"consumers": {"A": "a"}, "injection": ["p"], "other": 1}',
        '{"consumers": {"A": "a", "A": "b"}, "injection": ["p"]}',
        json.dumps({"consumers": {"A" * 256: "a"}, "injection": ["p"]}),
        json.dumps({"consumers": {"A": "a" * 513}, "injection": ["p"]}),
        json.dumps({"consumers": {"A": "a"}, "injection": ["p" * 513]}),
        json.dumps({"consumers": {str(i): str(i) for i in range(16_385)}, "injection": ["p"]}),
        json.dumps({"consumers": {"A": "a"}, "injection": [str(i) for i in range(16_385)]}),
        "[" * 100_000,
    ],
    ids=[
        "not-json",
        "array",
        "null",
        "no-injection",
        "no-consumers",
        "empty-consumers",
        "empty-injection",
        "injection-not-a-list",
        "column-not-text",
        "blank-name",
        "blank-consumer-column",
        "blank-injection-column",
        "unknown-field",
        "name-given-twice",
        "name-too-long",
        "consumer-column-too-long",
        "injection-column-too-long",
        "too-many-consumers",
        "too-many-injection-columns",
        "nested-too-deep",
    ],
)
def test_refuses_anything_else(text):
    with pytest.raises(InvalidColumnMappingError):
        parse_column_mapping(text)


@pytest.mark.parametrize(
    ("consumers", "injection", "repeated"),
    [
        ({"A": "a", "B": "a"}, ["p"], ["a"]),
        ({"A": "a"}, ["p", "p", "p"], ["p"]),
        ({"A": "a", "B": "b"}, ["b", "a"], ["b", "a"]),
    ],
    ids=["two-consumers", "twice-in-injection", "consumer-and-injection"],
)
def test_names_each_column_used_twice(consumers, injection, repeated):
    mapping = ColumnMapping(consumers=consumers, injection=injection)

    assert mapping.repeated_columns() == repeated
