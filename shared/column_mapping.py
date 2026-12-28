"""The ``column_mapping`` of an upload: what each column of its file is.

Without one, the file's headers must be the participants' names and the caller
names the one column holding the production (``injection_name``). With one, the
headers can be anything (a DSO's file names its columns after EANs), and the
production is the sum of the injection columns.

The API validates it without opening the file, and the worker reads it back from
the run's row. Framework-free and pandas-free: the API imports it.
"""

import json
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

# A worksheet has 16,384 columns; a participant's name is a VARCHAR(255), here and
# in the CRM. A run's row keeps the mapping, so nothing in it may be unbounded.
_MAX_COLUMNS = 16_384
_MAX_NAME_LENGTH = 255
_MAX_LABEL_LENGTH = 512


class InvalidColumnMappingError(ValueError):
    """The text is not a column mapping."""


class ColumnMapping(BaseModel):
    """``{"consumers": {"<name in the key>": "<file column>"}, "injection": ["<file column>"]}``"""

    model_config = ConfigDict(extra="forbid")

    consumers: dict[str, str] = Field(
        ...,
        min_length=1,
        max_length=_MAX_COLUMNS,
        description="File column of each participant, by name in the key.",
    )
    injection: list[str] = Field(
        ...,
        min_length=1,
        max_length=_MAX_COLUMNS,
        description="File columns holding the production, summed row by row.",
    )

    @field_validator("consumers")
    @classmethod
    def _consumers_are_named(cls, consumers: dict[str, str]) -> dict[str, str]:
        for name, column in consumers.items():
            if not name.strip() or len(name) > _MAX_NAME_LENGTH:
                raise ValueError("a participant's name is empty or too long")
            _require_label(column)
        return consumers

    @field_validator("injection")
    @classmethod
    def _injection_columns_are_named(cls, injection: list[str]) -> list[str]:
        for column in injection:
            _require_label(column)
        return injection

    def repeated_columns(self) -> list[str]:
        """File columns used more than once, in the order they first repeat.

        Two participants cannot share a meter's consumption, and a column that
        is both consumption and production would be shared with itself.
        """
        seen: set[str] = set()
        repeated: dict[str, None] = {}
        for column in [*self.consumers.values(), *self.injection]:
            if column in seen:
                repeated[column] = None
            seen.add(column)
        return list(repeated)


def _require_label(column: str) -> None:
    if not column.strip() or len(column) > _MAX_LABEL_LENGTH:
        raise ValueError("a column's name is empty or too long")


def parse_column_mapping(text: str) -> ColumnMapping:
    """Read the ``column_mapping`` form field. Raises ``InvalidColumnMappingError``."""
    try:
        return ColumnMapping.model_validate(json.loads(text, object_pairs_hook=_unique_keys))
    except (ValueError, ValidationError, RecursionError) as exc:
        raise InvalidColumnMappingError(str(exc)) from exc


def _unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """Refuse a participant named twice: ``json`` would silently keep the last one."""
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("the same name appears twice")
    return result
