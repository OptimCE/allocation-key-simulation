"""What ``POST /`` accepts as a column mapping, and the errors it answers otherwise.

Checked without opening the file: the API has no pandas (``requirements/api.txt``).
A mapped column the file does not have is the worker's to report.
"""

import logging
from collections.abc import Sequence

from core.errors.errors import ErrorException
from shared.column_mapping import ColumnMapping, InvalidColumnMappingError, parse_column_mapping
from shared.custom_errors import errors

logger = logging.getLogger(__name__)

# A refusal names this many columns or participants, then counts the rest.
_MAX_NAMED = 10


def read_column_mapping(text: str | None, injection_name: str | None) -> ColumnMapping | None:
    """Parse the ``column_mapping`` form field.

    ``None`` when it was not sent: ``injection_name`` is then required.
    """
    if not text:
        if not injection_name:
            raise ErrorException(error=errors.simulation.INJECTION_NAME_REQUIRED, status_code=422)
        return None
    try:
        mapping = parse_column_mapping(text)
    except InvalidColumnMappingError as exc:
        logger.info("Invalid column mapping: %s", exc)
        raise ErrorException(
            error=errors.simulation.INVALID_COLUMN_MAPPING, status_code=422
        ) from exc
    repeated = mapping.repeated_columns()
    if repeated:
        raise ErrorException(
            error=errors.simulation.COLUMN_MAPPED_TWICE,
            status_code=422,
            params={"columns": _named(repeated)},
        )
    return mapping


def require_every_consumer(mapping: ColumnMapping, consumer_names: Sequence[str]) -> None:
    """Refuse a mapping that gives no column to a participant of the key."""
    unmapped = [name for name in consumer_names if name not in mapping.consumers]
    if unmapped:
        raise ErrorException(
            error=errors.simulation.KEY_CONSUMERS_NOT_MAPPED,
            status_code=422,
            params={"consumers": _named(unmapped)},
        )


def _named(names: Sequence[str]) -> str:
    listed = ", ".join(names[:_MAX_NAMED])
    return listed if len(names) <= _MAX_NAMED else f"{listed}, … (+{len(names) - _MAX_NAMED})"
