"""How a regulator wants an allocation key computed.

Read from the SHARED ``reference/key-rules.json`` at the monorepo root, the file crm-backend
judges the keys with: one file, many readers. Only ``calculation`` matters here. Whether a
key is standard is crm-backend's to say, and nothing in this service repeats those rules.

A regulator without an entry has no rules: its communities' keys are computed as they
always were.
"""

from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path

from core.config import settings
from shared.const import CalculationMethod

_DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[2] / "reference" / "key-rules.json"

_METHOD_BY_PRORATA_BASE = {
    "REMAINING": CalculationMethod.PRORATA_ON_REMAINING,
    "INITIAL": CalculationMethod.PRORATA_ON_INITIAL,
}

# An equal split counts every participant, those already covered included: it is stored as
# equal fixed shares, so ``run_simulation`` has nothing to do for it. Another choice needs
# code there, and in the key generator; it is refused here rather than silently ignored.
_EGALITARIAN_COUNTS = "ALL_PARTICIPANTS"


def _config_path() -> Path:
    configured = settings.KEY_RULES_CONFIG_PATH.strip()
    return Path(configured) if configured else _DEFAULT_CONFIG_PATH


@lru_cache(maxsize=1)
def load() -> dict[str, CalculationMethod]:
    """The calculation method of each regulator that has rules, by code. Read once.

    Called when the worker starts, so that a missing or wrong file stops it there instead
    of producing results the regulator does not recognise.
    """
    path = _config_path()
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise RuntimeError(
            f"key rules not found at {path}. Set KEY_RULES_CONFIG_PATH to the shared "
            "reference/key-rules.json (required in containers)."
        ) from None
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"key rules at {path} are not valid JSON: {exc}") from exc

    methods: dict[str, CalculationMethod] = {}
    for regulator, rules in raw.items():
        calculation = rules["calculation"]
        base = calculation["prorata_base"]
        counts = calculation["egalitarian_counts"]
        if base not in _METHOD_BY_PRORATA_BASE or counts != _EGALITARIAN_COUNTS:
            raise RuntimeError(
                f"key rules at {path}: {regulator} asks for a calculation this service does "
                f"not have (prorata_base={base!r}, egalitarian_counts={counts!r})."
            )
        methods[regulator] = _METHOD_BY_PRORATA_BASE[base]
    return methods


def calculation_method(regulator: str | None) -> CalculationMethod:
    """The method for a community's regulator; the historical one when it has no rules."""
    return load().get(regulator or "", CalculationMethod.PRORATA_ON_INITIAL)
