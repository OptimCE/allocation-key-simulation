"""What no allocation key can do, whoever regulates the community.

A key may be refused by a regulator and still be computed: whether it is standard, or even
allowed, is crm-backend's to say. Refused here is only what has no physical meaning: taking
energy from a participant, or handing out more than there is. ``PRORATA`` participants share
everything an iteration has, so a fixed share beside them is always too much.

Numpy-free: the API checks a key before it queues a run, the worker before it computes one.
"""

from __future__ import annotations

from simulation.inputs import PRORATA_SHARE, SimulationInputError, SimulationKeyInput

# Rounding allowed on a total, as in crm-backend (keys/conformity/consistency.ts): three
# shares of 33.34 % are three equal shares.
TOTAL_TOLERANCE = 0.001

# Below this, a negative share is floating-point noise.
_NOISE = 1e-6


def is_prorata(share: float) -> bool:
    return abs(share - PRORATA_SHARE) < 1e-9


def require_computable(key: SimulationKeyInput) -> None:
    """Raise ``SimulationInputError`` when the key shares energy that does not exist."""
    if not key.iterations:
        raise SimulationInputError("key has no iterations")
    released = 0.0
    for iteration in key.iterations:
        share = iteration.energy_allocated_percentage
        released += share
        if share < -_NOISE or (share > 0 and released > 1 + TOTAL_TOLERANCE):
            raise SimulationInputError(
                f"iteration {iteration.number} takes the share of the injection handed out "
                f"to {released:.2%}"
            )
        fixed_total = 0.0
        has_prorata = False
        for consumer in iteration.consumers:
            percentage = consumer.energy_allocated_percentage
            if is_prorata(percentage):
                has_prorata = True
                continue
            if percentage < -_NOISE:
                raise SimulationInputError(
                    f"iteration {iteration.number} gives {consumer.name!r} a negative share"
                )
            fixed_total += percentage
        if fixed_total > (0 if has_prorata else 1) + TOTAL_TOLERANCE:
            beside = ", beside participants who share all of it pro rata" if has_prorata else ""
            raise SimulationInputError(
                f"iteration {iteration.number} hands out {fixed_total:.2%} of its energy in "
                f"fixed shares{beside}"
            )
