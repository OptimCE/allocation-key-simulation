"""Pure simulation computation — the math ported from the legacy SimulateurMS.

Stress-tests an existing allocation key against real consumption/production
data and returns per-consumer, per-iteration and key-level metrics. This is a
pure function of ``(key, C, VA, consumer_names, method)`` — no DB, no network
I/O. The worker loads the data and persists the result.

Ported from ``SimulateurMS/simulateur_module/{simulateur,computation_library}``,
then corrected (December 2026) on three points; ``simulation.calculation_method``
is NULL for the runs made before.

* From the second iteration on, a PRORATA consumer's weight follows ``method``:
  what they still have to cover (what the CWaPE asks for, CD-23d27-CWaPE-0928,
  section 4.2) or their whole consumption, as before.
* What an iteration passes on is everything it had and nobody consumed. Shares
  that total less than 100 %, or a timestep where no PRORATA consumer needs
  anything, used to lose energy.
* The key's sharing rate and surplus are those of the whole injection. They used
  to be those of the first iteration's part of it, so that a key starting at 50 %
  could show a rate above 100 %.

Allocation modes (per consumer, per iteration), from
``energy_allocated_percentage``:
* FIXED (``>= 0``): ``allocated[t] = available_production[t] * pct``
* PRORATA (``== -1``): ``allocated[t] = available_production[t] * share[t]``
  where ``share`` is the consumer's fraction of what is measured by ``method``.
"""

from __future__ import annotations

import numpy as np

from shared.const import CalculationMethod
from simulation.inputs import SimulationInputError, SimulationKeyInput
from simulation.key_checks import is_prorata, require_computable
from simulation.result import ConsumerSimResult, IterationSimResult, KeySimResult


def _relu(x: np.ndarray) -> np.ndarray:
    """``max(0, x)`` element-wise, via the legacy ``(x + |x|) / 2`` form."""
    result: np.ndarray = (x + np.abs(x)) / 2.0
    return result


def _safe_divide(num: np.ndarray, den: np.ndarray) -> np.ndarray:
    """Element-wise division that yields 0 where the denominator is 0."""
    num = np.asarray(num, dtype=np.float64)
    den = np.asarray(den, dtype=np.float64)
    out = np.zeros(np.broadcast_shapes(num.shape, den.shape), dtype=np.float64)
    np.divide(num, den, out=out, where=den != 0)
    return out


def run_simulation(
    key: SimulationKeyInput,
    C: np.ndarray,
    VA: np.ndarray,
    consumer_names: list[str],
    *,
    method: CalculationMethod,
) -> KeySimResult:
    """Run the full multi-iteration simulation.

    ``C`` is the consumption matrix ``(n_consumers, T)`` whose rows are aligned
    to ``consumer_names``; ``VA`` is the production matrix ``(n_consumers, T)``
    with the production profile broadcast across every row. ``method`` is the
    regulator's (``shared.key_rules.calculation_method``).
    """
    require_computable(key)
    if not consumer_names:
        raise SimulationInputError("no consumers")

    C = np.asarray(C, dtype=np.float64)
    VA = np.asarray(VA, dtype=np.float64)
    n = len(consumer_names)
    if C.ndim != 2 or C.shape[0] != n:
        raise SimulationInputError(
            f"consumption matrix rows {C.shape} do not match consumer count {n}"
        )
    if VA.ndim != 2 or VA.shape[0] < 1 or VA.shape[1] != C.shape[1]:
        raise SimulationInputError(
            f"production matrix shape {VA.shape} incompatible with consumption {C.shape}"
        )

    timesteps = C.shape[1]
    production = VA[0]  # production series (all VA rows are identical)

    # What is still to cover, and the energy the iterations before left over.
    consumption_matrix = C
    carried_series = np.zeros(timesteps)
    released = 0.0  # share of the injection handed out so far

    iteration_results: list[IterationSimResult] = []

    for it in key.iterations:
        # A consumer the iteration does not name receives nothing from it.
        name_to_pct = {c.name: c.energy_allocated_percentage for c in it.consumers}
        pcts = np.array([name_to_pct.get(name, 0.0) for name in consumer_names], dtype=np.float64)

        # Production available to this iteration: its fraction of the injection
        # plus the surplus of the previous one. Rounding (require_computable
        # accepts 100.1 %) never hands out more than there is.
        share = max(min(it.energy_allocated_percentage, 1.0 - released), 0.0)
        released += share
        va_series = production * share + carried_series

        # Per-consumer allocation multiplier: the fixed fraction for FIXED
        # consumers, the weight at each timestep for PRORATA consumers.
        prorata_mask = np.array([is_prorata(pct) for pct in pcts])
        fixed = np.where(prorata_mask, 0.0, np.maximum(pcts, 0.0))
        fixed /= max(1.0, float(fixed.sum()))
        multiplier = np.broadcast_to(fixed[:, None], C.shape)
        if prorata_mask.any():
            measured = consumption_matrix if method is CalculationMethod.PRORATA_ON_REMAINING else C
            weights = _safe_divide(measured, measured.sum(axis=0)[None, :])  # (n, T)
            multiplier = np.where(prorata_mask[:, None], weights, multiplier)
        allocated_matrix = va_series[None, :] * multiplier  # (n, T)

        residual_matrix = _relu(consumption_matrix - allocated_matrix)
        surplus_matrix = _relu(allocated_matrix - consumption_matrix)
        consumed_matrix = np.minimum(consumption_matrix, allocated_matrix)

        # Iteration aggregates (sum across consumers per timestep).
        consumption_series = consumption_matrix.sum(axis=0)
        consumed_series = consumed_matrix.sum(axis=0)
        residual_series = residual_matrix.sum(axis=0)
        # Not the consumers' own surpluses alone: what no share covers is left too.
        surplus_series = np.maximum(va_series - consumed_series, 0.0)

        energy_allocated_total = float(va_series.sum())
        consumed_total = float(consumed_series.sum())
        consumption_total = float(consumption_series.sum())

        # sharing_rate = consumed / available production; 0 if either total is 0.
        if energy_allocated_total == 0 or consumed_total == 0:
            sharing_rate_series = np.zeros(timesteps)
            sharing_rate_total = 0.0
        else:
            sharing_rate_series = _safe_divide(consumed_series, va_series)
            sharing_rate_total = consumed_total / energy_allocated_total

        # self_sufficiency_rate = consumed / consumption; 0 if either total is 0.
        if consumption_total == 0 or consumed_total == 0:
            self_sufficiency_series = np.zeros(timesteps)
            self_sufficiency_total = 0.0
        else:
            self_sufficiency_series = _safe_divide(consumed_series, consumption_series)
            self_sufficiency_total = consumed_total / consumption_total

        consumers_out = [
            ConsumerSimResult(
                name=consumer_names[j],
                energy_allocated_percentage=float(pcts[j]),
                consumption=consumption_matrix[j].tolist(),
                consumption_total=float(consumption_matrix[j].sum()),
                energy_allocated=allocated_matrix[j].tolist(),
                energy_allocated_total=float(allocated_matrix[j].sum()),
                energy_allocated_consumed=consumed_matrix[j].tolist(),
                energy_allocated_consumed_total=float(consumed_matrix[j].sum()),
                residual_volume=residual_matrix[j].tolist(),
                residual_volume_total=float(residual_matrix[j].sum()),
                surplus=surplus_matrix[j].tolist(),
                surplus_total=float(surplus_matrix[j].sum()),
            )
            for j in range(n)
        ]

        iteration_results.append(
            IterationSimResult(
                number=it.number,
                energy_allocated_percentage=it.energy_allocated_percentage,
                consumption=consumption_series.tolist(),
                consumption_total=consumption_total,
                energy_allocated=va_series.tolist(),
                energy_allocated_total=energy_allocated_total,
                energy_allocated_consumed=consumed_series.tolist(),
                energy_allocated_consumed_total=consumed_total,
                residual_volume=residual_series.tolist(),
                residual_volume_total=float(residual_series.sum()),
                surplus=surplus_series.tolist(),
                surplus_total=float(surplus_series.sum()),
                sharing_rate=sharing_rate_series.tolist(),
                sharing_rate_total=sharing_rate_total,
                self_sufficiency_rate=self_sufficiency_series.tolist(),
                self_sufficiency_rate_total=self_sufficiency_total,
                consumers=consumers_out,
            )
        )

        consumption_matrix = residual_matrix
        carried_series = surplus_series

    # Key-level roll-ups (headline metrics):
    #   consumption comes from the first iteration, production is the whole
    #   injection; self-consumption is summed across the cascade; the residual
    #   (unmet demand) is the last iteration's; everything not consumed is
    #   surplus, the part of the injection no iteration hands out included: it
    #   all goes back to the producers.
    first = iteration_results[0]
    last = iteration_results[-1]
    consumed_total_all = float(sum(it.energy_allocated_consumed_total for it in iteration_results))
    consumption_total_key = first.consumption_total
    energy_allocated_total_key = float(production.sum())
    self_sufficiency_total_key = (
        consumed_total_all / consumption_total_key if consumption_total_key else 0.0
    )
    sharing_total_key = (
        consumed_total_all / energy_allocated_total_key if energy_allocated_total_key else 0.0
    )

    return KeySimResult(
        name=key.name,
        description=key.description,
        consumption_total=consumption_total_key,
        energy_allocated_total=energy_allocated_total_key,
        energy_allocated_consumed_total=consumed_total_all,
        residual_volume_total=last.residual_volume_total,
        surplus_total=max(energy_allocated_total_key - consumed_total_all, 0.0),
        self_sufficiency_rate_total=self_sufficiency_total_key,
        sharing_rate_total=sharing_total_key,
        iterations=iteration_results,
    )
