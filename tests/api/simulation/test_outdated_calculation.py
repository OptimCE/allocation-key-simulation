"""A result from the former calculation is flagged where a new run would differ."""

import pytest

from api.simulation.mappers import to_simulation_detail
from shared.const import SimulationStatus
from shared.models.local_models import (
    SimulationConsumerResultModel,
    SimulationIterationResultModel,
    SimulationKeyResultModel,
    SimulationModel,
)


def _outdated(
    iterations: list[tuple[float, list[float]]], *, surplus: float = 20.0, method: str | None = None
) -> bool:
    """``outdated_calculation`` of a run of 100 kWh, 80 of them consumed."""
    totals = {
        "consumption_total": 100.0,
        "energy_allocated_total": 100.0,
        "energy_allocated_consumed_total": 80.0,
        "residual_volume_total": 20.0,
        "surplus_total": surplus,
    }
    rates = {"sharing_rate_total": 0.8, "self_sufficiency_rate_total": 0.8}
    simulation = SimulationModel(
        id=1,
        name="S",
        status=SimulationStatus.SUCCESS,
        id_key=1,
        key_name="K",
        calculation_method=method,
        key_result=SimulationKeyResultModel(
            name="K",
            description="d",
            **totals,
            **rates,
            iterations=[
                SimulationIterationResultModel(
                    number=number,
                    energy_allocated_percentage=share,
                    **totals,
                    **rates,
                    consumers=[
                        SimulationConsumerResultModel(
                            name=f"C{i}", energy_allocated_percentage=percentage, **totals
                        )
                        for i, percentage in enumerate(percentages)
                    ],
                )
                for number, (share, percentages) in enumerate(iterations, 1)
            ],
        ),
    )
    return to_simulation_detail(simulation).outdated_calculation


_FIXED = [0.5, 0.5]
_PRORATA = [-1.0, -1.0]


@pytest.mark.parametrize(
    "iterations",
    [[(1.0, _FIXED)], [(1.0, _PRORATA)], [(1.0, _PRORATA), (0.0, _FIXED)]],
    ids=["fixed", "prorata", "prorata-then-fixed"],
)
def test_the_correction_changes_nothing_for_these(iterations):
    assert _outdated(iterations) is False


@pytest.mark.parametrize(
    "iterations",
    [[(1.0, _FIXED), (0.0, _PRORATA)], [(0.6, _FIXED), (0.4, _FIXED)]],
    ids=["prorata-after-the-first", "first-below-100"],
)
def test_the_correction_changes_these(iterations):
    assert _outdated(iterations) is True
    # Not once they were computed with a recorded method.
    assert _outdated(iterations, method="PRORATA_ON_REMAINING") is False


def test_energy_neither_consumed_nor_left_over_is_the_former_calculation():
    assert _outdated([(1.0, _PRORATA)], surplus=5.0) is True


def test_a_run_without_a_result_is_not_outdated():
    simulation = SimulationModel(
        id=1, name="S", status=SimulationStatus.PENDING, id_key=1, key_name="K"
    )
    assert to_simulation_detail(simulation).outdated_calculation is False
