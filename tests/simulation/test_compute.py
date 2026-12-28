"""Golden-value tests for the ported simulation math.

Each case is hand-computed so a regression in ``run_simulation`` surfaces here
rather than silently in production numbers.
"""

import functools
import io
import re

import numpy as np
import openpyxl
import pytest

from shared.const import CalculationMethod
from shared.data_loading import ConsumerColumnsError, NonFiniteValueError, load
from simulation import compute
from simulation.inputs import (
    SimulationConsumerInput,
    SimulationInputError,
    SimulationIterationInput,
    SimulationKeyInput,
)
from simulation.key_mapping import consumer_names_of

run_simulation = functools.partial(
    compute.run_simulation, method=CalculationMethod.PRORATA_ON_REMAINING
)


def _key(iterations: list[SimulationIterationInput]) -> SimulationKeyInput:
    return SimulationKeyInput(name="k", description="d", iterations=iterations)


def _it(number: int, pct: float, consumers: list[tuple[str, float]]) -> SimulationIterationInput:
    return SimulationIterationInput(
        number=number,
        energy_allocated_percentage=pct,
        consumers=[
            SimulationConsumerInput(name=name, energy_allocated_percentage=p)
            for name, p in consumers
        ],
    )


def _va(production: list[float], n: int) -> np.ndarray:
    return np.tile(np.array(production, dtype=float), (n, 1))


def test_single_iteration_fixed():
    key = _key([_it(1, 1.0, [("A", 0.3), ("B", 0.5), ("C", 0.2)])])
    C = np.array([[160.0], [300.0], [350.0]])
    res = run_simulation(key, C, _va([1000.0], 3), ["A", "B", "C"])
    it = res.iterations[0]

    assert it.consumption_total == pytest.approx(810)
    assert it.energy_allocated_total == pytest.approx(1000)
    assert it.energy_allocated_consumed_total == pytest.approx(660)  # 160+300+200
    assert it.residual_volume_total == pytest.approx(150)  # C unmet
    assert it.surplus_total == pytest.approx(340)  # A 140 + B 200
    assert it.sharing_rate_total == pytest.approx(0.66)  # 660/1000
    assert it.self_sufficiency_rate_total == pytest.approx(660 / 810)

    cons_c = it.consumers[2]
    assert cons_c.energy_allocated_consumed_total == pytest.approx(200)
    assert cons_c.residual_volume_total == pytest.approx(150)
    assert cons_c.surplus_total == pytest.approx(0)

    # Single iteration -> key roll-ups mirror it.
    assert res.consumption_total == pytest.approx(810)
    assert res.energy_allocated_consumed_total == pytest.approx(660)
    assert res.surplus_total == pytest.approx(340)
    assert res.residual_volume_total == pytest.approx(150)
    assert res.sharing_rate_total == pytest.approx(0.66)
    assert res.self_sufficiency_rate_total == pytest.approx(660 / 810)


def test_single_iteration_prorata():
    key = _key([_it(1, 1.0, [("A", -1), ("B", -1)])])
    C = np.array([[200.0], [300.0]])
    res = run_simulation(key, C, _va([1000.0], 2), ["A", "B"])
    it = res.iterations[0]

    assert it.consumers[0].energy_allocated_total == pytest.approx(400)  # 1000*200/500
    assert it.consumers[1].energy_allocated_total == pytest.approx(600)  # 1000*300/500
    assert it.energy_allocated_consumed_total == pytest.approx(500)
    assert it.self_sufficiency_rate_total == pytest.approx(1.0)
    assert it.sharing_rate_total == pytest.approx(0.5)


def test_two_iterations_surplus_feedback():
    key = _key([_it(1, 0.5, [("A", 1.0)]), _it(2, 0.5, [("A", 1.0)])])
    C = np.array([[100.0]])
    res = run_simulation(key, C, _va([1000.0], 1), ["A"])
    it0, it1 = res.iterations

    assert it0.energy_allocated_total == pytest.approx(500)  # 1000*0.5
    assert it0.energy_allocated_consumed_total == pytest.approx(100)
    assert it0.surplus_total == pytest.approx(400)

    # iter1 production = 1000*0.5 + carried surplus 400 = 900; demand = prev residual = 0
    assert it1.energy_allocated_total == pytest.approx(900)
    assert it1.consumption_total == pytest.approx(0)
    assert it1.energy_allocated_consumed_total == pytest.approx(0)
    assert it1.surplus_total == pytest.approx(900)

    assert res.consumption_total == pytest.approx(100)  # from iteration 0
    assert res.energy_allocated_consumed_total == pytest.approx(100)  # summed cascade
    assert res.surplus_total == pytest.approx(900)  # final
    assert res.residual_volume_total == pytest.approx(0)  # final
    assert res.self_sufficiency_rate_total == pytest.approx(1.0)


def test_multi_timestep_fixed():
    key = _key([_it(1, 1.0, [("A", 0.3)])])
    C = np.array([[160.0, 80.0]])
    res = run_simulation(key, C, _va([1000.0, 500.0], 1), ["A"])
    it = res.iterations[0]

    assert it.energy_allocated == pytest.approx([1000.0, 500.0])
    assert it.consumers[0].energy_allocated == pytest.approx([300.0, 150.0])
    assert it.consumers[0].surplus == pytest.approx([140.0, 70.0])
    assert it.energy_allocated_consumed_total == pytest.approx(240)
    assert it.self_sufficiency_rate_total == pytest.approx(1.0)
    assert it.sharing_rate_total == pytest.approx(240 / 1500)


def test_zero_consumption_prorata_no_nan():
    key = _key([_it(1, 1.0, [("A", -1), ("B", -1)])])
    C = np.array([[0.0], [0.0]])
    res = run_simulation(key, C, _va([1000.0], 2), ["A", "B"])
    it = res.iterations[0]

    assert it.self_sufficiency_rate_total == 0.0
    assert it.sharing_rate_total == 0.0
    for cons in it.consumers:
        assert all(np.isfinite(cons.energy_allocated))
        assert cons.energy_allocated_total == pytest.approx(0.0)


def test_consumer_order_independent_of_iteration_listing():
    # Consumers listed in a different order than consumer_names must still align.
    key = _key([_it(1, 1.0, [("B", 0.5), ("A", 0.3)])])
    C = np.array([[160.0], [300.0]])  # row 0 = A, row 1 = B
    res = run_simulation(key, C, _va([1000.0], 2), ["A", "B"])
    by_name = {c.name: c for c in res.iterations[0].consumers}
    assert by_name["A"].energy_allocated_total == pytest.approx(300)  # 1000*0.3
    assert by_name["B"].energy_allocated_total == pytest.approx(500)  # 1000*0.5


def test_empty_iterations_raises():
    with pytest.raises(SimulationInputError):
        run_simulation(_key([]), np.zeros((1, 1)), np.zeros((1, 1)), ["A"])


def test_a_consumer_an_iteration_does_not_name_receives_nothing():
    key = _key([_it(1, 1.0, [("A", 1.0)]), _it(2, 0.0, [("B", 1.0)])])
    assert consumer_names_of(key) == ["A", "B"]
    res = run_simulation(key, np.array([[30.0], [50.0]]), _va([100.0], 2), ["A", "B"])
    first, second = res.iterations
    assert [c.energy_allocated_consumed_total for c in first.consumers] == [30, 0]
    assert [c.energy_allocated_consumed_total for c in second.consumers] == [0, 50]


# ---- the CWaPE's worked examples --------------------------------------------
# CD-23d27-CWaPE-0928, section 4: 1,000 kWh injected in one quarter of an hour, four
# participants who consume 160, 300, 350 and 120 kWh.

_CWAPE_NAMES = ["P1", "P2", "P3", "P4"]
_CWAPE_CONSUMPTION = np.array([[160.0], [300.0], [350.0], [120.0]])
_EQUAL = [(name, 0.25) for name in _CWAPE_NAMES]
_SPECIFIC = list(zip(_CWAPE_NAMES, [0.4, 0.2, 0.2, 0.2], strict=True))
_PRORATA = [(name, -1.0) for name in _CWAPE_NAMES]


@pytest.mark.parametrize(
    ("iterations", "shared"),
    [
        ([_EQUAL], 780),
        ([_SPECIFIC], 680),
        ([_PRORATA], 930),
        ([_EQUAL, _PRORATA], 930),
    ],
    ids=["egalitarian", "specific", "prorata", "egalitarian-then-prorata"],
)
def test_the_cwape_examples(iterations, shared):
    key = _key(
        [_it(n, 1.0 if n == 1 else 0.0, consumers) for n, consumers in enumerate(iterations, 1)]
    )
    res = run_simulation(key, _CWAPE_CONSUMPTION, _va([1000.0], 4), _CWAPE_NAMES)
    assert res.energy_allocated_consumed_total == pytest.approx(shared)
    assert res.surplus_total == pytest.approx(1000 - shared)
    assert res.sharing_rate_total == pytest.approx(shared / 1000)


def test_a_regulator_without_rules_keeps_the_prorata_on_the_whole_consumption():
    key = _key([_it(1, 1.0, _EQUAL), _it(2, 0.0, _PRORATA)])
    res = compute.run_simulation(
        key,
        _CWAPE_CONSUMPTION,
        _va([1000.0], 4),
        _CWAPE_NAMES,
        method=CalculationMethod.PRORATA_ON_INITIAL,
    )
    assert res.energy_allocated_consumed_total == pytest.approx(912.80, abs=0.01)


# ---- no energy lost, none invented ------------------------------------------


def test_fixed_shares_below_100_leave_the_rest_to_the_next_iteration():
    key = _key([_it(1, 1.0, [("A", 0.5), ("B", 0.4)]), _it(2, 0.0, [("A", 0.5), ("B", 0.5)])])
    res = run_simulation(key, np.array([[500.0], [500.0]]), _va([1000.0], 2), ["A", "B"])
    assert res.iterations[0].surplus_total == pytest.approx(100)  # what no share covers
    assert res.iterations[1].energy_allocated_total == pytest.approx(100)
    assert res.energy_allocated_consumed_total == pytest.approx(950)
    assert res.surplus_total == pytest.approx(50)


def test_prorata_leaves_what_nobody_needs():
    key = _key([_it(1, 1.0, _PRORATA)])
    res = run_simulation(key, np.zeros((4, 1)), _va([1000.0], 4), _CWAPE_NAMES)
    assert res.surplus_total == pytest.approx(1000)


def test_rates_are_of_the_whole_injection():
    # Half of the injection, then the rest: 1,000 kWh are shared, not the first 500.
    key = _key([_it(1, 0.5, [("A", 1.0)]), _it(2, 0.5, [("A", 1.0)])])
    res = run_simulation(key, np.array([[950.0]]), _va([1000.0], 1), ["A"])
    assert res.energy_allocated_total == pytest.approx(1000)
    assert res.sharing_rate_total == pytest.approx(0.95)


def test_injection_no_iteration_hands_out_is_surplus():
    key = _key([_it(1, 0.5, [("A", 1.0)])])
    res = run_simulation(key, np.array([[800.0]]), _va([1000.0], 1), ["A"])
    assert res.energy_allocated_consumed_total == pytest.approx(500)
    assert res.surplus_total == pytest.approx(500)
    assert res.sharing_rate_total == pytest.approx(0.5)


def test_rounding_up_never_hands_out_more_than_there_is():
    key = _key([_it(1, 1.0005, [("A", 0.3335), ("B", 0.3335), ("C", 0.3335)])])
    res = run_simulation(key, np.full((3, 1), 900.0), _va([1000.0], 3), ["A", "B", "C"])
    assert res.energy_allocated_consumed_total == pytest.approx(1000)
    assert res.surplus_total == pytest.approx(0)
    # The key is reported as it was, not as it was rounded.
    assert res.iterations[0].consumers[0].energy_allocated_percentage == 0.3335


@pytest.mark.parametrize(
    ("iterations", "message"),
    [
        ([_it(1, 1.0, [("A", 0.6), ("B", 0.5)])], "iteration 1 hands out 110.00%"),
        ([_it(1, 1.0, [("A", 0.6), ("B", -1.0)])], "beside participants who share all of it"),
        ([_it(1, 1.0, [("A", -0.5), ("B", 1.0)])], "gives 'A' a negative share"),
        ([_it(1, 0.7, [("A", 1.0)]), _it(2, 0.7, [("A", 1.0)])], "iteration 2 takes the share"),
        ([_it(1, -0.2, [("A", 1.0)])], "iteration 1 takes the share"),
    ],
    ids=["fixed-total", "mixed", "negative", "injection-total", "negative-injection"],
)
def test_a_key_that_shares_energy_that_does_not_exist_is_refused(iterations, message):
    with pytest.raises(SimulationInputError, match=re.escape(message)):
        run_simulation(_key(iterations), np.ones((2, 1)), _va([1.0], 2), ["A", "B"])


def test_data_loading_by_name_and_roundtrip():
    csv = b"prod,A,B\n1000,200,300\n"
    raw = load(csv, "data.csv", "prod", ["A", "B"])
    assert raw.consumer_names == ["A", "B"]
    assert raw.C.shape == (2, 1)
    res = run_simulation(
        _key([_it(1, 1.0, [("A", -1), ("B", -1)])]), raw.C, raw.VA, raw.consumer_names
    )
    assert res.energy_allocated_consumed_total == pytest.approx(500)


def test_data_loading_missing_consumer_column_raises():
    csv = b"prod,A\n1000,200\n"
    with pytest.raises(ConsumerColumnsError):
        load(csv, "data.csv", "prod", ["A", "B"])


@pytest.mark.parametrize(
    ("csv", "message"),
    [
        (
            b"prod,A,B\n10,1,2\n10,,2\n10,1,\n10,,2\n",
            "column 'A' has 2 empty or non-numeric cell(s), the first in data row 2",
        ),
        (b"prod,A,B\n10,1,2\n,1,2\n", "column 'prod' has 1 empty"),
        (
            b"prod,A,B\n10,1,inf\n",
            "column 'B' has 1 empty or non-numeric cell(s), the first in data row 1",
        ),
        (b"prod,A,B\n10,1,NaN\n", "column 'B'"),
    ],
    ids=["consumer", "injection", "inf", "nan"],
)
def test_data_loading_refuses_empty_and_non_finite_cells(csv, message):
    # One NaN used to make every total of the run NaN, which the API answered with a 500.
    with pytest.raises(NonFiniteValueError, match=re.escape(message)):
        load(csv, "data.csv", "prod", ["A", "B"])


def test_data_loading_refuses_an_empty_xlsx_cell():
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    for row in (["prod", "A"], [10, 1], [10, None], [10, 3]):
        sheet.append(row)
    content = io.BytesIO()
    workbook.save(content)

    with pytest.raises(NonFiniteValueError, match="column 'A' has 1 .* data row 2"):
        load(content.getvalue(), "data.xlsx", "prod", ["A"])


def test_data_loading_ignores_empty_cells_in_other_columns():
    csv = b"prod,A,notes\n10,1,\n10,2,x\n"
    raw = load(csv, "data.csv", "prod", ["A"])
    assert raw.C.tolist() == [[1.0, 2.0]]
