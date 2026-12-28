"""Failure-path tests for the worker dispatcher.

The per-message handler is invoked directly with a ``FakeMsg`` so no live NATS
or Postgres is needed. Collaborators (``_snapshot_simulation``, ``storage``,
``_read_crm_key``, ``from_crm_allocation_key`` / ``consumer_names_of``,
``data_loading.load``, ``run_simulation``, ``persistence.save_*``) are patched
on the dispatcher module so the tests exercise only its branching.

Cleanup contract: ``storage.delete`` is called exactly once for every terminal
outcome (success, key-not-found, parse failure, compute failure). It is NOT
called on transient NAKs (the redelivered message still needs the file) nor
when the object was already missing.
"""

from __future__ import annotations

import dataclasses
import os
from unittest.mock import AsyncMock, MagicMock

import numpy as np
import pytest
from sqlalchemy.exc import OperationalError

from core.queue.helper import Event
from shared import problem_size
from shared.const import DataSource
from shared.data_loading import SimulationRawData
from shared.data_loading import load as parse_upload
from simulation.inputs import (
    SimulationConsumerInput,
    SimulationIterationInput,
    SimulationKeyInput,
)
from simulation.result import KeySimResult
from worker import dispatcher

_KEY = "simulations/1/test-uuid/data.csv"


class FakeMsg:
    def __init__(self, data: bytes) -> None:
        self.data = data
        self.acked = False
        self.naked = False
        self.nak_delay: int | None = None

    async def ack(self) -> None:
        self.acked = True

    async def nak(self, delay: int | None = None) -> None:
        self.naked = True
        self.nak_delay = delay


def _event_bytes(simulation_id) -> bytes:
    return Event(type="simulation.requested", data={"simulation_id": simulation_id}).encode()


def _snapshot(*, status: int = 0, file_storage_key: str = _KEY) -> dispatcher._SimulationSnapshot:
    return dispatcher._SimulationSnapshot(
        id=1,
        source=DataSource.FILE,
        file_storage_key=file_storage_key,
        file_name="data.csv",
        injection_name="production",
        id_sharing_operation=None,
        period_start=None,
        period_end=None,
        id_key=10,
        id_community=1,
        status=int(status),
    )


def _read(path: str) -> bytes:
    with open(path, "rb") as file:
        return file.read()


def _raw() -> SimulationRawData:
    """One participant over four timesteps."""
    return SimulationRawData(C=np.zeros((1, 4)), VA=np.ones((1, 4)), consumer_names=["C0"])


def _key(iterations: int = 1) -> SimulationKeyInput:
    return SimulationKeyInput(
        name="k",
        description="d",
        iterations=[
            SimulationIterationInput(
                number=number,
                energy_allocated_percentage=1.0,
                consumers=[SimulationConsumerInput(name="C0", energy_allocated_percentage=-1.0)],
            )
            for number in range(iterations)
        ],
    )


def _result() -> KeySimResult:
    return KeySimResult(
        name="k",
        description="d",
        consumption_total=0.0,
        energy_allocated_total=0.0,
        energy_allocated_consumed_total=0.0,
        residual_volume_total=0.0,
        surplus_total=0.0,
        self_sufficiency_rate_total=0.0,
        sharing_rate_total=0.0,
        iterations=[],
    )


@pytest.fixture
def patched_save(monkeypatch):
    save_success = AsyncMock()
    save_failure = AsyncMock()
    monkeypatch.setattr(dispatcher.persistence, "save_success", save_success)
    monkeypatch.setattr(dispatcher.persistence, "save_failure", save_failure)
    return save_success, save_failure


@pytest.fixture
def patched_storage(monkeypatch):
    download = AsyncMock(return_value=b"file-bytes")
    delete = AsyncMock()
    monkeypatch.setattr(dispatcher.storage, "download", download)
    monkeypatch.setattr(dispatcher.storage, "delete", delete)
    return download, delete


@pytest.fixture
def stub_pipeline(monkeypatch, patched_storage):
    """Default-success patches so each test overrides only the step it exercises."""
    monkeypatch.setattr(dispatcher, "_snapshot_simulation", AsyncMock(return_value=_snapshot()))
    monkeypatch.setattr(dispatcher, "_read_crm_key", AsyncMock(return_value=MagicMock()))
    monkeypatch.setattr(dispatcher, "from_crm_allocation_key", MagicMock(return_value=_key()))
    monkeypatch.setattr(dispatcher, "consumer_names_of", MagicMock(return_value=["C0"]))
    monkeypatch.setattr(dispatcher.data_loading, "load", MagicMock(return_value=_raw()))
    monkeypatch.setattr(dispatcher, "run_simulation", MagicMock(return_value=_result()))


# ---- Malformed events ------------------------------------------------------


async def test_acks_and_drops_invalid_json(patched_save, patched_storage):
    save_success, save_failure = patched_save
    _download, delete = patched_storage
    await dispatcher._make_handler()(FakeMsg(b"not json"))
    # No exception, message dropped via ack — assert via a fresh msg
    msg = FakeMsg(b"not json")
    await dispatcher._make_handler()(msg)
    assert msg.acked and not msg.naked
    save_failure.assert_not_awaited()
    delete.assert_not_awaited()


async def test_acks_when_simulation_id_missing(patched_save, patched_storage):
    _ss, save_failure = patched_save
    _download, delete = patched_storage
    msg = FakeMsg(Event(type="simulation.requested", data={"oops": 1}).encode())
    await dispatcher._make_handler()(msg)
    assert msg.acked and not msg.naked
    save_failure.assert_not_awaited()
    delete.assert_not_awaited()


async def test_acks_when_simulation_id_not_int(patched_save, patched_storage):
    msg = FakeMsg(Event(type="simulation.requested", data={"simulation_id": "x"}).encode())
    await dispatcher._make_handler()(msg)
    assert msg.acked and not msg.naked


# ---- Happy path ------------------------------------------------------------


async def test_happy_path_acks_and_deletes(monkeypatch, patched_save, stub_pipeline):
    save_success, save_failure = patched_save
    delete = dispatcher.storage.delete
    msg = FakeMsg(_event_bytes(1))
    await dispatcher._make_handler()(msg)
    assert msg.acked and not msg.naked
    save_success.assert_awaited_once()
    save_failure.assert_not_awaited()
    delete.assert_awaited_once_with(_KEY)


async def test_already_non_pending_acks_without_processing(
    monkeypatch, patched_save, patched_storage
):
    save_success, save_failure = patched_save
    _download, delete = patched_storage
    monkeypatch.setattr(
        dispatcher, "_snapshot_simulation", AsyncMock(return_value=_snapshot(status=1))
    )
    msg = FakeMsg(_event_bytes(1))
    await dispatcher._make_handler()(msg)
    assert msg.acked
    save_success.assert_not_awaited()
    delete.assert_awaited_once_with(_KEY)  # idempotent cleanup


# ---- Deterministic failures (ack + FAILED + delete) ------------------------


async def test_key_not_found_marks_failed(monkeypatch, patched_save, stub_pipeline):
    save_success, save_failure = patched_save
    monkeypatch.setattr(dispatcher, "_read_crm_key", AsyncMock(return_value=None))
    msg = FakeMsg(_event_bytes(1))
    await dispatcher._make_handler()(msg)
    assert msg.acked and not msg.naked
    save_failure.assert_awaited_once()
    assert save_failure.await_args.args[1].startswith("key_not_found:")
    dispatcher.storage.delete.assert_awaited_once_with(_KEY)


async def test_parse_failure_marks_failed(monkeypatch, patched_save, stub_pipeline):
    save_success, save_failure = patched_save
    monkeypatch.setattr(
        dispatcher.data_loading,
        "load",
        MagicMock(side_effect=dispatcher.data_loading.ConsumerColumnsError("missing C1")),
    )
    msg = FakeMsg(_event_bytes(1))
    await dispatcher._make_handler()(msg)
    assert msg.acked and not msg.naked
    save_failure.assert_awaited_once()
    assert save_failure.await_args.args[1].startswith("parse_failed:")
    dispatcher.storage.delete.assert_awaited_once_with(_KEY)


async def test_empty_cell_marks_failed_before_the_solve(monkeypatch, patched_save, stub_pipeline):
    # The real parser: pandas reads the empty cell as NaN, which used to make
    # every total NaN and the finished run unreadable through the API.
    save_success, save_failure = patched_save
    monkeypatch.setattr(dispatcher.data_loading, "load", parse_upload)
    dispatcher.storage.download.return_value = b"production,C0\n10,1\n10,\n"
    solve = MagicMock(return_value=_result())
    monkeypatch.setattr(dispatcher, "run_simulation", solve)
    msg = FakeMsg(_event_bytes(1))

    await dispatcher._make_handler()(msg)

    assert msg.acked and not msg.naked
    save_failure.assert_awaited_once_with(
        1,
        "parse_failed: column 'C0' has 1 empty or non-numeric cell(s), the first in data row 2",
        error_code="FILE_NON_NUMERIC_VALUE",
        error_params={"column": "C0", "row": 2},
    )
    save_success.assert_not_awaited()
    solve.assert_not_called()
    dispatcher.storage.delete.assert_awaited_once_with(_KEY)


@pytest.mark.parametrize(
    ("content", "file_name", "error_code", "error_params"),
    [
        (b"production,C0\n1,2\n", "data.ods", "FILE_UNSUPPORTED_FORMAT", None),
        (b"production,C0\n", "data.csv", "FILE_EMPTY", None),
        (
            b"P,C0\n1,2\n",
            "data.csv",
            "FILE_INJECTION_COLUMN_NOT_FOUND",
            {"columns": ["production"]},
        ),
        (b"production,C1\n1,2\n", "data.csv", "FILE_CONSUMER_COLUMNS_MISSING", {"columns": ["C0"]}),
        (b"not a workbook", "data.xlsx", "FILE_UNREADABLE", None),
    ],
    ids=["format", "empty", "injection", "consumers", "unreadable"],
)
async def test_a_file_that_cannot_be_used_fails_with_its_code(
    content, file_name, error_code, error_params, monkeypatch, patched_save, stub_pipeline
):
    save_success, save_failure = patched_save
    monkeypatch.setattr(dispatcher.data_loading, "load", parse_upload)
    snapshot = dataclasses.replace(_snapshot(), file_name=file_name)
    monkeypatch.setattr(dispatcher, "_snapshot_simulation", AsyncMock(return_value=snapshot))
    dispatcher.storage.download.return_value = content
    msg = FakeMsg(_event_bytes(1))

    await dispatcher._make_handler()(msg)

    assert msg.acked and not msg.naked
    save_failure.assert_awaited_once()
    assert save_failure.await_args.args[1].startswith("parse_failed")
    assert save_failure.await_args.kwargs["error_code"] == error_code
    assert save_failure.await_args.kwargs.get("error_params") == error_params
    save_success.assert_not_awaited()
    dispatcher.storage.delete.assert_awaited_once_with(_KEY)


async def test_a_column_mapping_drives_the_parse(monkeypatch, patched_save, stub_pipeline):
    _save_success, save_failure = patched_save
    monkeypatch.setattr(dispatcher.data_loading, "load", parse_upload)
    snapshot = dataclasses.replace(
        _snapshot(),
        injection_name=None,
        column_mapping={"consumers": {"C0": "consumption:1"}, "injection": ["inj:1", "inj:2"]},
    )
    monkeypatch.setattr(dispatcher, "_snapshot_simulation", AsyncMock(return_value=snapshot))
    dispatcher.storage.download.return_value = (
        b"#optimce-consumption-v1;format=ores;restored_cells=0\n"
        b"timestamp,consumption:1,inj:1,inj:2\n2025-03-01T00:00:00Z,0.5,1,2\n"
    )
    solve = MagicMock(return_value=_result())
    monkeypatch.setattr(dispatcher, "run_simulation", solve)

    await dispatcher._make_handler()(FakeMsg(_event_bytes(1)))

    save_failure.assert_not_awaited()
    _key_input, consumption, production, names = solve.call_args.args
    assert names == ["C0"]
    assert consumption.tolist() == [[0.5]]
    assert production.tolist() == [[3]]


@pytest.mark.parametrize(
    ("regulator", "method"),
    [("BE-WAL-CWAPE", "PRORATA_ON_REMAINING"), ("BE-BRU-BRUGEL", "PRORATA_ON_INITIAL")],
)
async def test_the_communitys_regulator_says_how_the_key_is_computed(
    regulator, method, monkeypatch, patched_save, stub_pipeline
):
    save_success, _save_failure = patched_save
    monkeypatch.setattr(dispatcher, "_read_crm_regulator", AsyncMock(return_value=regulator))

    await dispatcher._make_handler()(FakeMsg(_event_bytes(1)))

    assert dispatcher.run_simulation.call_args.kwargs == {"method": method}
    assert save_success.await_args.args[3] == method


async def test_compute_error_marks_failed(monkeypatch, patched_save, stub_pipeline):
    save_success, save_failure = patched_save
    monkeypatch.setattr(
        dispatcher,
        "run_simulation",
        MagicMock(side_effect=dispatcher.SimulationInputError("bad key")),
    )
    msg = FakeMsg(_event_bytes(1))
    await dispatcher._make_handler()(msg)
    assert msg.acked and not msg.naked
    save_failure.assert_awaited_once()
    assert save_failure.await_args.args[1].startswith("simulation_failed:")
    dispatcher.storage.delete.assert_awaited_once_with(_KEY)


async def test_storage_object_missing_marks_failed_no_delete(
    monkeypatch, patched_save, patched_storage, stub_pipeline
):
    save_success, save_failure = patched_save
    download, delete = patched_storage
    download.side_effect = dispatcher.storage.ObjectNotFound("gone")
    # stub_pipeline is what makes the CRM key read succeed. It runs before the
    # source is loaded now (both source paths need the key's participant names),
    # so it has to pass for this test to reach the storage branch it is about.
    msg = FakeMsg(_event_bytes(1))
    await dispatcher._make_handler()(msg)
    assert msg.acked
    save_failure.assert_awaited_once_with(1, "storage_object_missing")
    delete.assert_not_awaited()


# ---- Transient failures (nak + NO delete) ----------------------------------


async def test_storage_transient_naks_no_delete(
    monkeypatch, patched_save, patched_storage, stub_pipeline
):
    save_success, save_failure = patched_save
    download, delete = patched_storage
    download.side_effect = dispatcher.storage.TransientStorageError("503")
    msg = FakeMsg(_event_bytes(1))
    await dispatcher._make_handler()(msg)
    assert msg.naked and not msg.acked
    assert msg.nak_delay == dispatcher._NAK_RETRY_DELAY_SECONDS
    save_failure.assert_not_awaited()
    delete.assert_not_awaited()


async def test_crm_read_error_naks_no_delete(monkeypatch, patched_save, stub_pipeline):
    save_success, save_failure = patched_save
    monkeypatch.setattr(
        dispatcher,
        "_read_crm_key",
        AsyncMock(side_effect=OperationalError("SELECT 1", {}, Exception("crm down"))),
    )
    msg = FakeMsg(_event_bytes(1))
    await dispatcher._make_handler()(msg)
    assert msg.naked and not msg.acked
    save_failure.assert_not_awaited()
    dispatcher.storage.delete.assert_not_awaited()


async def test_persist_failure_naks_no_delete(monkeypatch, patched_save, stub_pipeline):
    save_success, save_failure = patched_save
    save_success.side_effect = OperationalError("UPDATE", {}, Exception("conn lost"))
    msg = FakeMsg(_event_bytes(1))
    await dispatcher._make_handler()(msg)
    assert msg.naked and not msg.acked
    assert msg.nak_delay == dispatcher._NAK_RETRY_DELAY_SECONDS
    dispatcher.storage.delete.assert_not_awaited()


# ---- The per-timestep series: a file from the solve, deleted after ---------


async def test_success_hands_persistence_the_series_file_then_deletes_it(
    patched_save, stub_pipeline, tmp_path
):
    save_success, _save_failure = patched_save
    seen: dict = {}

    async def save(simulation_id, result, timeseries_path, method):
        seen["result"] = result
        seen["json"] = _read(timeseries_path)

    save_success.side_effect = save
    msg = FakeMsg(_event_bytes(1))

    await dispatcher._make_handler()(msg)

    assert msg.acked
    assert seen["result"] == _result()
    assert seen["json"] == b'{"iterations": []}'
    assert os.listdir(tmp_path) == []  # tests/worker/conftest.py points tempfile here


async def test_persist_failure_still_deletes_the_series_file(patched_save, stub_pipeline, tmp_path):
    save_success, _save_failure = patched_save
    save_success.side_effect = OperationalError("UPDATE", {}, Exception("conn lost"))
    msg = FakeMsg(_event_bytes(1))

    await dispatcher._make_handler()(msg)

    assert msg.naked
    save_success.assert_awaited_once()
    assert os.listdir(tmp_path) == []


# ---- Too large to run: refused on the parsed shape, before the solve -------


async def test_run_too_large_fails_before_the_solve(monkeypatch, patched_save, stub_pipeline):
    # 1 participant x 4 timesteps x 2 iterations = 8 cells, one over the limit.
    monkeypatch.setattr(problem_size, "MAX_SIMULATION_CELLS", 7)
    monkeypatch.setattr(dispatcher, "from_crm_allocation_key", MagicMock(return_value=_key(2)))
    save_success, save_failure = patched_save
    msg = FakeMsg(_event_bytes(1))

    await dispatcher._make_handler()(msg)

    assert msg.acked and not msg.naked
    dispatcher.run_simulation.assert_not_called()
    save_success.assert_not_awaited()
    save_failure.assert_awaited_once()
    assert save_failure.await_args.args[1] == (
        "simulation_too_large: 1 participants x 4 timesteps x 2 iterations = 8 cells "
        "exceed the 7 limit; shorten the period, or simulate a key with fewer "
        "participants or iterations"
    )
    dispatcher.storage.delete.assert_awaited_once_with(_KEY)


async def test_run_at_the_limit_is_solved(monkeypatch, patched_save, stub_pipeline):
    monkeypatch.setattr(problem_size, "MAX_SIMULATION_CELLS", 8)
    monkeypatch.setattr(dispatcher, "from_crm_allocation_key", MagicMock(return_value=_key(2)))
    save_success, save_failure = patched_save
    msg = FakeMsg(_event_bytes(1))

    await dispatcher._make_handler()(msg)

    assert msg.acked
    dispatcher.run_simulation.assert_called_once()
    save_success.assert_awaited_once()
    save_failure.assert_not_awaited()


# ---- Unhandled error in snapshot (catch-all → ack + FAILED, no delete) -----


async def test_snapshot_raises_acks_with_unhandled_error(
    monkeypatch, patched_save, patched_storage
):
    save_success, save_failure = patched_save
    _download, delete = patched_storage
    monkeypatch.setattr(
        dispatcher,
        "_snapshot_simulation",
        AsyncMock(side_effect=OperationalError("SELECT 1", {}, Exception("db down"))),
    )
    msg = FakeMsg(_event_bytes(55))
    await dispatcher._make_handler()(msg)
    assert msg.acked and not msg.naked
    save_failure.assert_awaited_once_with(55, "unhandled_worker_error")
    delete.assert_not_awaited()
