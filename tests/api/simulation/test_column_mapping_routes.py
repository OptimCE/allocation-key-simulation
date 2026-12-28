"""``POST /`` with a column mapping, and what the run's detail says of it.

Same stack as ``test_routes.py``: real Postgres, storage and NATS mocked where
``api.simulation.service`` imports them.
"""

import json
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy import select, text

from api.simulation import service as service_module
from core.database.models import Community
from shared import problem_size
from shared.const import FileErrorCode, SimulationStatus
from shared.models.local_models import SimulationModel
from tests.factories.simulation_factory import create_crm_key, create_simulation
from tests.factories.subscription_factory import create_community, create_subscription

# The default key has the participants C0 and C1.
_MAPPING = {
    "consumers": {"C0": "consumption:1", "C1": "consumption:2"},
    "injection": ["injection:1", "injection:2"],
}
_FILE = (
    "data.csv",
    b"#optimce-consumption-v1;format=ores;restored_cells=0\n"
    b"timestamp,consumption:1,consumption:2,injection:1,injection:2\n"
    b"2025-03-01T00:00:00Z,1,2,3,4\n",
    "text/csv",
)


def _headers(community: Community, locale: str = "en") -> dict[str, str]:
    return {
        "x-user-id": "test|admin",
        "x-community-id": community.auth_community_id,
        "x-user-role": "ADMIN",
        "accept-language": locale,
    }


@pytest.fixture
def upload(monkeypatch) -> AsyncMock:
    upload = AsyncMock()
    monkeypatch.setattr(service_module.storage, "upload", upload)
    monkeypatch.setattr(service_module, "get_jetstream", MagicMock())
    monkeypatch.setattr(service_module, "send_event", AsyncMock())
    return upload


async def _start(client, db_session, *, locale="en", file=_FILE, **form):
    community = await create_community(db_session)
    await create_subscription(db_session, id_community=community.id, is_active=True)
    key = await create_crm_key(db_session, id_community=community.id)
    response = await client.post(
        "/",
        headers=_headers(community, locale),
        files={"file": file},
        data={"name": "sim", "id_key": str(key.id), **form},
    )
    return community, response


async def test_a_mapping_replaces_the_injection_name(upload, client, db_session):
    community, response = await _start(
        client,
        db_session,
        column_mapping=json.dumps(_MAPPING),
        injection_name="sent by an older screen, ignored",
    )

    assert response.status_code == 200, response.text
    id_simulation = response.json()["data"]["id"]
    row = (
        await db_session.execute(select(SimulationModel).where(SimulationModel.id == id_simulation))
    ).scalar_one()
    assert row.injection_name is None
    assert row.column_mapping == _MAPPING

    detail = await client.get(f"/{id_simulation}", headers=_headers(community))
    assert detail.json()["data"]["column_mapping"] == _MAPPING
    assert detail.json()["data"]["error_code"] is None
    assert detail.json()["data"]["error_params"] is None


async def test_without_a_mapping_nothing_changes(upload, client, db_session):
    _community, response = await _start(
        client, db_session, injection_name="P", file=("d.csv", b"P,C0,C1\n1,2,3\n", "text/csv")
    )

    assert response.status_code == 200, response.text
    # SQL's NULL, not JSON's: the CHECK constraint tells the two apart.
    stored = await db_session.execute(
        text("SELECT injection_name, column_mapping IS NULL FROM simulation WHERE id = :id"),
        {"id": response.json()["data"]["id"]},
    )
    assert stored.one() == ("P", True)


@pytest.mark.parametrize(
    ("form", "error_code", "message"),
    [
        (
            {"column_mapping": '{"consumers": []}'},
            2121,
            "The column mapping is not valid (code: 2121)",
        ),
        (
            {"column_mapping": json.dumps({**_MAPPING, "injection": ["consumption:2"]})},
            2122,
            "A file column can only be used once. Used several times: consumption:2 (code: 2122)",
        ),
        (
            {"column_mapping": json.dumps({**_MAPPING, "consumers": {"C1": "a", "X": "b"}})},
            2123,
            "Some of the key's participants have no column: C0 (code: 2123)",
        ),
        ({}, 2124, "Name the injection column, or map the columns of the file (code: 2124)"),
    ],
    ids=["invalid", "column-twice", "consumer-unmapped", "neither"],
)
async def test_refuses_a_bad_mapping_before_storing_the_file(
    form, error_code, message, upload, client, db_session
):
    community, response = await _start(client, db_session, **form)

    assert response.status_code == 422
    assert response.json() == {"data": message, "error_code": error_code}
    upload.assert_not_awaited()
    rows = await db_session.execute(
        select(SimulationModel).where(SimulationModel.id_community == community.id)
    )
    assert rows.all() == []


async def test_participants_are_matched_by_their_exact_name(upload, client, db_session):
    # The web app sends the names GET /keys/{id} gave it, which crm-backend returns
    # as they are stored, like this service reads them: spaces, accents and all.
    names = [" 541448200000000001 ", "Boulangerie L'Épi ", 'Jean "J."']
    community = await create_community(db_session)
    await create_subscription(db_session, id_community=community.id, is_active=True)
    key = await create_crm_key(db_session, id_community=community.id, consumer_names=names)

    async def start(sent: list[str]):
        mapping = {"consumers": {name: f"c{i}" for i, name in enumerate(sent)}, "injection": ["p"]}
        return await client.post(
            "/",
            headers=_headers(community),
            files={"file": _FILE},
            data={"name": "s", "id_key": str(key.id), "column_mapping": json.dumps(mapping)},
        )

    assert (await start(names)).status_code == 200
    trimmed = await start([name.strip() for name in names])
    assert trimmed.json()["error_code"] == 2123


async def test_a_refusal_names_the_columns_in_every_language(upload, client, db_session):
    many = {"consumers": {f"C{i}": "same{braces}" for i in range(3)}, "injection": ["p"]}
    for locale in ("fr", "en", "de", "nl"):
        _community, response = await _start(
            client, db_session, locale=locale, column_mapping=json.dumps(many)
        )
        assert "same{braces}" in response.json()["data"]


async def test_the_comment_line_does_not_count_as_a_timestep(
    upload, client, db_session, monkeypatch
):
    # 2 participants x 1 data row x 1 iteration.
    monkeypatch.setattr(problem_size, "MAX_SIMULATION_CELLS", 2)

    _community, response = await _start(client, db_session, column_mapping=json.dumps(_MAPPING))

    assert response.status_code == 200, response.text


async def test_the_detail_of_a_failed_run_carries_the_coded_error(client, db_session):
    community = await create_community(db_session)
    await create_subscription(db_session, id_community=community.id, is_active=True)
    simulation = await create_simulation(
        db_session,
        id_community=community.id,
        status=SimulationStatus.FAILED,
        error_message="parse_failed: column 'B' has 1 empty or non-numeric cell(s)",
        error_code=FileErrorCode.NON_NUMERIC_VALUE,
        error_params={"column": "B", "row": 12},
    )

    response = await client.get(f"/{simulation.id}", headers=_headers(community))

    data = response.json()["data"]
    assert data["error_code"] == "FILE_NON_NUMERIC_VALUE"
    assert data["error_params"] == {"column": "B", "row": 12}
    assert data["error_message"].startswith("parse_failed:")
    assert data["column_mapping"] is None
