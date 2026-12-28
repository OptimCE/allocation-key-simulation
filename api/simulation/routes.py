from datetime import date
from typing import Annotated, Any

from fastapi import APIRouter, Body, Depends, File, Form, Query, UploadFile
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from api.simulation.column_mapping import read_column_mapping
from api.simulation.mappers import to_crm_data_preview
from api.simulation.schemas import (
    CrmDataPreview,
    SimulateFromCrmRequest,
    SimulateRequest,
    SimulateResponse,
    Simulation,
    SimulationDetail,
    SimulationTimeseries,
)
from api.simulation.service import SimulationService
from core.api_response import ApiResponse, ApiResponsePaginated
from core.context_vars import current_internal_community_id, current_locale
from core.database.database import get_crm_session, get_local_session
from core.errors.errors import ErrorException
from core.errors.with_default_error import with_default_error
from core.security.community_scope import resolve_internal_community
from core.security.dependencies import require_feature
from shared.const import FeatureName
from shared.custom_errors import errors
from shared.helpers.parse_query_params import parse_query_params

simulation_routes = APIRouter(
    dependencies=[
        Depends(resolve_internal_community),
        Depends(require_feature(FeatureName.SIMULATION)),
    ]
)

# Upper bound of GET /{id}/timeseries?max_points: wider than any chart, and it
# keeps a run of few participants over very many timesteps from answering its
# iteration series whole.
MAX_TIMESERIES_POINTS = 10_000


# GET (/) : List simulations and their status (pending, success, failed).
@simulation_routes.get("/", response_model=ApiResponsePaginated[list[Simulation]])
@with_default_error(default_error=errors.simulation.GET_SIMULATIONS)
async def get_simulations(
    query_param: Annotated[dict[str, Any], Depends(parse_query_params)],
    local_session: Annotated[AsyncSession, Depends(get_local_session)],
    crm_session: Annotated[AsyncSession, Depends(get_crm_session)],
    page: Annotated[int, Query(description="Page number.")] = 1,
    page_size: Annotated[int, Query(description="Page size.")] = 20,
):
    service = SimulationService(local_session, crm_session)
    data, pagination = await service.get_simulations(page, page_size, query_param)
    return ApiResponsePaginated[list[Simulation]](data=data, pagination=pagination)


# GET (/crm-data-preview) : What the CRM holds for an operation + period, and
# whether the key's participants match those meters.
#
# Declared BEFORE `GET /{id}`: FastAPI matches in declaration order, so putting
# this after the integer catch-all would make "/crm-data-preview" try to parse
# as an id and 422.
@simulation_routes.get("/crm-data-preview", response_model=ApiResponse[CrmDataPreview])
@with_default_error(default_error=errors.simulation.GET_CRM_PREVIEW)
async def get_crm_data_preview(
    local_session: Annotated[AsyncSession, Depends(get_local_session)],
    crm_session: Annotated[AsyncSession, Depends(get_crm_session)],
    id_key: Annotated[int, Query(description="CRM allocation key to be simulated.")],
    id_sharing_operation: Annotated[int, Query(description="CRM sharing operation id.")],
    period_start: Annotated[date, Query(description="First day of the period (inclusive).")],
    period_end: Annotated[date, Query(description="Last day of the period (inclusive).")],
):
    internal_community_id = current_internal_community_id.get()
    if internal_community_id is None:
        raise ErrorException(error=errors.auth.UNAUTHORIZED, status_code=401)
    service = SimulationService(local_session, crm_session)
    preflight = await service.preview_crm_data(
        id_key=id_key,
        id_sharing_operation=id_sharing_operation,
        period_start=period_start,
        period_end=period_end,
        community_id=internal_community_id,
    )
    locale = current_locale.get().split("_")[0]
    return ApiResponse[CrmDataPreview](data=to_crm_data_preview(preflight, locale))


# GET (/{id}) : One simulation with its scalar result tree.
@simulation_routes.get("/{id}", response_model=ApiResponse[SimulationDetail])
@with_default_error(default_error=errors.simulation.GET_SIMULATION)
async def get_simulation(
    id: int,
    local_session: Annotated[AsyncSession, Depends(get_local_session)],
    crm_session: Annotated[AsyncSession, Depends(get_crm_session)],
):
    service = SimulationService(local_session, crm_session)
    data = await service.get_simulation(id)
    return ApiResponse[SimulationDetail](data=data)


# GET (/{id}/timeseries) : Per-timestep series for charting.
#
# Without max_points the stored object streams through as it is, per-consumer
# series included, up to FULL_TIMESERIES_MAX_BYTES (api/simulation/service.py):
# a run at the size limit stores 350-430 MB of JSON. The chart passes max_points
# and gets each iteration's own series, sampled: a few hundred kB, which the
# gateway (it decodes and re-encodes JSON, within 3 s) and the browser handle.
@simulation_routes.get("/{id}/timeseries", response_model=ApiResponse[SimulationTimeseries])
@with_default_error(default_error=errors.simulation.GET_TIMESERIES)
async def get_timeseries(
    id: int,
    local_session: Annotated[AsyncSession, Depends(get_local_session)],
    crm_session: Annotated[AsyncSession, Depends(get_crm_session)],
    max_points: Annotated[
        int | None,
        Query(
            ge=1,
            le=MAX_TIMESERIES_POINTS,
            description=(
                "Return only each iteration's own series, without the per-consumer ones,"
                " with at most this many values each: every stride-th timestep from the"
                " first (see `stride`)."
            ),
        ),
    ] = None,
):
    service = SimulationService(local_session, crm_session)
    if max_points is None:
        return StreamingResponse(await service.stream_timeseries(id), media_type="application/json")
    data = await service.sample_timeseries(id, max_points)
    return ApiResponse[SimulationTimeseries](data=data)


# POST (/) : Launch a simulation.
# Multipart/form-data: the file is uploaded alongside the metadata.
@simulation_routes.post("/", response_model=ApiResponse[SimulateResponse])
@with_default_error(default_error=errors.simulation.START_SIMULATION)
async def start_simulation(
    local_session: Annotated[AsyncSession, Depends(get_local_session)],
    crm_session: Annotated[AsyncSession, Depends(get_crm_session)],
    file: Annotated[UploadFile, File(description="Consumption/production CSV/XLSX file.")],
    name: Annotated[str, Form(description="User-facing label for the simulation.")],
    id_key: Annotated[int, Form(description="CRM allocation key id to stress-test.")],
    injection_name: Annotated[
        str | None,
        Form(
            description=(
                "Injection (production) column name in the file. Required without"
                " `column_mapping`, ignored with it."
            )
        ),
    ] = None,
    column_mapping: Annotated[
        str | None,
        Form(
            description=(
                'JSON object: {"consumers": {"<name in the key>": "<file column>"},'
                ' "injection": ["<file column>", ...]}. Every consumer of the key must be'
                " mapped; the injection columns are summed row by row. Without it, the file"
                " must have one column named after each consumer of the key."
            )
        ),
    ] = None,
):
    req = SimulateRequest(
        name=name,
        id_key=id_key,
        injection_name=injection_name,
        column_mapping=read_column_mapping(column_mapping, injection_name),
    )
    # resolve_internal_community (router dep) has cached the internal CRM id.
    internal_community_id = current_internal_community_id.get()
    if internal_community_id is None:
        raise ErrorException(error=errors.auth.UNAUTHORIZED, status_code=401)
    service = SimulationService(local_session, crm_session)
    data = await service.start_simulation(req, file, internal_community_id)
    return ApiResponse[SimulateResponse](data=data)


# POST (/from-crm) Simulate against CRM meter data
#
# Plain JSON, unlike POST / — with no file part nothing forces multipart. It
# also correctly keeps the default 2 MB body cap rather than the upload one.
@simulation_routes.post("/from-crm", response_model=ApiResponse[SimulateResponse])
@with_default_error(default_error=errors.simulation.START_SIMULATION)
async def start_simulation_from_crm(
    body: Annotated[SimulateFromCrmRequest, Body()],
    local_session: Annotated[AsyncSession, Depends(get_local_session)],
    crm_session: Annotated[AsyncSession, Depends(get_crm_session)],
):
    internal_community_id = current_internal_community_id.get()
    if internal_community_id is None:
        raise ErrorException(error=errors.auth.UNAUTHORIZED, status_code=401)
    service = SimulationService(local_session, crm_session)
    data = await service.start_simulation_from_crm(body, internal_community_id)
    return ApiResponse[SimulateResponse](data=data)


# DELETE (/{id}) : Delete a simulation and its results.
@simulation_routes.delete("/{id}", response_model=ApiResponse[str])
@with_default_error(default_error=errors.simulation.DELETE_SIMULATION)
async def delete_simulation(
    id: int,
    local_session: Annotated[AsyncSession, Depends(get_local_session)],
    crm_session: Annotated[AsyncSession, Depends(get_crm_session)],
):
    service = SimulationService(local_session, crm_session)
    await service.delete_simulation(id)
    return ApiResponse[str](data="success")
