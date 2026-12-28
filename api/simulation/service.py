import datetime
import logging
from collections.abc import AsyncIterator
from uuid import uuid4

from fastapi import UploadFile

from api.simulation import timeseries_reader, upload_shape
from api.simulation.column_mapping import require_every_consumer
from api.simulation.mappers import to_simulation_detail, to_simulation_schema
from api.simulation.repository import SimulationRepository
from api.simulation.schemas import (
    SimulateFromCrmRequest,
    SimulateRequest,
    SimulateResponse,
    Simulation,
    SimulationDetail,
    SimulationTimeseries,
)
from core import metrics as app_metrics
from core import storage
from core.api_response import Pagination
from core.audit_log import AuditActions, AuditLogInput, AuditLogService
from core.database.database import AsyncSessionCRMFactory, AsyncSessionLocalFactory
from core.errors.errors import ErrorException
from core.middleware.request_limits import UPLOAD_MAX_BODY_BYTES
from core.queue.helper import Event, send_event
from core.queue.init import get_jetstream
from shared import crm_preflight, problem_size
from shared.const import SIMULATION_SUBJECT, DataSource, SimulationStatus
from shared.crm_meter_repository import CrmMeterRepository
from shared.crm_preflight import Preflight
from shared.crm_repository import CRMRepository
from shared.custom_errors import errors
from shared.models.local_models import SimulationModel
from simulation.inputs import SimulationInputError, SimulationKeyInput
from simulation.key_checks import require_computable
from simulation.key_mapping import (
    consumer_names_of,
    from_crm_allocation_key,
)

logger = logging.getLogger(__name__)

# Read the upload in bounded chunks instead of one unbounded ``file.read()``.
_UPLOAD_READ_CHUNK_BYTES = 1024 * 1024  # 1 MB

# The largest stored time-series object GET /{id}/timeseries sends whole: 64 MiB,
# about 750,000 participant x timestep x iteration cells. The API streams it in
# 1 MB, but the gateway (KrakenD, encoding "json") decodes the whole response:
# about 10 bytes of gateway memory per byte (measured, krakend 2.13.11: 816 MB
# for 81 MB), with no memory limit in production. Answering in under 3 s, the
# gateway's timeout, is what used to stop larger ones, as a 500. A chart asks
# with max_points, a few hundred kB whatever the run.
FULL_TIMESERIES_MAX_BYTES = 64 * 1024 * 1024


async def _read_within_cap(file: UploadFile, max_bytes: int) -> bytes:
    """Read ``file`` fully into memory, aborting with 413 past ``max_bytes``.

    RequestLimitsMiddleware rejects oversized uploads up front via the
    Content-Length header, but a chunked request (Transfer-Encoding: chunked)
    carries no Content-Length and slips past that gate — and the multipart
    parser streams file parts to a disk-backed spool with no size cap. Reading
    here in bounded chunks keeps peak memory at roughly ``max_bytes`` and
    rejects the body before the whole thing is pulled into a single ``bytes``,
    closing the memory-exhaustion bypass. A body of exactly ``max_bytes`` is
    accepted; the first byte over is rejected.
    """
    buffer = bytearray()
    while True:
        chunk = await file.read(_UPLOAD_READ_CHUNK_BYTES)
        if not chunk:
            break
        if len(buffer) + len(chunk) > max_bytes:
            raise ErrorException(error=errors.simulation.FILE_TOO_LARGE, status_code=413)
        buffer.extend(chunk)
    return bytes(buffer)


def _refuse_uncomputable(key: SimulationKeyInput) -> None:
    """Refuse, before anything is queued, a key the worker could only fail on."""
    try:
        require_computable(key)
    except SimulationInputError as exc:
        logger.info("Key %r cannot be simulated: %s", key.name, exc)
        raise ErrorException(error=errors.simulation.KEY_NOT_COMPUTABLE, status_code=422) from exc


class SimulationService:
    def __init__(self, local_session, crm_session):
        self.local_session = local_session
        self.crm_session = crm_session
        self.repository = SimulationRepository(local_session)
        self.crm_repository = CRMRepository(crm_session)
        self.audit_log_service = AuditLogService(crm_session)

    async def get_simulations(
        self, page: int, page_size: int, query_param: dict
    ) -> tuple[list[Simulation], Pagination]:
        rows, total = await self.repository.get_list_simulations(page, page_size, query_param)
        data = [to_simulation_schema(n) for n in rows]
        pagination = Pagination(
            page=page, limit=page_size, total=total, total_pages=-(-total // page_size)
        )
        return data, pagination

    async def get_simulation(self, id: int) -> SimulationDetail:
        sim = await self.repository.get_simulation(id)
        if not sim:
            raise ErrorException(error=errors.simulation.SIMULATION_NOT_FOUND, status_code=404)
        return to_simulation_detail(sim)

    async def stream_timeseries(self, id: int) -> AsyncIterator[bytes]:
        """The stored time-series object as an ``ApiResponse``, chunk by chunk.

        Neither parsed nor held whole (``timeseries_reader.as_api_response``):
        reading it into ``SimulationTimeseries`` cost about 460 bytes of memory
        per cell. Storage is opened before this returns, so a missing object
        still answers 404, and one over ``FULL_TIMESERIES_MAX_BYTES`` 422,
        before anything is sent.
        """
        chunks = storage.iter_object(
            await self._result_storage_key(id), max_bytes=FULL_TIMESERIES_MAX_BYTES
        )
        try:
            first = await anext(chunks)
        except storage.ObjectNotFound as exc:
            raise ErrorException(error=errors.simulation.RESULT_NOT_FOUND, status_code=404) from exc
        except storage.ObjectTooLarge as exc:
            logger.info("Time series of simulation %d not sent whole: %s", id, exc)
            raise ErrorException(
                error=errors.simulation.TIMESERIES_TOO_LARGE, status_code=422
            ) from exc
        return timeseries_reader.as_api_response(_prepend(first, chunks))

    async def sample_timeseries(self, id: int, max_points: int) -> SimulationTimeseries:
        """Each iteration's own series, at most ``max_points`` values each, for a chart.

        The per-consumer series, nearly all of the stored object, are skipped as
        it streams in (``timeseries_reader.read_iterations``).
        """
        key = await self._result_storage_key(id)
        try:
            iterations, stride = await timeseries_reader.read_iterations(
                storage.iter_object(key), max_points
            )
        except storage.ObjectNotFound as exc:
            raise ErrorException(error=errors.simulation.RESULT_NOT_FOUND, status_code=404) from exc
        return SimulationTimeseries(iterations=iterations, stride=stride)

    async def _result_storage_key(self, id: int) -> str:
        sim = await self.repository.get_simulation_row(id)
        if not sim:
            raise ErrorException(error=errors.simulation.SIMULATION_NOT_FOUND, status_code=404)
        key: str | None = sim.result_storage_key
        if not key:
            raise ErrorException(error=errors.simulation.RESULT_NOT_FOUND, status_code=404)
        return key

    # ------------------------------------------------------------------
    # CRM-sourced simulation
    # ------------------------------------------------------------------

    async def preview_crm_data(
        self,
        *,
        id_key: int,
        id_sharing_operation: int,
        period_start: datetime.date,
        period_end: datetime.date,
        community_id: int,
    ) -> Preflight:
        """Aggregate the period and check it against the key, running nothing.

        Also the pre-flight for ``start_simulation_from_crm`` — one code path, so
        the answer the manager saw and the answer that gates the run cannot drift.
        """
        if period_start > period_end:
            raise ErrorException(error=errors.simulation.INVALID_PERIOD, status_code=422)

        key = await self.crm_repository.get_allocation_key(id_key, community_id)
        if key is None:
            raise ErrorException(error=errors.simulation.KEY_NOT_FOUND, status_code=404)

        crm_meters = CrmMeterRepository(self.crm_session)
        # Explicit tenant check: without it a foreign operation id is
        # indistinguishable from an empty period, which is a confusing 422 for a
        # legitimate user and a soft information leak for everyone else.
        if not await crm_meters.sharing_operation_exists(
            id_community=community_id, id_sharing_operation=id_sharing_operation
        ):
            raise ErrorException(
                error=errors.simulation.SHARING_OPERATION_NOT_FOUND, status_code=404
            )

        summary = await crm_meters.summarize(
            id_community=community_id,
            id_sharing_operation=id_sharing_operation,
            period_start=period_start,
            period_end=period_end,
        )
        key_input = from_crm_allocation_key(key)
        return crm_preflight.evaluate(
            summary, consumer_names_of(key_input), iterations=len(key_input.iterations)
        )

    async def start_simulation_from_crm(
        self, req: SimulateFromCrmRequest, community_id: int
    ) -> SimulateResponse:
        """Queue a simulation that reads its input from the CRM.

        Same ordering as the file path minus the upload: validate, commit, then
        publish. There is no object to roll back, so the ``_best_effort_delete``
        branches have no counterpart here.
        """
        key = await self.crm_repository.get_allocation_key(req.id_key, community_id)
        if key is None:
            raise ErrorException(error=errors.simulation.KEY_NOT_FOUND, status_code=404)
        _refuse_uncomputable(from_crm_allocation_key(key))

        # Re-run the pre-flight rather than trusting whatever the client saw:
        # the preview may be minutes old, and an import can have landed since.
        preflight = await self.preview_crm_data(
            id_key=req.id_key,
            id_sharing_operation=req.id_sharing_operation,
            period_start=req.period_start,
            period_end=req.period_end,
            community_id=community_id,
        )
        if preflight.blockers:
            first = preflight.blockers[0]
            logger.info(
                "CRM simulation refused for community %d op %d key %d: %s",
                community_id,
                req.id_sharing_operation,
                req.id_key,
                first.detail,
            )
            raise ErrorException(error=first.error, status_code=422)

        model = SimulationModel(
            name=req.name,
            id_community=community_id,
            source=DataSource.CRM,
            id_sharing_operation=req.id_sharing_operation,
            period_start=req.period_start,
            period_end=req.period_end,
            id_key=req.id_key,
            key_name=key.name,
            status=SimulationStatus.PENDING,
            data_warnings=preflight.warnings,
        )
        await self.repository.create_simulation(model)
        await self.local_session.commit()
        simulation_id = model.id
        app_metrics.simulations_created.add(1)
        await self.audit_log_service.log(
            AuditLogInput(
                action=AuditActions.SIMULATION_CREATED,
                entity_type="simulation",
                entity_id=str(simulation_id),
                payload={
                    "name": req.name,
                    "id_key": req.id_key,
                    "key_name": key.name,
                    "source": DataSource.CRM.name,
                    "id_sharing_operation": req.id_sharing_operation,
                    "period_start": req.period_start.isoformat(),
                    "period_end": req.period_end.isoformat(),
                },
            )
        )

        event = Event(type="simulation.requested", data={"simulation_id": simulation_id})
        try:
            await send_event(get_jetstream(), SIMULATION_SUBJECT, event)
        except Exception as exc:
            logger.exception(
                "Failed to publish simulation %d to %s", simulation_id, SIMULATION_SUBJECT
            )
            await self._mark_failed_to_queue(simulation_id, str(exc))
            raise ErrorException(error=errors.simulation.START_SIMULATION, status_code=500) from exc

        return SimulateResponse(id=simulation_id, status=SimulationStatus.PENDING)

    async def start_simulation(
        self, req: SimulateRequest, file: UploadFile, community_id: int
    ) -> SimulateResponse:
        """Validate the CRM key, upload the file, persist a PENDING row, enqueue.

        Ordering mirrors allocation-key-generation: upload-then-commit-then-publish.
        Uploading first means a DB failure leaves only a transient MinIO orphan
        (cleaned up on the rollback path); committing first would leave a row
        pointing at a non-existent object.
        """
        # 1. The simulated key must exist and belong to the caller's community.
        key = await self.crm_repository.get_allocation_key(req.id_key, community_id)
        if key is None:
            raise ErrorException(error=errors.simulation.KEY_NOT_FOUND, status_code=404)
        key_input = from_crm_allocation_key(key)
        _refuse_uncomputable(key_input)
        consumer_names = consumer_names_of(key_input)
        if req.column_mapping is not None:
            require_every_consumer(req.column_mapping, consumer_names)

        # 2. Read the upload body, bounded at UPLOAD_MAX_BODY_BYTES so a chunked
        # request (no Content-Length, unscreened by the middleware) can't exhaust
        # memory here. Reject empty files so the worker doesn't waste a slot on a
        # guaranteed parse failure.
        content = await _read_within_cap(file, UPLOAD_MAX_BODY_BYTES)
        if not content:
            raise ErrorException(error=errors.simulation.INVALID_FILE, status_code=422)
        file_name = file.filename or "uploaded-file"

        # 2b. Refuse a run too large to produce before storing and queueing the
        # file. The key gives the participants (other columns are ignored) and
        # the iterations; the file's data rows are the timesteps. The count errs
        # high, and a file it cannot read goes through to the worker, which
        # re-checks the parsed matrix.
        shape = upload_shape.measure(content, file_name)
        if shape is not None:
            _columns, data_rows = shape
            oversize = problem_size.too_large(
                len(consumer_names), data_rows, len(key_input.iterations)
            )
            if oversize:
                logger.info("Upload refused for community %d: %s", community_id, oversize)
                raise ErrorException(error=errors.simulation.SIMULATION_TOO_LARGE, status_code=422)

        # 3. Upload to MinIO. community_id keeps keys browsable per tenant; the
        # UUID guarantees no collisions when two requests reuse a filename.
        storage_key = f"simulations/{community_id}/{uuid4()}/{file_name}"
        try:
            await storage.upload(storage_key, content, content_type=file.content_type)
        except Exception as exc:
            logger.exception(
                "Storage upload failed for community %d key=%s", community_id, storage_key
            )
            raise ErrorException(
                error=errors.simulation.STORAGE_UPLOAD_FAILED, status_code=502
            ) from exc

        # 4. Persist the simulation row. If the DB write fails, the uploaded
        # object is orphaned — clean it up.
        mapping = req.column_mapping
        model = SimulationModel(
            name=req.name,
            id_community=community_id,
            file_storage_key=storage_key,
            file_name=file_name,
            injection_name=req.injection_name if mapping is None else None,
            column_mapping=None if mapping is None else mapping.model_dump(),
            id_key=req.id_key,
            key_name=key.name,
            status=SimulationStatus.PENDING,
        )
        try:
            await self.repository.create_simulation(model)
            await self.local_session.commit()
        except Exception:
            await _best_effort_delete(storage_key)
            raise
        simulation_id = model.id
        app_metrics.simulations_created.add(1)
        await self.audit_log_service.log(
            AuditLogInput(
                action=AuditActions.SIMULATION_CREATED,
                entity_type="simulation",
                entity_id=str(simulation_id),
                payload={
                    "name": req.name,
                    "id_key": req.id_key,
                    "key_name": key.name,
                    "file_name": file_name,
                    "injection_name": model.injection_name,
                },
            )
        )

        # 5. Publish the run event. On failure, mark the row FAILED in a fresh
        # transaction and delete the orphan object.
        event = Event(type="simulation.requested", data={"simulation_id": simulation_id})
        try:
            await send_event(get_jetstream(), SIMULATION_SUBJECT, event)
        except Exception as exc:
            logger.exception(
                "Failed to publish simulation %d to %s", simulation_id, SIMULATION_SUBJECT
            )
            await self._mark_failed_to_queue(simulation_id, str(exc))
            await _best_effort_delete(storage_key)
            raise ErrorException(error=errors.simulation.START_SIMULATION, status_code=500) from exc

        return SimulateResponse(id=simulation_id, status=SimulationStatus.PENDING)

    @staticmethod
    async def _mark_failed_to_queue(simulation_id: int, reason: str) -> None:
        """Mark a simulation FAILED after a publish failure, in a fresh session."""
        id_community: int | None = None
        async with AsyncSessionLocalFactory() as session:
            row = await session.get(SimulationModel, simulation_id)
            if row is None:
                return
            row.status = SimulationStatus.FAILED
            row.error_message = f"failed_to_queue: {reason}"[:2000]
            await session.commit()
            id_community = row.id_community
            app_metrics.simulations_completed.add(1, {"status": "failed"})

        async with AsyncSessionCRMFactory() as crm_session:
            await AuditLogService(crm_session).log(
                AuditLogInput(
                    action=AuditActions.SIMULATION_QUEUE_FAILED,
                    entity_type="simulation",
                    entity_id=str(simulation_id),
                    payload={"reason": reason[:500]},
                ),
                id_community=id_community,
            )
            await crm_session.commit()

    async def delete_simulation(self, id_simulation: int) -> None:
        simulation = await self.repository.get_simulation_row(id_simulation)
        if not simulation:
            raise ErrorException(error=errors.simulation.SIMULATION_NOT_FOUND, status_code=404)
        status_name = SimulationStatus(simulation.status).name
        file_storage_key = simulation.file_storage_key
        result_storage_key = simulation.result_storage_key
        await self.repository.delete_simulation(simulation)
        await self.local_session.commit()
        # Best-effort cleanup of storage objects (source already gone on success).
        await _best_effort_delete(file_storage_key)
        if result_storage_key:
            await _best_effort_delete(result_storage_key)
        await self.audit_log_service.log(
            AuditLogInput(
                action=AuditActions.SIMULATION_DELETED,
                entity_type="simulation",
                entity_id=str(id_simulation),
                payload={"status": status_name},
            )
        )


async def _best_effort_delete(storage_key: str) -> None:
    """Wrap ``storage.delete`` for rollback/cleanup paths (already idempotent)."""
    await storage.delete(storage_key)


async def _prepend(first: bytes, rest: AsyncIterator[bytes]) -> AsyncIterator[bytes]:
    yield first
    async for chunk in rest:
        yield chunk
