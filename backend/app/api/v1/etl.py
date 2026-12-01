"""ETL Orchestrator Controls, APScheduler Toggle, and Batch Audit routes."""

from fastapi import APIRouter, Query, Request

from app.schemas.dashboard import (
    AuditRunsResponse,
    EtlSchedulerToggleRequest,
    EtlStatusResponse,
    EtlTriggerRequest,
    EtlTriggerResponse,
)

router = APIRouter(tags=["ETL Orchestrator & Audit"])


@router.get("/etl/status", response_model=EtlStatusResponse)
async def get_etl_status(request: Request) -> EtlStatusResponse:
    c = request.app.state.container
    return EtlStatusResponse(
        scheduler_enabled=c.scheduler.enabled,
        is_executing=c.orchestrator.is_executing,
        interval_seconds=c.scheduler.interval_seconds,
        next_run_at=c.scheduler.next_run_at,
        total_batches_executed=c.orchestrator.total_batches_executed,
        kafka_mode=c.bus.mode,
        kafka_topic_raw=c.bus.topic_raw,
        events_published=c.bus.events_published,
        events_consumed=c.bus.events_consumed,
        last_audit=c.orchestrator.last_audit,
        stage_states=c.orchestrator.stage_states,
    )


@router.post("/etl/trigger", response_model=EtlTriggerResponse)
async def trigger_etl_batch(
    request: Request, body: EtlTriggerRequest | None = None
) -> EtlTriggerResponse:
    c = request.app.state.container
    payload = body or EtlTriggerRequest()
    return await c.orchestrator.execute_micro_batch(
        batch_size=payload.batch_size, source_mode=payload.source_mode
    )


@router.post("/etl/scheduler/toggle", response_model=EtlStatusResponse)
async def toggle_scheduler(
    request: Request, body: EtlSchedulerToggleRequest
) -> EtlStatusResponse:
    c = request.app.state.container
    c.scheduler.toggle(enabled=body.enabled, interval_seconds=body.interval_seconds)
    await c.ws_manager.broadcast_json(
        {
            "event": "scheduler_updated",
            "scheduler_enabled": c.scheduler.enabled,
            "interval_seconds": c.scheduler.interval_seconds,
        }
    )
    return await get_etl_status(request)


@router.get("/audit/runs", response_model=AuditRunsResponse)
async def get_audit_runs(
    request: Request,
    limit: int = Query(default=20, ge=1, le=100),
) -> AuditRunsResponse:
    runs, rejected = await request.app.state.container.store.get_audit_runs(limit=limit)
    return AuditRunsResponse(runs=runs, rejected_records=rejected)
