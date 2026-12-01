"""Health check endpoint reporting Hybrid DB, Kafka Bus, and APScheduler status."""

from datetime import datetime, timedelta, timezone
from fastapi import APIRouter, Request

from app.schemas.dashboard import HealthComponent, HealthResponse

router = APIRouter(tags=["Health"])
WIB = timezone(timedelta(hours=7))


@router.get("/health", response_model=HealthResponse)
async def get_health(request: Request) -> HealthResponse:
    container = request.app.state.container
    db_components = await container.store.probe_connections()
    kafka_ok, kafka_msg = await container.bus.async_probe_broker()

    components = dict(db_components)
    components["kafka"] = HealthComponent(
        status="connected" if container.bus.mode == "kafka_kraft" else "sandbox",
        detail=kafka_msg,
    )
    components["scheduler"] = HealthComponent(
        status="connected" if container.scheduler.enabled else "degraded",
        detail=(
            f"APScheduler aktif (interval {container.scheduler.interval_seconds} detik)"
            if container.scheduler.enabled
            else "APScheduler dijeda oleh operator"
        ),
    )

    overall = "healthy"
    if any(c.status == "offline" for c in components.values()):
        overall = "degraded"
    if not kafka_ok and container.settings.kafka_enabled:
        overall = "degraded"

    return HealthResponse(
        status=overall,  # type: ignore[arg-type]
        storage_mode=container.store.active_mode,  # type: ignore[arg-type]
        app_version=container.settings.app_version,
        timestamp=datetime.now(WIB),
        components=components,
    )
