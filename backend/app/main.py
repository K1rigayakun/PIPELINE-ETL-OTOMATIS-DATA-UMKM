"""FastAPI Application Entrypoint - UMKM Hybrid ETL & Real-Time Monitoring Gateway."""

from __future__ import annotations

from contextlib import asynccontextmanager
import asyncio
from typing import AsyncIterator

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from app.api.v1.router import api_router
from app.core.config import Settings, get_settings
from app.core.container import build_container


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings: Settings = app.state.settings
    container = build_container(settings)
    app.state.container = container

    await container.store.probe_connections()
    if settings.auto_init_schema and settings.storage_mode != "sandbox":
        try:
            await asyncio.to_thread(container.store.ensure_cloud_schemas)
            await container.store.probe_connections()
        except Exception:
            pass
    container.bus.probe_broker()
    if container.store.active_mode == "hybrid":
        overview = await container.store.get_overview()
        if overview.total_clean_umkm == 0:
            remaining = max(0, settings.initial_seed_batch_size)
            while remaining > 0:
                chunk = min(remaining, 2000)
                await container.orchestrator.execute_micro_batch(
                    batch_size=chunk, source_mode="mixed"
                )
                remaining -= chunk
    container.scheduler.start()

    try:
        yield
    finally:
        container.scheduler.shutdown()


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or get_settings()
    app = FastAPI(
        title=cfg.app_name,
        version=cfg.app_version,
        lifespan=lifespan,
    )
    app.state.settings = cfg

    app.add_middleware(
        CORSMiddleware,
        allow_origins=cfg.cors_origin_list or ["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    app.include_router(api_router, prefix=cfg.api_v1_prefix)

    @app.get("/")
    async def root() -> dict[str, str]:
        return {
            "service": cfg.app_name,
            "version": cfg.app_version,
            "docs": "/docs",
            "api": cfg.api_v1_prefix,
            "websocket": "/ws/live",
        }

    @app.websocket("/ws/live")
    async def websocket_live(websocket: WebSocket) -> None:
        container = app.state.container
        await container.ws_manager.connect(websocket)
        try:
            overview = await container.store.get_overview()
            await websocket.send_json(
                {
                    "event": "connected",
                    "storage_mode": container.store.active_mode,
                    "overview": overview.model_dump(mode="json"),
                }
            )
            while True:
                msg = await websocket.receive_text()
                if msg == "ping":
                    await websocket.send_json({"event": "pong"})
        except WebSocketDisconnect:
            container.ws_manager.disconnect(websocket)
        except Exception:
            container.ws_manager.disconnect(websocket)

    return app


app = create_app()
