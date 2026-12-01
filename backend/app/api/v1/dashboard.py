"""Real-Time Dashboard API routes serving KPI, DQ Trends, Sectors, and Live Logs."""

from fastapi import APIRouter, Query, Request

from app.schemas.dashboard import (
    DashboardOverviewResponse,
    DashboardSectorsResponse,
    LiveLogItem,
)
from app.schemas.umkm import DqMetricsSnapshot

router = APIRouter(prefix="/dashboard", tags=["Dashboard"])


@router.get("/overview", response_model=DashboardOverviewResponse)
async def get_dashboard_overview(request: Request) -> DashboardOverviewResponse:
    return await request.app.state.container.store.get_overview()


@router.get("/trends", response_model=list[DqMetricsSnapshot])
async def get_dashboard_trends(
    request: Request,
    limit: int = Query(default=12, ge=1, le=50),
) -> list[DqMetricsSnapshot]:
    return await request.app.state.container.store.get_trends(limit=limit)


@router.get("/sectors", response_model=DashboardSectorsResponse)
async def get_dashboard_sectors(request: Request) -> DashboardSectorsResponse:
    return await request.app.state.container.store.get_sectors()


@router.get("/logs", response_model=list[LiveLogItem])
async def get_dashboard_logs(
    request: Request,
    status: str = Query(default="ALL"),
    search: str = Query(default=""),
    limit: int = Query(default=40, ge=1, le=200),
) -> list[LiveLogItem]:
    return await request.app.state.container.store.get_live_logs(
        status=status, search=search, limit=limit
    )
