"""API v1 Router aggregating all endpoints."""

from fastapi import APIRouter

from app.api.v1 import architecture, dashboard, etl, health, qa, umkm

api_router = APIRouter()
api_router.include_router(health.router)
api_router.include_router(dashboard.router)
api_router.include_router(umkm.router)
api_router.include_router(etl.router)
api_router.include_router(qa.router)
api_router.include_router(architecture.router)
