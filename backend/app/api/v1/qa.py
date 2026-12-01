"""Cross-Database Reconciliation and Backup ZIP Export routes."""

from fastapi import APIRouter, Request
from fastapi.responses import Response

from app.services.backup_export import build_backup_zip_bytes

router = APIRouter(tags=["QA Reconciliation & Backup"])


@router.get("/qa/reconcile")
async def run_cross_db_reconciliation(request: Request) -> dict:
    c = request.app.state.container
    async with c.orchestrator._run_lock:
        c.reconciler.mode = c.store.active_mode
        report = await c.reconciler.reconcile_detailed()
        return report.to_dict()


@router.get("/export/backup")
async def download_backup_zip(request: Request) -> Response:
    c = request.app.state.container
    async with c.orchestrator._run_lock:
        zip_bytes, filename = await build_backup_zip_bytes(c.store)
    return Response(
        content=zip_bytes,
        media_type="application/zip",
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
        },
    )
