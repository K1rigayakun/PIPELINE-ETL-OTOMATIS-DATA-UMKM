"""UMKM Golden Record Directory and Provenance Inspection routes."""

from fastapi import APIRouter, HTTPException, Query, Request

from app.schemas.dashboard import UmkmDetailResponse, UmkmListResponse

router = APIRouter(prefix="/umkm", tags=["UMKM Directory"])


@router.get("", response_model=UmkmListResponse)
async def list_umkm(
    request: Request,
    search: str = Query(default=""),
    sector: str = Query(default="ALL"),
    province: str = Query(default="ALL"),
    min_dq: float = Query(default=0.0, ge=0.0, le=100.0),
    limit: int = Query(default=50, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
) -> UmkmListResponse:
    return await request.app.state.container.store.list_umkm(
        search=search,
        sector=sector,
        province=province,
        min_dq=min_dq,
        limit=limit,
        offset=offset,
    )


@router.get("/{id_umkm}", response_model=UmkmDetailResponse)
async def get_umkm_detail(request: Request, id_umkm: str) -> UmkmDetailResponse:
    detail = await request.app.state.container.store.get_umkm_detail(id_umkm)
    if not detail:
        raise HTTPException(status_code=404, detail=f"Entitas UMKM {id_umkm} tidak ditemukan")
    return detail
