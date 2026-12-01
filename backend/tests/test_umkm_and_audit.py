"""Pytest suite verifying UMKM directory, provenance inspection, and architecture summary."""

from fastapi.testclient import TestClient

from app.core.config import Settings
from app.main import create_app


def _make_client() -> TestClient:
    settings = Settings(storage_mode="sandbox", etl_scheduler_enabled=False)
    app = create_app(settings)
    return TestClient(app)


def test_umkm_directory_and_provenance_detail() -> None:
    with _make_client() as client:
        res = client.get("/api/v1/umkm?search=Batik")
        assert res.status_code == 200
        data = res.json()
        assert data["total"] >= 1
        first_id = data["items"][0]["id_umkm"]

        detail = client.get(f"/api/v1/umkm/{first_id}")
        assert detail.status_code == 200
        d = detail.json()
        assert d["record"]["id_umkm"] == first_id
        assert d["raw_provenance"] is not None
        assert "raw_payload" in d["raw_provenance"]
        if first_id.startswith("BI-"):
            assert "karyakreatifindonesia.co.id" in d["raw_provenance"]["source_url"]

        missing = client.get("/api/v1/umkm/NON-EXISTENT-999")
        assert missing.status_code == 404


def test_architecture_summary_contains_all_five_team_modules() -> None:
    with _make_client() as client:
        res = client.get("/api/v1/architecture/summary")
        assert res.status_code == 200
        arch = res.json()
        assert len(arch["postgres_tables"]) == 5
        assert len(arch["mongo_collections"]) == 2
        assert len(arch["team_modules"]) == 5
        core = [m for m in arch["team_modules"] if m["module_path"].startswith("backend/app/")][0]
        assert core["status"] == "completed"
