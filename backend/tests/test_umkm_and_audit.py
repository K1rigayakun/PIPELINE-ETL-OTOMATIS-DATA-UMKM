"""Pytest suite verifying UMKM directory, provenance inspection, architecture, reconciliation & backup ZIP."""

import tempfile
from pathlib import Path

from fastapi.testclient import TestClient

from app.core.config import Settings
from app.main import create_app
from modules.qa.verify_restore_zip import verify_backup_zip


def _make_client() -> TestClient:
    settings = Settings(
        _env_file=None,
        storage_mode="sandbox",
        etl_scheduler_enabled=False,
        kafka_enabled=False,
    )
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
        assert all(m["status"] == "completed" for m in arch["team_modules"])


def test_reconciliation_and_backup_zip_restore_roundtrip() -> None:
    with _make_client() as client:
        # Trigger a fresh micro-batch first, then verify cross-DB reconciliation = 0 orphan
        trig = client.post("/api/v1/etl/trigger", json={"batch_size": 6, "source_mode": "mixed"})
        assert trig.status_code == 200

        recon = client.get("/api/v1/qa/reconcile")
        assert recon.status_code == 200
        recon_data = recon.json()
        assert recon_data["passed"] is True, recon_data
        assert recon_data["counts"]["orphan_in_mongo"] == 0
        assert recon_data["counts"]["orphan_in_postgres"] == 0
        assert recon_data["counts"]["batch_mismatch_count"] == 0

        # Download Backup ZIP and verify 100% restore using Habil's verify_backup_zip
        zip_res = client.get("/api/v1/export/backup")
        assert zip_res.status_code == 200
        assert zip_res.headers["content-type"] == "application/zip"

        with tempfile.TemporaryDirectory() as tmp:
            zip_path = Path(tmp) / "test_backup.zip"
            zip_path.write_bytes(zip_res.content)
            report = verify_backup_zip(zip_path, mode="sandbox-verify")
            assert report.passed is True, report.errors
            assert report.recovery_pct == 100.0
            assert report.checksums_ok is True
