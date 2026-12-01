"""Pytest suite verifying FastAPI dashboard endpoints, hybrid store, and health checks."""

from fastapi.testclient import TestClient

from app.core.config import Settings
from app.main import create_app


def _make_client() -> TestClient:
    settings = Settings(
        _env_file=None,
        storage_mode="sandbox",
        etl_scheduler_enabled=False,
        kafka_enabled=False,
    )
    app = create_app(settings)
    return TestClient(app)


def test_health_and_root() -> None:
    with _make_client() as client:
        root = client.get("/")
        assert root.status_code == 200
        assert root.json()["websocket"] == "/ws/live"

        health = client.get("/api/v1/health")
        assert health.status_code == 200
        data = health.json()
        assert data["storage_mode"] == "sandbox"
        assert "postgresql" in data["components"]
        assert "mongodb" in data["components"]
        assert "kafka" in data["components"]
        assert "scheduler" in data["components"]


def test_dashboard_overview_trends_sectors_logs() -> None:
    with _make_client() as client:
        ov = client.get("/api/v1/dashboard/overview")
        assert ov.status_code == 200
        ov_data = ov.json()
        assert ov_data["total_clean_umkm"] >= 12
        assert ov_data["total_raw_documents"] >= 12
        assert ov_data["avg_dq_score"] > 80

        trends = client.get("/api/v1/dashboard/trends?limit=10")
        assert trends.status_code == 200
        assert len(trends.json()) >= 6

        sectors = client.get("/api/v1/dashboard/sectors")
        assert sectors.status_code == 200
        sec_data = sectors.json()
        assert len(sec_data["sectors"]) >= 3
        assert len(sec_data["raw_sources"]) >= 2

        logs = client.get("/api/v1/dashboard/logs?status=ENRICHED")
        assert logs.status_code == 200
        assert all(item["status"] == "ENRICHED" for item in logs.json())
