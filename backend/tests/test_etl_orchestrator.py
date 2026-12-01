"""Pytest suite verifying ETL Orchestrator manual trigger, scheduler toggle, and WebSocket stream."""

from fastapi.testclient import TestClient

from app.core.config import Settings
from app.main import create_app


def _make_client() -> TestClient:
    settings = Settings(
        _env_file=None,
        storage_mode="sandbox",
        etl_scheduler_enabled=False,
        etl_interval_seconds=20,
        kafka_enabled=False,
    )
    app = create_app(settings)
    return TestClient(app)


def test_etl_trigger_updates_overview_and_audit() -> None:
    with _make_client() as client:
        before_ov = client.get("/api/v1/dashboard/overview").json()

        trig = client.post(
            "/api/v1/etl/trigger",
            json={"batch_size": 5, "source_mode": "mixed"},
        )
        assert trig.status_code == 200
        trig_data = trig.json()
        assert trig_data["audit"]["rows_in"] == 5
        assert trig_data["snapshot"]["batch_id"] == trig_data["audit"]["batch_id"]

        after_ov = client.get("/api/v1/dashboard/overview").json()
        assert after_ov["total_raw_documents"] >= before_ov["total_raw_documents"]

        runs = client.get("/api/v1/audit/runs?limit=20").json()
        assert len(runs["runs"]) >= 7
        assert runs["runs"][0]["batch_id"] == trig_data["audit"]["batch_id"]


def test_scheduler_toggle_and_status() -> None:
    with _make_client() as client:
        res = client.post(
            "/api/v1/etl/scheduler/toggle",
            json={"enabled": True, "interval_seconds": 30},
        )
        assert res.status_code == 200
        st = res.json()
        assert st["scheduler_enabled"] is True
        assert st["interval_seconds"] == 30

        res2 = client.post(
            "/api/v1/etl/scheduler/toggle",
            json={"enabled": False},
        )
        assert res2.status_code == 200
        assert res2.json()["scheduler_enabled"] is False


def test_websocket_receives_initial_and_batch_events() -> None:
    with _make_client() as client:
        with client.websocket_connect("/ws/live") as ws:
            hello = ws.receive_json()
            assert hello["event"] == "connected"
            assert "overview" in hello

            trig = client.post("/api/v1/etl/trigger", json={"batch_size": 4, "source_mode": "kki_bi"})
            assert trig.status_code == 200

            event_msg = ws.receive_json()
            assert event_msg["event"] == "batch_completed"
            assert event_msg["audit"]["rows_in"] == 4
