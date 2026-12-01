"""Offline contract tests for PostgresAdapter (Stage 9A)."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest

from app.repositories import postgres_adapter as pg_mod
from app.repositories.postgres_adapter import PostgresAdapter
from app.schemas.umkm import (
    DqMetricsSnapshot,
    EtlAuditLog,
    RejectedRecord,
    TransformResult,
    UmkmCleanRecord,
    UmkmEnrichmentLog,
)


class _FakeCursor:
    def __init__(self, conn: _FakeConnection) -> None:
        self._conn = conn
        self._fetchall_rows: list[Any] = []
        self._fetchone_row: Any = None

    def __enter__(self) -> _FakeCursor:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self._conn.executed.append((sql, params))
        if self._conn.fail_on_table and self._conn.fail_on_table in sql:
            raise RuntimeError(f"simulated failure on {self._conn.fail_on_table}")
        if "information_schema.tables" in sql:
            self._fetchall_rows = [(t,) for t in self._conn.existing_tables]
        if "fn_upsert_umkm_batch_jsonb" in sql and "pg_proc" in sql:
            self._fetchone_row = (1,) if self._conn.has_jsonb_proc else None

    def fetchall(self) -> list[Any]:
        return list(self._fetchall_rows)

    def fetchone(self) -> Any:
        return self._fetchone_row


class _FakeConnection:
    def __init__(
        self,
        existing_tables: list[str] | None = None,
        fail_on_table: str | None = None,
        has_jsonb_proc: bool = False,
    ) -> None:
        self.existing_tables = existing_tables or []
        self.fail_on_table = fail_on_table
        self.has_jsonb_proc = has_jsonb_proc
        self.executed: list[tuple[str, Any]] = []
        self.committed = False

    def __enter__(self) -> _FakeConnection:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        return None

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    def commit(self) -> None:
        self.committed = True


def _sample_payloads() -> tuple[TransformResult, EtlAuditLog, DqMetricsSnapshot]:
    now = datetime(2026, 12, 1, 15, 0, tzinfo=timezone.utc)
    clean_complete = UmkmCleanRecord(
        id_umkm="kki:golu-rade",
        nama_usaha="Golu Rade",
        nama_pemilik="Soleman Wolla Mawo",
        kategori_sektor="Kuliner & F&B",
        alamat_lengkap="Jln. Simpang Pasar Omba Rade",
        kabupaten_kota="Kabupaten Sumba Barat Daya",
        provinsi="Nusa Tenggara Timur",
        nomor_kontak="+6281237409986",
        email="radegollu@gmail.com",
        latitude=-9.5,
        longitude=119.2,
        status_kurasi_bi="Terverifikasi",
        data_quality_score=100.0,
        updated_at=now,
        source_primary="Bank Indonesia - Karya Kreatif Indonesia",
        mongo_raw_id="BATCH-01:kki:golu-rade",
    )
    clean_sparse = UmkmCleanRecord(
        id_umkm="kki:sparse",
        nama_usaha="Usaha Sparse",
        nama_pemilik="",
        kategori_sektor="",
        alamat_lengkap="",
        kabupaten_kota="",
        provinsi="",
        nomor_kontak=None,
        email=None,
        latitude=None,
        longitude=None,
        data_quality_score=19.3,
        updated_at=now,
        source_primary="Bank Indonesia - Karya Kreatif Indonesia",
        mongo_raw_id="BATCH-01:kki:sparse",
    )
    enr_log = UmkmEnrichmentLog(
        id_log="ENR-RUN-01-001-kabupaten_kota",
        id_umkm="kki:golu-rade",
        nama_usaha="Golu Rade",
        field_diperkaya="kabupaten_kota",
        nilai_lama="(kosong)",
        nilai_baru="Kabupaten Sumba Barat Daya",
        sumber_pengaya="Bank Indonesia - Karya Kreatif Indonesia",
        metode_matching="Rule-Based Address Prefix Parser",
        confidence_score=0.9,
        action_status="ENRICHED",
        timestamp_enrichment=now,
    )
    rej = RejectedRecord(
        reject_id="REJ-RUN-01-003",
        run_id="RUN-01",
        source_id="kki:bad",
        nama_usaha="kki:bad",
        raw_reason="Nama usaha wajib diisi",
        failed_rule="MISSING_BUSINESS_NAME",
        created_at=now,
    )
    transform_result = TransformResult(
        clean_records=[clean_complete, clean_sparse],
        enrichment_logs=[enr_log],
        rejected_records=[rej],
        merged_count=0,
        raw_completeness_pct=85.0,
        clean_completeness_pct=65.0,
        phone_validity_pct=50.0,
        avg_dq_score=59.7,
    )
    audit = EtlAuditLog(
        run_id="RUN-01",
        batch_id="BATCH-01",
        source_name="KKI Bank Indonesia",
        rows_in=3,
        rows_enriched=1,
        rows_merged=0,
        rows_rejected=1,
        avg_dq_score=59.7,
        latency_ms=250.0,
        throughput_rps=12.0,
        created_at=now,
    )
    snapshot = DqMetricsSnapshot(
        snapshot_id="SNAP-01",
        batch_id="BATCH-01",
        raw_completeness_pct=85.0,
        clean_completeness_pct=65.0,
        phone_validity_pct=50.0,
        avg_dq_score=59.7,
        recorded_at=now,
    )
    return transform_result, audit, snapshot


# ---------------------------------------------------------------------------
# TESTS
# ---------------------------------------------------------------------------


def test_ping_and_verify_schema_all_present_missing_and_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter = PostgresAdapter("postgresql://user:pass@localhost:5432/db")

    conn_all = _FakeConnection(existing_tables=list(PostgresAdapter.REQUIRED_TABLES))
    monkeypatch.setattr(pg_mod.psycopg, "connect", lambda *a, **kw: conn_all)
    ok, msg, _ = adapter.ping_and_verify_schema()
    assert ok is True
    assert "5 tabel" in msg

    conn_partial = _FakeConnection(existing_tables=["umkm_clean", "etl_audit_log"])
    monkeypatch.setattr(pg_mod.psycopg, "connect", lambda *a, **kw: conn_partial)
    ok2, msg2, _ = adapter.ping_and_verify_schema()
    assert ok2 is False
    assert "dq_metrics_snapshot" in msg2

    def raise_conn(*a: Any, **kw: Any) -> Any:
        raise OSError("connection refused")

    monkeypatch.setattr(pg_mod.psycopg, "connect", raise_conn)
    ok3, msg3, _ = adapter.ping_and_verify_schema()
    assert ok3 is False
    assert "OSError" in msg3


def test_upsert_batch_maps_all_five_tables_empty_strings_none_and_commits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _FakeConnection()
    monkeypatch.setattr(pg_mod.psycopg, "connect", lambda *a, **kw: conn)

    adapter = PostgresAdapter("postgresql://user:pass@localhost:5432/db")
    monkeypatch.setattr(adapter, "_get_pool", lambda: None)
    transform_result, audit, snapshot = _sample_payloads()

    adapter.upsert_batch(transform_result, audit, snapshot)

    assert conn.committed is True
    upsert_cmds = [(sql, p) for sql, p in conn.executed if "pg_proc" not in sql]
    # 2 clean + 1 enrichment + 1 audit + 1 rejected + 1 snapshot = 6 statements
    assert len(upsert_cmds) == 6

    sql_clean1, params_clean1 = upsert_cmds[0]
    assert "INSERT INTO umkm_clean" in sql_clean1
    assert "ON CONFLICT (id_umkm) DO UPDATE" in sql_clean1
    assert len(params_clean1) == 14
    assert params_clean1[0] == "kki:golu-rade"
    assert params_clean1[7] == "+6281237409986"
    assert params_clean1[12] == 100.0

    _, params_clean2 = upsert_cmds[1]
    assert params_clean2[0] == "kki:sparse"
    assert params_clean2[2] == ""  # nama_pemilik empty string preserved
    assert params_clean2[7] is None  # nomor_kontak None preserved
    assert params_clean2[8] is None  # email None preserved
    assert params_clean2[9] is None  # latitude None preserved

    sql_enr, params_enr = upsert_cmds[2]
    assert "INSERT INTO umkm_enrichment_log" in sql_enr
    assert len(params_enr) == 9
    assert params_enr[0] == "ENR-RUN-01-001-kabupaten_kota"

    sql_audit, params_audit = upsert_cmds[3]
    assert "INSERT INTO etl_audit_log" in sql_audit
    assert len(params_audit) == 9
    assert params_audit[0] == "RUN-01"

    sql_rej, params_rej = upsert_cmds[4]
    assert "INSERT INTO rejected_records" in sql_rej
    assert len(params_rej) == 7
    assert params_rej[0] == "REJ-RUN-01-003"

    sql_snap, params_snap = upsert_cmds[5]
    assert "INSERT INTO dq_metrics_snapshot" in sql_snap
    assert len(params_snap) == 7
    assert params_snap[0] == "SNAP-01"


def test_upsert_batch_uses_jsonb_stored_procedure_when_present(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _FakeConnection(has_jsonb_proc=True)
    monkeypatch.setattr(pg_mod.psycopg, "connect", lambda *a, **kw: conn)

    adapter = PostgresAdapter("postgresql://user:pass@localhost:5432/db")
    monkeypatch.setattr(adapter, "_get_pool", lambda: None)
    transform_result, audit, snapshot = _sample_payloads()

    adapter.upsert_batch(transform_result, audit, snapshot)

    assert conn.committed is True
    proc_calls = [(sql, p) for sql, p in conn.executed if "SELECT fn_upsert_umkm_batch_jsonb" in sql]
    assert len(proc_calls) == 1
    assert len(proc_calls[0][1]) == 5


def test_upsert_batch_does_not_commit_and_propagates_on_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _FakeConnection(fail_on_table="rejected_records")
    monkeypatch.setattr(pg_mod.psycopg, "connect", lambda *a, **kw: conn)

    adapter = PostgresAdapter("postgresql://user:pass@localhost:5432/db")
    monkeypatch.setattr(adapter, "_get_pool", lambda: None)
    transform_result, audit, snapshot = _sample_payloads()

    with pytest.raises(RuntimeError, match="simulated failure on rejected_records"):
        adapter.upsert_batch(transform_result, audit, snapshot)

    assert conn.committed is False
