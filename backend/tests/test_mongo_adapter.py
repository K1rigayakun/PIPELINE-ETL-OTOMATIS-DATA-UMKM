"""Offline contract & reliability tests for MongoAdapter (Stage 9A)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
from pymongo import DESCENDING
from pymongo.errors import PyMongoError

from app.repositories.mongo_adapter import MongoAdapter
from app.schemas.umkm import RawUmkmDocument, SourceMetadataLog


class _FakeCollection:
    def __init__(self) -> None:
        self.docs: list[dict[str, Any]] = []
        self.last_find_sort: Any = None
        self.error_on_op: dict[str, BaseException] = {}

    def bulk_write(self, ops: list[Any], ordered: bool = False) -> None:
        del ordered
        if "bulk_write" in self.error_on_op:
            raise self.error_on_op["bulk_write"]
        for op in ops:
            flt = op._filter
            doc = dict(op._doc["$set"])
            existing_idx = next(
                (i for i, item in enumerate(self.docs) if all(item.get(k) == v for k, v in flt.items())),
                None,
            )
            if existing_idx is not None:
                self.docs[existing_idx] = doc
            elif op._upsert:
                self.docs.append(doc)

    def insert_many(self, items: list[dict[str, Any]]) -> None:
        if "insert_many" in self.error_on_op:
            raise self.error_on_op["insert_many"]
        for item in items:
            self.docs.append(dict(item))

    def count_documents(self, flt: dict[str, Any]) -> int:
        del flt
        return len(self.docs)

    def aggregate(self, pipeline: list[dict[str, Any]]) -> list[dict[str, Any]]:
        del pipeline
        counts: dict[str, int] = {}
        for d in self.docs:
            key = d.get("source_name")
            counts[key] = counts.get(key, 0) + 1
        rows = [{"_id": k, "count": v} for k, v in counts.items()]
        rows.sort(key=lambda r: r["count"], reverse=True)
        return rows

    def find_one(
        self, flt: dict[str, Any], sort: list[tuple[str, int]] | None = None
    ) -> dict[str, Any] | None:
        self.last_find_sort = sort
        if "find_one" in self.error_on_op:
            raise self.error_on_op["find_one"]

        def _matches_filter(doc: dict[str, Any], criteria: dict[str, Any]) -> bool:
            for k, v in criteria.items():
                if k == "$or" and isinstance(v, list):
                    if not any(_matches_filter(doc, sub) for sub in v):
                        return False
                elif doc.get(k) != v:
                    return False
            return True

        matches = [d for d in self.docs if _matches_filter(d, flt)]
        if not matches:
            return None
        if sort:
            for field, direction in reversed(sort):
                matches.sort(
                    key=lambda d: d.get(field),
                    reverse=(direction == DESCENDING),
                )
        return dict(matches[0])


class _FakeDatabase:
    def __init__(self) -> None:
        self.collections: dict[str, _FakeCollection] = {
            "raw_umkm_documents": _FakeCollection(),
            "source_metadata_logs": _FakeCollection(),
        }

    def __getitem__(self, name: str) -> _FakeCollection:
        return self.collections.setdefault(name, _FakeCollection())

    def list_collection_names(self) -> list[str]:
        return list(self.collections.keys())


class _FakeAdmin:
    def __init__(self, ping_error: BaseException | None = None) -> None:
        self._ping_error = ping_error

    def command(self, cmd: str) -> dict[str, int]:
        if cmd == "ping" and self._ping_error is not None:
            raise self._ping_error
        return {"ok": 1}


class _FakeMongoClient:
    def __init__(
        self,
        db: _FakeDatabase,
        ping_error: BaseException | None = None,
    ) -> None:
        self._db = db
        self.admin = _FakeAdmin(ping_error=ping_error)

    def __enter__(self) -> _FakeMongoClient:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        return None

    def __getitem__(self, name: str) -> _FakeDatabase:
        del name
        return self._db


def _make_raw_doc(
    *,
    batch_id: str = "BATCH-01",
    source_id: str = "kki:golu-rade",
    source_name: str = "Bank Indonesia - Karya Kreatif Indonesia",
    extracted_at: datetime | None = None,
    nama_usaha: str = "Golu Rade",
) -> RawUmkmDocument:
    ts = extracted_at or datetime.now(timezone.utc)
    return RawUmkmDocument(
        _id=f"{batch_id}:{source_id}",
        source_id=source_id,
        source_name=source_name,
        source_url="https://www.karyakreatifindonesia.co.id/umkm/golu-rade",
        batch_id=batch_id,
        extracted_at=ts,
        raw_payload={"nama_usaha": nama_usaha, "batch_id": batch_id},
    )


def _make_meta_log(
    batch_id: str = "BATCH-01", fetched_count: int = 1
) -> SourceMetadataLog:
    return SourceMetadataLog(
        batch_id=batch_id,
        source_name="Bank Indonesia - Karya Kreatif Indonesia",
        source_url="https://www.karyakreatifindonesia.co.id/produk-umkm-kki",
        fetched_count=fetched_count,
        status="SUCCESS",
        duration_ms=120.5,
        logged_at=datetime.now(timezone.utc),
    )


# ---------------------------------------------------------------------------
# TESTS
# ---------------------------------------------------------------------------


def _patch_clients(
    monkeypatch: pytest.MonkeyPatch, adapter: MongoAdapter, db: _FakeDatabase, ping_error: BaseException | None = None
) -> None:
    monkeypatch.setattr(adapter, "_get_client", lambda timeout_ms=2000: _FakeMongoClient(db, ping_error=ping_error))
    monkeypatch.setattr(adapter, "_get_pool_client", lambda: _FakeMongoClient(db, ping_error=ping_error))


def test_mongo_ping_success_and_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    db = _FakeDatabase()
    adapter = MongoAdapter("mongodb://localhost:27017", "umkm_datalake")

    _patch_clients(monkeypatch, adapter, db)
    ok, msg, elapsed = adapter.ping()
    assert ok is True
    assert "umkm_datalake" in msg
    assert elapsed >= 0.0

    _patch_clients(monkeypatch, adapter, db, ping_error=PyMongoError("offline"))
    ok2, msg2, _ = adapter.ping()
    assert ok2 is False
    assert "PyMongoError" in msg2


def test_upsert_raw_documents_bulk_upsert_and_metadata_logs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = _FakeDatabase()
    adapter = MongoAdapter("mongodb://localhost:27017", "umkm_datalake")
    _patch_clients(monkeypatch, adapter, db)

    docs = [_make_raw_doc(batch_id="BATCH-01", source_id="kki:golu-rade")]
    logs = [_make_meta_log(batch_id="BATCH-01", fetched_count=1)]

    count = adapter.upsert_raw_documents(docs, logs)
    assert count == 1

    raw_col = db["raw_umkm_documents"]
    meta_col = db["source_metadata_logs"]
    assert len(raw_col.docs) == 1
    assert raw_col.docs[0]["_id"] == "BATCH-01:kki:golu-rade"
    assert raw_col.docs[0]["source_id"] == "kki:golu-rade"
    assert len(meta_col.docs) == 1
    assert meta_col.docs[0]["batch_id"] == "BATCH-01"


def test_upsert_raw_documents_retry_idempotency_behavior(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = _FakeDatabase()
    adapter = MongoAdapter("mongodb://localhost:27017", "umkm_datalake")
    _patch_clients(monkeypatch, adapter, db)

    docs = [_make_raw_doc(batch_id="BATCH-RETRY", source_id="kki:tanahwari")]
    logs = [_make_meta_log(batch_id="BATCH-RETRY", fetched_count=1)]

    adapter.upsert_raw_documents(docs, logs)
    adapter.upsert_raw_documents(docs, logs)

    # Both raw_umkm_documents and source_metadata_logs use idempotent UpdateOne upsert
    assert len(db["raw_umkm_documents"].docs) == 1
    assert len(db["source_metadata_logs"].docs) == 1


def test_aggregate_sources_counts_and_percentages(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = _FakeDatabase()
    adapter = MongoAdapter("mongodb://localhost:27017", "umkm_datalake")
    _patch_clients(monkeypatch, adapter, db)

    empty_items, empty_total = adapter.aggregate_sources()
    assert empty_items == []
    assert empty_total == 0

    docs = [
        _make_raw_doc(batch_id="B1", source_id="kki:1", source_name="KKI BI"),
        _make_raw_doc(batch_id="B1", source_id="kki:2", source_name="KKI BI"),
        _make_raw_doc(batch_id="B1", source_id="sdi:1", source_name="Satu Data"),
    ]
    adapter.upsert_raw_documents(docs, [])

    items, total = adapter.aggregate_sources()
    assert total == 3
    assert items[0].source_name == "KKI BI"
    assert items[0].document_count == 2
    assert items[0].percentage == 66.7
    assert items[1].source_name == "Satu Data"
    assert items[1].document_count == 1
    assert items[1].percentage == 33.3


def test_get_raw_by_source_id_found_not_found_and_latest_selected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = _FakeDatabase()
    adapter = MongoAdapter("mongodb://localhost:27017", "umkm_datalake")
    _patch_clients(monkeypatch, adapter, db)

    assert adapter.get_raw_by_source_id("kki:missing") is None

    t_old = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    t_mid = t_old + timedelta(hours=1)
    t_new = t_old + timedelta(hours=3)

    # Insert out of chronological order (mid, new, old) to ensure DESC sorting decides
    adapter.upsert_raw_documents(
        [
            _make_raw_doc(batch_id="B2", extracted_at=t_mid, nama_usaha="Golu Mid"),
            _make_raw_doc(batch_id="B3", extracted_at=t_new, nama_usaha="Golu Latest"),
            _make_raw_doc(batch_id="B1", extracted_at=t_old, nama_usaha="Golu Old"),
        ],
        [],
    )

    found = adapter.get_raw_by_source_id("kki:golu-rade")
    assert found is not None
    assert found.batch_id == "B3"
    assert found.raw_payload["nama_usaha"] == "Golu Latest"
    assert db["raw_umkm_documents"].last_find_sort == [("extracted_at", DESCENDING)]


def test_mongo_adapter_propagates_client_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = _FakeDatabase()
    adapter = MongoAdapter("mongodb://localhost:27017", "umkm_datalake")
    _patch_clients(monkeypatch, adapter, db)

    db["raw_umkm_documents"].error_on_op["find_one"] = PyMongoError("read failed")
    with pytest.raises(PyMongoError, match="read failed"):
        adapter.get_raw_by_source_id("kki:golu-rade")

    db["raw_umkm_documents"].error_on_op["bulk_write"] = PyMongoError("write failed")
    with pytest.raises(PyMongoError, match="write failed"):
        adapter.upsert_raw_documents([_make_raw_doc()], [])
