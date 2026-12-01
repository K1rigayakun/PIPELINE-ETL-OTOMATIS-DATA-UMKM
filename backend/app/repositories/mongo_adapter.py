"""MongoDB 7 Raw Data Lake Adapter for FastAPI Gateway, ETL Orchestrator & Backup Export.

Connects to collections `raw_umkm_documents` and `source_metadata_logs` managed by
`modules/mongodb` (`01_init_mongo.js`) for provenance storage, `$group` source aggregation,
and JSON export for backup ZIP archiving.
"""

from __future__ import annotations

import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pymongo import DESCENDING, MongoClient, UpdateOne

from app.schemas.dashboard import RawSourceItem
from app.schemas.umkm import RawUmkmDocument, SourceMetadataLog

REPO_ROOT = Path(__file__).resolve().parent.parent.parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


class MongoAdapter:
    """PyMongo adapter for raw provenance storage, source aggregation, and backup export."""

    def __init__(self, uri: str, db_name: str) -> None:
        self.uri = uri
        self.db_name = db_name
        self._is_cloud = uri.startswith("mongodb+srv://") or ".mongodb.net" in uri.lower()
        self._client_lock = threading.Lock()
        self._client: MongoClient[dict[str, Any]] | None = None

    def _get_client(self, timeout_ms: int = 2000) -> MongoClient[dict[str, Any]]:
        effective_timeout = max(timeout_ms, 6000) if self._is_cloud else timeout_ms
        return MongoClient(
            self.uri,
            serverSelectionTimeoutMS=effective_timeout,
            connectTimeoutMS=effective_timeout,
            tz_aware=True,
        )

    def _get_pool_client(self) -> MongoClient[dict[str, Any]]:
        if self._client is None:
            with self._client_lock:
                if self._client is None:
                    timeout_ms = 6000 if self._is_cloud else 2500
                    self._client = MongoClient(
                        self.uri,
                        serverSelectionTimeoutMS=timeout_ms,
                        connectTimeoutMS=timeout_ms,
                        maxPoolSize=20,
                        minPoolSize=1,
                        tz_aware=True,
                    )
        return self._client

    def close(self) -> None:
        if self._client is not None:
            self._client.close()
            self._client = None

    def ensure_initialized(self) -> dict[str, Any]:
        """Create/sync MongoDB collections, $jsonSchema validators, and indexes (Atlas & Docker safe)."""
        from modules.mongodb.config import get_mongo_settings
        from modules.mongodb.db.setup_collections import (
            _create_indexes,
            _ensure_collection_with_validator,
            _load_validator,
        )

        cfg = get_mongo_settings()
        with self._get_client(timeout_ms=8000) as client:
            db = client[self.db_name]
            _ensure_collection_with_validator(
                db, cfg.raw_collection, _load_validator("raw_umkm_documents.validator.json")
            )
            _ensure_collection_with_validator(
                db, cfg.log_collection, _load_validator("source_metadata_logs.validator.json")
            )
            _ensure_collection_with_validator(
                db, cfg.quarantine_collection, _load_validator("raw_umkm_quarantine.validator.json")
            )
            indexes = _create_indexes(db, cfg)
            return {
                "database": self.db_name,
                "collections": [cfg.raw_collection, cfg.log_collection, cfg.quarantine_collection],
                "indexes_created": {k: len(v) for k, v in indexes.items()},
            }

    def ping(self) -> tuple[bool, str, float]:
        start = time.perf_counter()
        try:
            with self._get_client(timeout_ms=1000) as client:
                client.admin.command("ping")
                db = client[self.db_name]
                existing = set(db.list_collection_names())
            elapsed = round((time.perf_counter() - start) * 1000, 2)
            label = "MongoDB Atlas" if self._is_cloud else "MongoDB 7"
            if {"raw_umkm_documents", "source_metadata_logs"} - existing:
                return True, f"{label} terhubung ke `{self.db_name}` (siap inisialisasi koleksi)", elapsed
            return True, f"{label} terhubung ke database `{self.db_name}`", elapsed
        except Exception as exc:
            elapsed = round((time.perf_counter() - start) * 1000, 2)
            return False, f"MongoDB tidak terjangkau ({type(exc).__name__})", elapsed

    def upsert_raw_documents(
        self, docs: list[RawUmkmDocument], metadata_logs: list[SourceMetadataLog]
    ) -> int:
        db = self._get_pool_client()[self.db_name]
        if docs:
            ops = []
            for doc in docs:
                payload = doc.model_dump(by_alias=True)
                if isinstance(payload.get("extracted_at"), datetime) and payload["extracted_at"].tzinfo is None:
                    payload["extracted_at"] = payload["extracted_at"].replace(tzinfo=timezone.utc)
                ops.append(
                    UpdateOne(
                        {"_id": doc.id},
                        {"$set": payload},
                        upsert=True,
                    )
                )
            db["raw_umkm_documents"].bulk_write(ops, ordered=False)

        if metadata_logs:
            log_ops = []
            for log in metadata_logs:
                l_payload = log.model_dump()
                if isinstance(l_payload.get("logged_at"), datetime) and l_payload["logged_at"].tzinfo is None:
                    l_payload["logged_at"] = l_payload["logged_at"].replace(tzinfo=timezone.utc)
                log_ops.append(
                    UpdateOne(
                        {"batch_id": log.batch_id, "source_name": log.source_name},
                        {"$set": l_payload},
                        upsert=True,
                    )
                )
            db["source_metadata_logs"].bulk_write(log_ops, ordered=False)
        return len(docs)

    def aggregate_sources(self) -> tuple[list[RawSourceItem], int]:
        db = self._get_pool_client()[self.db_name]
        total = db["raw_umkm_documents"].count_documents({})
        denom = total or 1
        pipeline = [
            {"$group": {"_id": "$source_name", "count": {"$sum": 1}}},
            {"$sort": {"count": -1}},
        ]
        items = [
            RawSourceItem(
                source_name=row["_id"] or "Unknown",
                document_count=row["count"],
                percentage=round((row["count"] / denom) * 100, 1),
            )
            for row in db["raw_umkm_documents"].aggregate(pipeline)
        ]
        return items, total

    def get_raw_by_source_id(self, source_id: str) -> RawUmkmDocument | None:
        db = self._get_pool_client()[self.db_name]
        doc = db["raw_umkm_documents"].find_one(
            {"$or": [{"source_id": source_id}, {"_id": source_id}]},
            sort=[("extracted_at", DESCENDING)],
        )
        if not doc:
            return None
        return RawUmkmDocument(
            _id=str(doc["_id"]),
            source_id=str(doc["source_id"]),
            source_name=str(doc["source_name"]),
            source_url=str(doc["source_url"]),
            batch_id=str(doc["batch_id"]),
            extracted_at=doc["extracted_at"],
            raw_payload=dict(doc["raw_payload"]),
        )

    def export_collection_docs(self, collection_name: str) -> list[dict[str, Any]]:
        db = self._get_pool_client()[self.db_name]
        docs = list(db[collection_name].find({}))
        for d in docs:
            if "_id" in d:
                d["_id"] = str(d["_id"])
        return docs
