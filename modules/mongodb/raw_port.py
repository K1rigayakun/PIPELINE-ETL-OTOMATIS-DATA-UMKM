"""Implementasi konkret `MongoRawPort` untuk Raw Data Lake MongoDB 7 (umkm_datalake).

Modul            : modules/mongodb/raw_port.py
Penanggung Jawab : Tegar Madya Shafwan (241712002) - NoSQL dan MongoDB Lead

Mengimplementasikan protokol `MongoRawPort` pada `backend/app/core/contracts.py`
dengan operasi idempoten append-only (`$setOnInsert` / `upsert=True`), pelacakan
`payload_hash` & `entity_key`, serta helper verifikasi objek lake.
"""

from __future__ import annotations

import asyncio
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pymongo import DESCENDING, MongoClient, UpdateOne

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
BACKEND_DIR = REPO_ROOT / "backend"
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.schemas.umkm import RawUmkmDocument, SourceMetadataLog

from modules.mongodb.config import (
    REQUIRED_COLLECTIONS,
    REQUIRED_INDEXES_RAW,
    MongoSettings,
    get_mongo_settings,
)
from modules.mongodb.ingest.hashing import compute_entity_key, compute_payload_hash


class MongoRawLakeService:
    """Implementasi `MongoRawPort` (Ports & Adapters) berbasis MongoDB 7 & PyMongo."""

    def __init__(
        self,
        uri: str | None = None,
        db_name: str | None = None,
        settings: MongoSettings | None = None,
    ) -> None:
        self.settings = settings or get_mongo_settings()
        self.uri = uri or self.settings.build_mongo_uri()
        self.db_name = db_name or self.settings.mongo_db

    def _client(self, timeout_ms: int = 3000) -> MongoClient[dict[str, Any]]:
        return MongoClient(self.uri, serverSelectionTimeoutMS=timeout_ms, tz_aware=True)

    def _upsert_sync(
        self, docs: list[RawUmkmDocument], metadata_logs: list[SourceMetadataLog]
    ) -> int:
        now = datetime.now(timezone.utc)
        with self._client() as client:
            db = client[self.db_name]
            if docs:
                ops = []
                for doc in docs:
                    payload = doc.model_dump(by_alias=True)
                    payload.setdefault("entity_key", compute_entity_key(doc.source_name, doc.source_id))
                    payload.setdefault("payload_hash", compute_payload_hash(doc.raw_payload))
                    payload.setdefault("ingested_at", now)
                    payload.setdefault("schema_version", "1.0.0")
                    ops.append(UpdateOne({"_id": doc.id}, {"$setOnInsert": payload}, upsert=True))
                db[self.settings.raw_collection].bulk_write(ops, ordered=False)

            if metadata_logs:
                log_ops = [
                    UpdateOne(
                        {"batch_id": log.batch_id, "source_name": log.source_name},
                        {"$setOnInsert": log.model_dump()},
                        upsert=True,
                    )
                    for log in metadata_logs
                ]
                db[self.settings.log_collection].bulk_write(log_ops, ordered=False)
            return len(docs)

    def _get_doc_sync(self, doc_id: str) -> RawUmkmDocument | None:
        with self._client() as client:
            db = client[self.db_name]
            doc = db[self.settings.raw_collection].find_one(
                {"$or": [{"_id": doc_id}, {"source_id": doc_id}]},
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

    def _count_sync(self) -> int:
        with self._client() as client:
            return int(client[self.db_name][self.settings.raw_collection].count_documents({}))

    async def upsert_raw_documents(
        self, docs: list[RawUmkmDocument], metadata_logs: list[SourceMetadataLog]
    ) -> int:
        """Idempotently store raw documents with provenance in MongoDB."""
        return await asyncio.to_thread(self._upsert_sync, docs, metadata_logs)

    async def get_raw_document(self, doc_id: str) -> RawUmkmDocument | None:
        """Fetch raw provenance document by _id or source_id."""
        return await asyncio.to_thread(self._get_doc_sync, doc_id)

    async def count_documents(self) -> int:
        """Count total raw documents stored in MongoDB."""
        return await asyncio.to_thread(self._count_sync)

    def verify_lake_objects(self) -> dict[str, Any]:
        """Verify required collections and indexes exist in MongoDB."""
        start = time.perf_counter()
        with self._client() as client:
            db = client[self.db_name]
            existing_cols = set(db.list_collection_names())
            idx_info = db[self.settings.raw_collection].index_information()
            elapsed_ms = round((time.perf_counter() - start) * 1000, 2)
            return {
                "collections_present": [c for c in REQUIRED_COLLECTIONS if c in existing_cols],
                "collections_missing": [c for c in REQUIRED_COLLECTIONS if c not in existing_cols],
                "raw_indexes_present": [i for i in REQUIRED_INDEXES_RAW if i in idx_info],
                "raw_indexes_missing": [i for i in REQUIRED_INDEXES_RAW if i not in idx_info],
                "latency_ms": elapsed_ms,
            }
