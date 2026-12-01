"""MongoDB 7 Raw Data Lake Adapter for the core FastAPI Gateway & ETL Orchestrator.

Connects to collections `raw_umkm_documents` and `source_metadata_logs` managed by
Tegar (modules/mongodb) for provenance inspection and source aggregation.
"""

from __future__ import annotations

import time
from typing import Any

from pymongo import DESCENDING, MongoClient, UpdateOne

from app.schemas.dashboard import RawSourceItem
from app.schemas.umkm import RawUmkmDocument, SourceMetadataLog


class MongoAdapter:
    """PyMongo adapter for raw provenance storage and source aggregation."""

    def __init__(self, uri: str, db_name: str) -> None:
        self.uri = uri
        self.db_name = db_name

    def _get_client(self, timeout_ms: int = 2000) -> MongoClient[dict[str, Any]]:
        return MongoClient(self.uri, serverSelectionTimeoutMS=timeout_ms)

    def ping(self) -> tuple[bool, str, float]:
        start = time.perf_counter()
        try:
            with self._get_client(timeout_ms=1000) as client:
                client.admin.command("ping")
            elapsed = round((time.perf_counter() - start) * 1000, 2)
            return True, f"MongoDB 7 terhubung ke database `{self.db_name}`", elapsed
        except Exception as exc:
            elapsed = round((time.perf_counter() - start) * 1000, 2)
            return False, f"MongoDB tidak terjangkau ({type(exc).__name__})", elapsed

    def upsert_raw_documents(
        self, docs: list[RawUmkmDocument], metadata_logs: list[SourceMetadataLog]
    ) -> int:
        with self._get_client() as client:
            db = client[self.db_name]
            if docs:
                ops = [
                    UpdateOne(
                        {"_id": doc.id},
                        {"$set": doc.model_dump(by_alias=True)},
                        upsert=True,
                    )
                    for doc in docs
                ]
                db["raw_umkm_documents"].bulk_write(ops, ordered=False)
            if metadata_logs:
                db["source_metadata_logs"].insert_many(
                    [log.model_dump() for log in metadata_logs]
                )
            return len(docs)

    def aggregate_sources(self) -> tuple[list[RawSourceItem], int]:
        with self._get_client() as client:
            db = client[self.db_name]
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
        with self._get_client() as client:
            db = client[self.db_name]
            doc = db["raw_umkm_documents"].find_one(
                {"source_id": source_id},
                sort=[("extracted_at", DESCENDING)],
            )
            if not doc:
                return None
            return RawUmkmDocument(**doc)
