"""Verify MongoDB index usage via explain('executionStats')."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any

from pymongo import DESCENDING

from modules.mongodb.config import MongoSettings, get_mongo_settings
from modules.mongodb.db.mongo_client import create_mongo_client, get_database


def _extract_winning_stage(plan_node: dict[str, Any]) -> tuple[list[str], str | None]:
    stages: list[str] = []
    index_name: str | None = None
    node: dict[str, Any] | None = plan_node
    while isinstance(node, dict):
        stage = node.get("stage")
        if stage:
            stages.append(stage)
        if stage == "IXSCAN" and not index_name:
            index_name = node.get("indexName")
        input_stage = node.get("inputStage")
        if input_stage:
            node = input_stage
        elif isinstance(node.get("inputStages"), list) and node["inputStages"]:
            node = node["inputStages"][0]
        else:
            node = None
    return stages, index_name


def run_index_explain_checks(cfg: MongoSettings | None = None) -> list[dict[str, Any]]:
    """Run representative queries with explain('executionStats') for every key index."""
    cfg = cfg or get_mongo_settings()
    client = create_mongo_client(cfg)
    try:
        db = get_database(client, cfg)
        raw_col = db[cfg.raw_collection]
        log_col = db[cfg.log_collection]

        sample_doc = raw_col.find_one() or {}
        sample_entity = sample_doc.get("entity_key", f"{cfg.source_name_sidt}:SIDT-01-1001")
        sample_hash = sample_doc.get("payload_hash", "0" * 64)
        sample_source_id = sample_doc.get("source_id", "SIDT-01-1001")
        sample_source_name = sample_doc.get("source_name", cfg.source_name_sidt)
        sample_batch_id = sample_doc.get("batch_id", "batch_unknown")
        since_dt = datetime.now(timezone.utc) - timedelta(days=7)

        checks = [
            (
                "uniq_entity_payload (idempotency lookup)",
                raw_col.find({"entity_key": sample_entity, "payload_hash": sample_hash}),
            ),
            (
                "idx_source_id_extracted (entity history by source_name+source_id)",
                raw_col.find({"source_name": sample_source_name, "source_id": sample_source_id}).sort(
                    "extracted_at", DESCENDING
                ),
            ),
            (
                "idx_entity_latest_sort (latest snapshot per entity_key)",
                raw_col.find({"entity_key": sample_entity})
                .sort([("extracted_at", DESCENDING), ("ingested_at", DESCENDING), ("_id", DESCENDING)])
                .limit(1),
            ),
            (
                "idx_extracted_at (time-window extraction query)",
                raw_col.find({"extracted_at": {"$gte": since_dt}}).sort("extracted_at", DESCENDING),
            ),
            (
                "idx_batch_id (batch audit query)",
                raw_col.find({"batch_id": sample_batch_id}),
            ),
            (
                "idx_source_reliability (verified PL-KUMKM filter)",
                raw_col.find({"source_reliability": "pl_kumkm_verified"}),
            ),
            (
                "txt_raw_payload_nama_usaha (text search on business name)",
                raw_col.find({"$text": {"$search": "Ulos"}}),
            ),
            (
                "uniq_batch_source on source_metadata_logs",
                log_col.find({"batch_id": sample_batch_id, "source_name": sample_source_name}),
            ),
        ]

        results: list[dict[str, Any]] = []
        for name, cursor in checks:
            explain_out = cursor.explain()
            qp = explain_out.get("queryPlanner", {})
            es = explain_out.get("executionStats", {})
            stages, idx_name = _extract_winning_stage(qp.get("winningPlan", {}))
            results.append(
                {
                    "check": name,
                    "winning_stages": " -> ".join(stages),
                    "index_used": idx_name,
                    "uses_ixscan": ("IXSCAN" in stages) or ("TEXT_MATCH" in stages),
                    "n_returned": es.get("nReturned"),
                    "total_keys_examined": es.get("totalKeysExamined"),
                    "total_docs_examined": es.get("totalDocsExamined"),
                    "execution_time_ms": es.get("executionTimeMillis"),
                }
            )
        return results
    finally:
        client.close()


if __name__ == "__main__":
    print(json.dumps(run_index_explain_checks(), indent=2, default=str, ensure_ascii=False))
