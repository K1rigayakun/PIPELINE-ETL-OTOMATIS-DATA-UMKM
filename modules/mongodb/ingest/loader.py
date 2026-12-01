"""Idempotent append-only MongoDB ingest pipeline with quarantine and batch logging."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pymongo import UpdateOne
from pymongo.database import Database
from pymongo.errors import BulkWriteError, PyMongoError

from modules.mongodb.config import (
    MongoSettings,
    get_mongo_settings,
    load_reliability_mapping,
)
from modules.mongodb.db.mongo_client import create_mongo_client, get_database
from modules.mongodb.ingest.validator import EnvelopeValidationError, build_raw_document

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def _make_batch_id(source_name: str, now: datetime) -> str:
    return f"batch_{source_name}_{now.strftime('%Y%m%dT%H%M%SZ')}_{now.strftime('%f')[:3]}"


def _quarantine_doc_id(batch_id: str, index: int, raw_record: Any) -> str:
    serialized = json.dumps(raw_record, sort_keys=True, ensure_ascii=False, default=str)
    digest = hashlib.sha256(f"{batch_id}|{index}|{serialized}".encode("utf-8")).hexdigest()[:24]
    return f"quar_{digest}"


def _write_quarantine(
    db: Database,
    cfg: MongoSettings,
    items: list[dict[str, Any]],
) -> None:
    if not items:
        return
    ops = [UpdateOne({"_id": item["_id"]}, {"$setOnInsert": item}, upsert=True) for item in items]
    db[cfg.quarantine_collection].bulk_write(ops, ordered=False)


def ingest_jsonl_file(
    db: Database,
    cfg: MongoSettings,
    input_path: Path,
    source_name: str,
    source_url: str,
    batch_id_override: str | None = None,
) -> dict[str, Any]:
    """Ingest a JSONL dataset into MongoDB idempotently with batch logging & quarantine."""
    reliability_cfg = load_reliability_mapping(cfg.reliability_config_path)
    valid_reliabilities = set(reliability_cfg["mappings"].keys())

    started_at = datetime.now(timezone.utc)
    batch_id = batch_id_override or _make_batch_id(source_name, started_at)

    log_doc: dict[str, Any] = {
        "_id": batch_id,
        "batch_id": batch_id,
        "source_name": source_name,
        "source_url": source_url,
        "started_at": started_at,
        "finished_at": None,
        "logged_at": started_at,
        "fetched_count": 0,
        "duration_ms": 0.0,
        "status": "running",
        "records_read": 0,
        "records_inserted": 0,
        "records_skipped_duplicate": 0,
        "records_quarantined": 0,
        "records_failed": 0,
        "errors": [],
        "script_version": cfg.script_version,
        "data_origin": "synthetic",
        "run_metadata": {
            "input_file": str(input_path.name),
            "reliability_config_path": str(cfg.reliability_config_path.name),
            "target_collection": cfg.raw_collection,
        },
    }
    log_col = db[cfg.log_collection]
    log_col.replace_one({"batch_id": batch_id, "source_name": source_name}, log_doc, upsert=True)

    valid_docs: list[dict[str, Any]] = []
    seen_ids_in_batch: set[str] = set()
    quarantine_docs: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    records_read = 0
    intra_batch_duplicates = 0

    try:
        with input_path.open("r", encoding="utf-8") as fh:
            for line_no, raw_line in enumerate(fh, start=1):
                stripped = raw_line.strip()
                if not stripped:
                    continue
                records_read += 1
                try:
                    raw_record = json.loads(stripped)
                except json.JSONDecodeError as exc:
                    err_ts = datetime.now(timezone.utc)
                    quarantine_docs.append(
                        {
                            "_id": _quarantine_doc_id(batch_id, line_no, stripped),
                            "batch_id": batch_id,
                            "source_name": source_name,
                            "source_id": None,
                            "quarantined_at": err_ts,
                            "error_type": "JSONDecodeError",
                            "error_message": str(exc),
                            "data_origin": "synthetic",
                            "raw_record": stripped,
                        }
                    )
                    errors.append(
                        {
                            "source_id": None,
                            "error_type": "JSONDecodeError",
                            "message": f"Line {line_no}: {exc}",
                            "occurred_at": err_ts,
                        }
                    )
                    continue

                try:
                    doc = build_raw_document(raw_record, batch_id, valid_reliabilities)
                    if doc["_id"] in seen_ids_in_batch:
                        intra_batch_duplicates += 1
                        continue
                    seen_ids_in_batch.add(doc["_id"])
                    valid_docs.append(doc)
                except EnvelopeValidationError as exc:
                    err_ts = datetime.now(timezone.utc)
                    src_id = raw_record.get("source_id") if isinstance(raw_record, dict) else None
                    quarantine_docs.append(
                        {
                            "_id": _quarantine_doc_id(batch_id, line_no, raw_record),
                            "batch_id": batch_id,
                            "source_name": source_name,
                            "source_id": str(src_id) if src_id is not None else None,
                            "quarantined_at": err_ts,
                            "error_type": "EnvelopeValidationError",
                            "error_message": str(exc),
                            "data_origin": "synthetic",
                            "raw_record": raw_record,
                        }
                    )
                    errors.append(
                        {
                            "source_id": str(src_id) if src_id is not None else None,
                            "error_type": "EnvelopeValidationError",
                            "message": str(exc),
                            "occurred_at": err_ts,
                        }
                    )

        inserted = 0
        skipped_db_duplicates = 0
        failed_writes = 0

        if valid_docs:
            ops = [
                UpdateOne({"_id": doc["_id"]}, {"$setOnInsert": doc}, upsert=True)
                for doc in valid_docs
            ]
            try:
                res = db[cfg.raw_collection].bulk_write(ops, ordered=False)
                inserted = int(res.upserted_count)
                skipped_db_duplicates = int(res.matched_count)
            except BulkWriteError as bwe:
                details = bwe.details or {}
                inserted = int(details.get("nUpserted", 0))
                skipped_db_duplicates = int(details.get("nMatched", 0))
                write_errors = details.get("writeErrors", [])
                failed_writes = len(write_errors)
                for w_err in write_errors:
                    err_idx = w_err.get("index", -1)
                    bad_doc = valid_docs[err_idx] if 0 <= err_idx < len(valid_docs) else {}
                    err_ts = datetime.now(timezone.utc)
                    quarantine_docs.append(
                        {
                            "_id": _quarantine_doc_id(batch_id, 10000 + err_idx, bad_doc),
                            "batch_id": batch_id,
                            "source_name": source_name,
                            "source_id": bad_doc.get("source_id"),
                            "quarantined_at": err_ts,
                            "error_type": "MongoBulkWriteError",
                            "error_message": w_err.get("errmsg", "Unknown write error"),
                            "data_origin": "synthetic",
                            "raw_record": bad_doc,
                        }
                    )
                    errors.append(
                        {
                            "source_id": bad_doc.get("source_id"),
                            "error_type": "MongoBulkWriteError",
                            "message": w_err.get("errmsg", "Unknown write error"),
                            "occurred_at": err_ts,
                        }
                    )

        _write_quarantine(db, cfg, quarantine_docs)

        total_skipped = intra_batch_duplicates + skipped_db_duplicates
        quarantined_count = len(quarantine_docs)
        if failed_writes > 0 or quarantined_count > 0:
            status = "partial_success" if (inserted + total_skipped) > 0 else "failed"
        else:
            status = "success"

        finished_at = datetime.now(timezone.utc)
        duration_ms = round((finished_at - started_at).total_seconds() * 1000, 2)
        final_update = {
            "finished_at": finished_at,
            "logged_at": finished_at,
            "duration_ms": duration_ms,
            "fetched_count": records_read,
            "status": status,
            "records_read": records_read,
            "records_inserted": inserted,
            "records_skipped_duplicate": total_skipped,
            "records_quarantined": quarantined_count,
            "records_failed": failed_writes,
            "errors": errors,
        }
        log_col.update_one({"batch_id": batch_id, "source_name": source_name}, {"$set": final_update})

        result = {"batch_id": batch_id, "source_name": source_name, **final_update}
        logger.info(
            "Batch %s (%s): status=%s read=%d inserted=%d skipped_dup=%d quarantined=%d failed=%d",
            batch_id,
            source_name,
            status,
            records_read,
            inserted,
            total_skipped,
            quarantined_count,
            failed_writes,
        )
        return result
    except PyMongoError as exc:
        err_ts = datetime.now(timezone.utc)
        errors.append(
            {
                "source_id": None,
                "error_type": type(exc).__name__,
                "message": str(exc),
                "occurred_at": err_ts,
            }
        )
        log_col.update_one(
            {"batch_id": batch_id, "source_name": source_name},
            {
                "$set": {
                    "finished_at": err_ts,
                    "logged_at": err_ts,
                    "status": "failed",
                    "records_read": records_read,
                    "fetched_count": records_read,
                    "errors": errors,
                }
            },
        )
        raise


def run_ingest(source_choice: str = "all", batch_id: str | None = None) -> list[dict[str, Any]]:
    """Run ingestion for sidt, kki, or all synthetic datasets."""
    cfg = get_mongo_settings()
    client = create_mongo_client(cfg)
    sources = {
        "sidt": (
            cfg.synthetic_data_dir / "sidt_kumkm_synthetic.jsonl",
            cfg.source_name_sidt,
            "https://satudata.kemenkopukm.go.id/umkm/sidt-simulasi",
        ),
        "kki": (
            cfg.synthetic_data_dir / "kki_bi_2026_synthetic.jsonl",
            cfg.source_name_kki,
            "https://karyakreatifindonesia.co.id/katalog-simulasi",
        ),
    }

    selected = ["sidt", "kki"] if source_choice == "all" else [source_choice]
    results: list[dict[str, Any]] = []
    try:
        db = get_database(client, cfg)
        for key in selected:
            path, s_name, s_url = sources[key]
            if not path.exists():
                raise FileNotFoundError(
                    f"Dataset sintetis tidak ditemukan: {path}. Jalankan generator lebih dulu."
                )
            b_override = f"{batch_id}_{key}" if (batch_id and len(selected) > 1) else batch_id
            results.append(ingest_jsonl_file(db, cfg, path, s_name, s_url, b_override))
        return results
    finally:
        client.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest synthetic UMKM JSONL datasets to MongoDB.")
    parser.add_argument("--source", choices=["all", "sidt", "kki"], default="all")
    parser.add_argument("--batch-id", default=None)
    args = parser.parse_args()

    res = run_ingest(source_choice=args.source, batch_id=args.batch_id)
    print(json.dumps(res, indent=2, default=str, ensure_ascii=False))


if __name__ == "__main__":
    main()
