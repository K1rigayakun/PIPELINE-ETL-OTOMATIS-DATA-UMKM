"""Initialize MongoDB collections, $jsonSchema validators, indexes, and latest view."""

from __future__ import annotations

import json
import logging
from typing import Any

from pymongo import ASCENDING, DESCENDING, TEXT
from pymongo.database import Database
from pymongo.errors import CollectionInvalid, OperationFailure

from modules.mongodb.config import MONGO_MODULE_DIR, MongoSettings, get_mongo_settings
from modules.mongodb.db.mongo_client import create_mongo_client, get_database, verify_connection

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

SCHEMAS_DIR = MONGO_MODULE_DIR / "schemas"


def _load_validator(filename: str) -> dict[str, Any]:
    path = SCHEMAS_DIR / filename
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def _ensure_collection_with_validator(
    db: Database,
    collection_name: str,
    validator: dict[str, Any],
) -> None:
    existing = set(db.list_collection_names())
    if collection_name not in existing:
        try:
            db.create_collection(
                collection_name,
                validator=validator,
                validationLevel="strict",
                validationAction="error",
            )
            logger.info("Created collection '%s' with $jsonSchema validator.", collection_name)
            return
        except CollectionInvalid:
            pass

    db.command(
        {
            "collMod": collection_name,
            "validator": validator,
            "validationLevel": "strict",
            "validationAction": "error",
        }
    )
    logger.info("Updated $jsonSchema validator on existing collection '%s'.", collection_name)


def _create_indexes(db: Database, cfg: MongoSettings) -> dict[str, list[str]]:
    raw_col = db[cfg.raw_collection]
    log_col = db[cfg.log_collection]
    quarantine_col = db[cfg.quarantine_collection]

    raw_indexes = [
        raw_col.create_index(
            [("entity_key", ASCENDING), ("payload_hash", ASCENDING)],
            name="uniq_entity_payload",
            unique=True,
            partialFilterExpression={
                "entity_key": {"$exists": True},
                "payload_hash": {"$exists": True},
            },
        ),
        raw_col.create_index(
            [("source_name", ASCENDING), ("source_id", ASCENDING), ("extracted_at", DESCENDING)],
            name="idx_source_id_extracted",
        ),
        raw_col.create_index(
            [
                ("entity_key", ASCENDING),
                ("extracted_at", DESCENDING),
                ("ingested_at", DESCENDING),
                ("_id", DESCENDING),
            ],
            name="idx_entity_latest_sort",
        ),
        raw_col.create_index([("extracted_at", DESCENDING)], name="idx_extracted_at"),
        raw_col.create_index([("batch_id", ASCENDING)], name="idx_batch_id"),
        raw_col.create_index([("source_reliability", ASCENDING)], name="idx_source_reliability"),
        raw_col.create_index(
            [("raw_payload.nama_usaha", TEXT), ("raw_payload.nama_brand", TEXT)],
            name="txt_raw_payload_nama_usaha",
        ),
    ]

    log_indexes = [
        log_col.create_index(
            [("batch_id", ASCENDING), ("source_name", ASCENDING)],
            name="uniq_batch_source",
            unique=True,
        ),
        log_col.create_index(
            [("source_name", ASCENDING), ("started_at", DESCENDING)],
            name="idx_source_started",
        ),
    ]

    quarantine_indexes = [
        quarantine_col.create_index([("batch_id", ASCENDING)], name="idx_quarantine_batch"),
        quarantine_col.create_index([("quarantined_at", DESCENDING)], name="idx_quarantine_time"),
    ]

    return {
        cfg.raw_collection: raw_indexes,
        cfg.log_collection: log_indexes,
        cfg.quarantine_collection: quarantine_indexes,
    }


def _ensure_latest_view(db: Database, cfg: MongoSettings) -> None:
    """Create a read-only view resolving the latest snapshot per entity_key without mutating data."""
    view_name = "vw_raw_umkm_latest"
    pipeline = [
        {"$match": {"entity_key": {"$exists": True}}},
        {"$sort": {"entity_key": 1, "extracted_at": -1, "ingested_at": -1, "_id": -1}},
        {"$group": {"_id": "$entity_key", "latest_doc": {"$first": "$$ROOT"}}},
        {"$replaceRoot": {"newRoot": "$latest_doc"}},
    ]
    existing = set(db.list_collection_names())
    if view_name in existing:
        db.drop_collection(view_name)
    try:
        db.create_collection(view_name, viewOn=cfg.raw_collection, pipeline=pipeline)
        logger.info("Created read-only view '%s' on '%s'.", view_name, cfg.raw_collection)
    except OperationFailure as exc:
        logger.warning("Could not create view '%s': %s", view_name, exc)


def setup_database(cfg: MongoSettings | None = None) -> dict[str, Any]:
    """Run full collection validator, index, and view setup."""
    cfg = cfg or get_mongo_settings()
    client = create_mongo_client(cfg)
    try:
        server = verify_connection(client)
        db = get_database(client, cfg)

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
        _ensure_latest_view(db, cfg)
        return {
            "target": cfg.masked_mongo_target(),
            "server": server,
            "indexes_created": indexes,
        }
    finally:
        client.close()


if __name__ == "__main__":
    summary = setup_database()
    print(json.dumps(summary, indent=2, default=str))
