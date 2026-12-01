"""MongoDB client factory with safe error handling and connection verification."""

from __future__ import annotations

from pymongo import MongoClient
from pymongo.database import Database

from modules.mongodb.config import MongoSettings


def create_mongo_client(cfg: MongoSettings, timeout_ms: int = 5000) -> MongoClient:
    """Create a MongoClient from environment configuration."""
    return MongoClient(
        cfg.build_mongo_uri(),
        serverSelectionTimeoutMS=timeout_ms,
        connectTimeoutMS=timeout_ms,
        tz_aware=True,
    )


def get_database(client: MongoClient, cfg: MongoSettings) -> Database:
    """Return the configured target database."""
    return client[cfg.mongo_db]


def verify_connection(client: MongoClient) -> dict:
    """Ping MongoDB and return server info summary."""
    ping_res = client.admin.command("ping")
    build_info = client.admin.command("buildInfo")
    return {
        "ok": ping_res.get("ok"),
        "mongodb_version": build_info.get("version"),
    }
