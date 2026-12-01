"""Shared command builders and verification helpers for MongoDB backup/restore/export."""

from __future__ import annotations

import gzip
import hashlib
import re
from pathlib import Path

from modules.mongodb.config import MongoSettings

_INVALID_DB_CHARS_RE = re.compile(r'[/\\.\s"$*<>:|?\x00]')
_RESERVED_DB_NAMES = {"admin", "local", "config"}


def validate_db_name(db_name: str) -> str:
    """Validate MongoDB database name and reject unsafe or reserved identifiers."""
    if not isinstance(db_name, str) or not db_name:
        raise ValueError("Nama database tidak boleh kosong.")
    if db_name != db_name.strip() or _INVALID_DB_CHARS_RE.search(db_name):
        raise ValueError(
            f"Nama database tidak valid: {db_name!r}. Hindari spasi dan karakter /\\.\"$*<>:|?"
        )
    if len(db_name.encode("utf-8")) > 64:
        raise ValueError(f"Nama database melebihi batas 64 byte MongoDB: {db_name!r}")
    if db_name.lower() in _RESERVED_DB_NAMES:
        raise ValueError(f"Nama database sistem tidak diizinkan sebagai target restore: {db_name!r}")
    return db_name


def build_namespace_mapping(
    source_db: str,
    target_db: str | None,
) -> dict[str, str] | None:
    """Return mongorestore namespace mapping flags when restoring to a different database."""
    src = validate_db_name(source_db)
    if target_db is None:
        return None
    dst = validate_db_name(target_db)
    if dst == src:
        return None
    return {
        "nsInclude": f"{src}.*",
        "nsFrom": f"{src}.*",
        "nsTo": f"{dst}.*",
    }


def mask_command(cmd: list[str]) -> str:
    """Return a shell-safe command string with credentials redacted."""
    masked: list[str] = []
    redact_next = False
    for part in cmd:
        if redact_next:
            masked.append("<REDACTED>")
            redact_next = False
            continue
        if part in ("--password", "-p"):
            masked.append(part)
            redact_next = True
        elif part.startswith("--uri="):
            masked.append("--uri=<REDACTED>")
        elif "://" in part and "@" in part:
            scheme = part.split("://", 1)[0]
            masked.append(f"{scheme}://<REDACTED>")
        else:
            masked.append(part)
    return " ".join(masked)


def _auth_flags(cfg: MongoSettings) -> list[str]:
    if cfg.mongo_uri_override:
        return [f"--uri={cfg.mongo_uri_override}"]
    flags: list[str] = ["--host", cfg.mongo_host, "--port", str(cfg.mongo_port)]
    if cfg.mongo_user and cfg.mongo_password:
        flags.extend(
            [
                "--username",
                cfg.mongo_user,
                "--password",
                cfg.mongo_password,
                "--authenticationDatabase",
                cfg.mongo_auth_source,
            ]
        )
    return flags


def _docker_inner_auth(cfg: MongoSettings) -> list[str]:
    if cfg.mongo_uri_override and not cfg.mongo_uri_override.startswith("mongodb://localhost"):
        return [f"--uri={cfg.mongo_uri_override}"]
    if cfg.mongo_user and cfg.mongo_password:
        return [
            "--username",
            cfg.mongo_user,
            "--password",
            cfg.mongo_password,
            "--authenticationDatabase",
            cfg.mongo_auth_source,
        ]
    return []


def build_mongodump_cmd(cfg: MongoSettings, mode: str, archive_path: Path) -> list[str]:
    """Build mongodump command for 'direct' or 'docker' (stdout stream) mode."""
    if mode == "direct":
        return [
            "mongodump",
            *_auth_flags(cfg),
            "--db",
            cfg.mongo_db,
            f"--archive={archive_path}",
            "--gzip",
        ]
    if mode == "docker":
        return [
            "docker",
            "exec",
            cfg.mongo_container_name,
            "mongodump",
            *_docker_inner_auth(cfg),
            "--db",
            cfg.mongo_db,
            "--archive",
            "--gzip",
        ]
    raise ValueError(f"Mode tidak dikenal: {mode}. Gunakan 'direct' atau 'docker'.")


def build_mongorestore_cmd(
    cfg: MongoSettings,
    mode: str,
    archive_path: Path,
    drop: bool = False,
    dry_run: bool = False,
    target_db: str | None = None,
) -> list[str]:
    """Build mongorestore command for 'direct' or 'docker' (stdin stream) mode."""
    extra: list[str] = []
    ns_map = build_namespace_mapping(cfg.mongo_db, target_db)
    if ns_map is not None:
        extra.extend(
            [
                "--nsInclude",
                ns_map["nsInclude"],
                "--nsFrom",
                ns_map["nsFrom"],
                "--nsTo",
                ns_map["nsTo"],
            ]
        )
    if drop:
        extra.append("--drop")
    if dry_run:
        extra.append("--dryRun")

    if mode == "direct":
        return [
            "mongorestore",
            *_auth_flags(cfg),
            f"--archive={archive_path}",
            "--gzip",
            *extra,
        ]
    if mode == "docker":
        return [
            "docker",
            "exec",
            "-i",
            cfg.mongo_container_name,
            "mongorestore",
            *_docker_inner_auth(cfg),
            "--archive",
            "--gzip",
            *extra,
        ]
    raise ValueError(f"Mode tidak dikenal: {mode}. Gunakan 'direct' atau 'docker'.")


def build_mongoexport_cmd(
    cfg: MongoSettings,
    mode: str,
    collection: str,
    output_path: Path,
) -> list[str]:
    """Build mongoexport command for JSON export in 'direct' or 'docker' mode."""
    if mode == "direct":
        return [
            "mongoexport",
            *_auth_flags(cfg),
            "--db",
            cfg.mongo_db,
            "--collection",
            collection,
            f"--out={output_path}",
            "--jsonArray",
            "--pretty",
        ]
    if mode == "docker":
        return [
            "docker",
            "exec",
            cfg.mongo_container_name,
            "mongoexport",
            *_docker_inner_auth(cfg),
            "--db",
            cfg.mongo_db,
            "--collection",
            collection,
            "--jsonArray",
            "--pretty",
        ]
    raise ValueError(f"Mode tidak dikenal: {mode}. Gunakan 'direct' atau 'docker'.")


def verify_gzip_archive(archive_path: Path) -> dict[str, object]:
    """Verify backup archive exists, is non-empty, and passes full gzip CRC decompression."""
    if not archive_path.exists():
        raise FileNotFoundError(f"File backup tidak ditemukan: {archive_path}")
    size_bytes = archive_path.stat().st_size
    if size_bytes == 0:
        raise ValueError(f"File backup kosong (0 byte): {archive_path}")

    sha256 = hashlib.sha256()
    with archive_path.open("rb") as raw_fh:
        while chunk := raw_fh.read(65536):
            sha256.update(chunk)

    uncompressed_bytes = 0
    with gzip.open(archive_path, "rb") as gz_fh:
        while chunk := gz_fh.read(65536):
            uncompressed_bytes += len(chunk)

    return {
        "archive_path": str(archive_path),
        "compressed_bytes": size_bytes,
        "uncompressed_bytes": uncompressed_bytes,
        "sha256": sha256.hexdigest(),
        "gzip_crc_valid": True,
    }
