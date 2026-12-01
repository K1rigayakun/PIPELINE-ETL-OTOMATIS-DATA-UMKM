"""MongoDB restore script supporting direct, docker exec, and isolated --target-db."""

from __future__ import annotations

import argparse
import json
import logging
import subprocess
from pathlib import Path
from typing import Any

from modules.mongodb.config import MongoSettings, get_mongo_settings
from modules.mongodb.scripts.common import (
    build_mongorestore_cmd,
    build_namespace_mapping,
    mask_command,
    validate_db_name,
    verify_gzip_archive,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def resolve_latest_archive(backup_dir: Path) -> Path:
    """Return the most recent .archive.gz file in backup_dir."""
    archives = sorted(
        backup_dir.glob("*.archive.gz"),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    if not archives:
        raise FileNotFoundError(f"Tidak ada file backup *.archive.gz di {backup_dir}")
    return archives[0]


def run_restore(
    archive_path: Path | None = None,
    use_latest: bool = False,
    cfg: MongoSettings | None = None,
    mode: str | None = None,
    target_db: str | None = None,
    drop: bool = False,
    dry_run: bool = False,
    preview_only: bool = False,
) -> dict[str, Any]:
    """Restore MongoDB database from a verified .archive.gz backup."""
    cfg = cfg or get_mongo_settings()
    selected_mode = (mode or cfg.backup_mode).lower()
    effective_target_db = validate_db_name(target_db) if target_db is not None else cfg.mongo_db
    ns_map = build_namespace_mapping(cfg.mongo_db, target_db)

    if use_latest:
        target_archive = resolve_latest_archive(cfg.backup_dir)
    elif archive_path is not None:
        target_archive = archive_path
    else:
        raise ValueError("Berikan --archive <path> atau --latest.")

    cmd = build_mongorestore_cmd(
        cfg,
        selected_mode,
        target_archive,
        drop=drop,
        dry_run=dry_run,
        target_db=target_db,
    )
    masked = mask_command(cmd)
    logger.info("Restore [%s -> %s]: %s", selected_mode, effective_target_db, masked)

    if preview_only:
        return {
            "preview_only": True,
            "mode": selected_mode,
            "source_db": cfg.mongo_db,
            "target_db": effective_target_db,
            "namespace_mapping": ns_map,
            "archive": str(target_archive),
            "command": masked,
        }

    verification = verify_gzip_archive(target_archive)

    if selected_mode == "docker":
        with target_archive.open("rb") as in_fh:
            proc = subprocess.run(cmd, stdin=in_fh, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
    else:
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)

    stderr_txt = proc.stderr.decode("utf-8", errors="replace")
    if proc.returncode != 0:
        raise RuntimeError(
            f"Restore gagal (exit={proc.returncode}, mode={selected_mode}): {stderr_txt.strip()}"
        )

    return {
        "status": "success",
        "mode": selected_mode,
        "source_db": cfg.mongo_db,
        "target_db": effective_target_db,
        "namespace_mapping": ns_map,
        "dry_run": dry_run,
        "drop_existing": drop,
        "archive_verified": verification,
        "stderr_summary": stderr_txt.strip()[:500],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Restore MongoDB database from .archive.gz.")
    parser.add_argument("--archive", type=Path, default=None, help="Path to .archive.gz file.")
    parser.add_argument("--latest", action="store_true", help="Use newest archive in BACKUP_DIR.")
    parser.add_argument("--mode", choices=["direct", "docker"], default=None)
    parser.add_argument(
        "--target-db",
        default=None,
        help="Target database name for isolated restore (e.g., umkm_datalake_restore_test).",
    )
    parser.add_argument("--drop", action="store_true", help="Drop existing collections before restore.")
    parser.add_argument("--dry-run", action="store_true", help="Pass --dryRun to mongorestore.")
    parser.add_argument("--preview-only", action="store_true", help="Print masked command without running.")
    args = parser.parse_args()

    res = run_restore(
        archive_path=args.archive,
        use_latest=args.latest,
        mode=args.mode,
        target_db=args.target_db,
        drop=args.drop,
        dry_run=args.dry_run,
        preview_only=args.preview_only,
    )
    print(json.dumps(res, indent=2, default=str))


if __name__ == "__main__":
    main()
