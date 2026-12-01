"""Automated MongoDB backup script with timestamping, retention, and verification."""

from __future__ import annotations

import argparse
import json
import logging
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from modules.mongodb.config import MongoSettings, get_mongo_settings
from modules.mongodb.scripts.common import build_mongodump_cmd, mask_command, verify_gzip_archive

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def apply_retention_policy(
    backup_dir: Path,
    retention_days: int,
    keep_min: int,
    now: datetime | None = None,
) -> list[str]:
    """Delete backup archives older than retention_days while keeping at least keep_min newest."""
    ref_now = now or datetime.now(timezone.utc)
    cutoff = ref_now - timedelta(days=retention_days)
    archives = sorted(
        backup_dir.glob("*.archive.gz"),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )

    deleted: list[str] = []
    for idx, archive in enumerate(archives):
        if idx < keep_min:
            continue
        mtime = datetime.fromtimestamp(archive.stat().st_mtime, tz=timezone.utc)
        if mtime < cutoff:
            archive.unlink(missing_ok=True)
            meta_file = archive.with_suffix(".meta.json")
            meta_file.unlink(missing_ok=True)
            deleted.append(archive.name)
            logger.info("Removed expired backup: %s", archive.name)
    return deleted


def run_backup(
    cfg: MongoSettings | None = None,
    mode: str | None = None,
    retention_days: int | None = None,
    keep_min: int | None = None,
    preview_only: bool = False,
) -> dict[str, Any]:
    """Run mongodump --archive --gzip, verify the archive, and enforce retention."""
    cfg = cfg or get_mongo_settings()
    selected_mode = (mode or cfg.backup_mode).lower()
    days = retention_days if retention_days is not None else cfg.backup_retention_days
    min_keep = keep_min if keep_min is not None else cfg.backup_retention_keep_min

    cfg.backup_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    archive_path = cfg.backup_dir / f"{cfg.mongo_db}_{ts}.archive.gz"
    cmd = build_mongodump_cmd(cfg, selected_mode, archive_path)
    masked = mask_command(cmd)
    logger.info("Running backup [%s]: %s", selected_mode, masked)

    if preview_only:
        return {
            "preview_only": True,
            "mode": selected_mode,
            "target_archive": str(archive_path),
            "command": masked,
        }

    if selected_mode == "docker":
        with archive_path.open("wb") as out_fh:
            proc = subprocess.run(cmd, stdout=out_fh, stderr=subprocess.PIPE, check=False)
        stderr_txt = proc.stderr.decode("utf-8", errors="replace")
    else:
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
        stderr_txt = proc.stderr.decode("utf-8", errors="replace")

    if proc.returncode != 0:
        archive_path.unlink(missing_ok=True)
        raise RuntimeError(
            f"Backup gagal (exit={proc.returncode}, mode={selected_mode}): {stderr_txt.strip()}"
        )

    verification = verify_gzip_archive(archive_path)
    meta = {
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "database": cfg.mongo_db,
        "mode": selected_mode,
        "verification": verification,
    }
    meta_path = archive_path.with_suffix(".meta.json")
    meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")

    deleted = apply_retention_policy(cfg.backup_dir, days, min_keep)
    return {
        "status": "success",
        "mode": selected_mode,
        "verification": verification,
        "meta_file": str(meta_path),
        "expired_deleted": deleted,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Backup MongoDB database with mongodump --archive --gzip.")
    parser.add_argument("--mode", choices=["direct", "docker"], default=None)
    parser.add_argument("--retention-days", type=int, default=None)
    parser.add_argument("--keep-min", type=int, default=None)
    parser.add_argument("--preview-only", action="store_true", help="Print masked command without running.")
    args = parser.parse_args()

    res = run_backup(
        mode=args.mode,
        retention_days=args.retention_days,
        keep_min=args.keep_min,
        preview_only=args.preview_only,
    )
    print(json.dumps(res, indent=2, default=str))


if __name__ == "__main__":
    main()
