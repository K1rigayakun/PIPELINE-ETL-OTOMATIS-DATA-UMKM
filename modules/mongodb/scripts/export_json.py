"""Export MongoDB raw data lake collections to JSON using mongoexport (direct or docker)."""

from __future__ import annotations

import argparse
import json
import logging
import subprocess
from datetime import datetime, timezone
from typing import Any

from modules.mongodb.config import MongoSettings, get_mongo_settings
from modules.mongodb.scripts.common import build_mongoexport_cmd, mask_command

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def run_export(
    collection: str | None = None,
    cfg: MongoSettings | None = None,
    mode: str | None = None,
    preview_only: bool = False,
) -> dict[str, Any]:
    """Export target MongoDB collection to JSON array file."""
    cfg = cfg or get_mongo_settings()
    selected_mode = (mode or cfg.backup_mode).lower()
    target_collection = collection or cfg.raw_collection

    cfg.backup_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    out_path = cfg.backup_dir / f"{cfg.mongo_db}_{target_collection}_{ts}.json"
    cmd = build_mongoexport_cmd(cfg, selected_mode, target_collection, out_path)
    masked = mask_command(cmd)
    logger.info("Export [%s]: %s", selected_mode, masked)

    if preview_only:
        return {
            "preview_only": True,
            "mode": selected_mode,
            "collection": target_collection,
            "output_file": str(out_path),
            "command": masked,
        }

    if selected_mode == "docker":
        with out_path.open("wb") as out_fh:
            proc = subprocess.run(cmd, stdout=out_fh, stderr=subprocess.PIPE, check=False)
    else:
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)

    stderr_txt = proc.stderr.decode("utf-8", errors="replace")
    if proc.returncode != 0:
        out_path.unlink(missing_ok=True)
        raise RuntimeError(
            f"Export gagal (exit={proc.returncode}, mode={selected_mode}): {stderr_txt.strip()}"
        )

    return {
        "status": "success",
        "mode": selected_mode,
        "collection": target_collection,
        "output_file": str(out_path),
        "bytes": out_path.stat().st_size,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Export MongoDB collection to JSON via mongoexport.")
    parser.add_argument("--collection", default=None)
    parser.add_argument("--mode", choices=["direct", "docker"], default=None)
    parser.add_argument("--preview-only", action="store_true")
    args = parser.parse_args()

    res = run_export(
        collection=args.collection,
        mode=args.mode,
        preview_only=args.preview_only,
    )
    print(json.dumps(res, indent=2, default=str))


if __name__ == "__main__":
    main()
