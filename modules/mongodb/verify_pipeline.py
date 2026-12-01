"""End-to-end self-check script for modules/mongodb (static hygiene + optional live MongoDB checks)."""

from __future__ import annotations

import json
import re
from typing import Any

from pymongo.errors import PyMongoError

from modules.mongodb.analytics.aggregations import run_all_aggregations
from modules.mongodb.analytics.explain_indexes import run_index_explain_checks
from modules.mongodb.config import MONGO_MODULE_DIR, REPO_ROOT, get_mongo_settings
from modules.mongodb.db.mongo_client import create_mongo_client, verify_connection
from modules.mongodb.db.setup_collections import setup_database
from modules.mongodb.generator.synthetic_umkm import write_synthetic_datasets
from modules.mongodb.ingest.loader import run_ingest
from modules.mongodb.scripts.backup_mongo import run_backup
from modules.mongodb.scripts.export_json import run_export
from modules.mongodb.scripts.restore_mongo import run_restore

_SECRET_PATTERN = re.compile(
    r"mongodb(\+srv)?://(?!\{)[^:\s<\"']+:(?!\{)[^@\s>\"']+@",
    re.IGNORECASE,
)


def check_no_hardcoded_secrets() -> dict[str, Any]:
    """Scan modules/mongodb files for hardcoded MongoDB credential URIs."""
    flagged: list[str] = []
    for file_path in MONGO_MODULE_DIR.rglob("*"):
        if file_path.is_file() and file_path.suffix in {".py", ".json", ".js"}:
            content = file_path.read_text(encoding="utf-8", errors="ignore")
            if _SECRET_PATTERN.search(content):
                flagged.append(str(file_path.relative_to(REPO_ROOT)))
    return {"passed": len(flagged) == 0, "flagged_files": flagged}


def main() -> None:
    cfg = get_mongo_settings()
    root_gitignore = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    report: dict[str, Any] = {
        "secret_scan": check_no_hardcoded_secrets(),
        "env_hygiene": {
            "env_file_present": (REPO_ROOT / ".env").exists(),
            "env_ignored_in_root_gitignore": ".env" in root_gitignore,
        },
        "synthetic_generation": write_synthetic_datasets(),
        "backup_preview": run_backup(cfg=cfg, preview_only=True),
        "export_preview": run_export(cfg=cfg, preview_only=True),
        "restore_preview_target_db": run_restore(
            archive_path=cfg.backup_dir / "sample.archive.gz",
            cfg=cfg,
            target_db="umkm_datalake_restore_test",
            drop=True,
            dry_run=True,
            preview_only=True,
        ),
    }

    client = create_mongo_client(cfg, timeout_ms=2500)
    try:
        server = verify_connection(client)
        report["mongodb_live"] = {"connected": True, "server": server}
    except PyMongoError as exc:
        report["mongodb_live"] = {
            "connected": False,
            "target": cfg.masked_mongo_target(),
            "reason": str(exc),
            "note": (
                "MongoDB live tidak tersedia di mesin ini. Jalankan setup, ingest 2x, "
                "explain, agregasi, dan backup/restore di environment Docker/Atlas Anda."
            ),
        }
        print(json.dumps(report, indent=2, default=str, ensure_ascii=False))
        return
    finally:
        client.close()

    report["setup"] = setup_database(cfg)
    run_1 = run_ingest(source_choice="all")
    run_2 = run_ingest(source_choice="all")
    report["idempotency_check"] = {
        "run_1": run_1,
        "run_2": run_2,
        "run_2_inserted_zero": all(r["records_inserted"] == 0 for r in run_2),
    }
    report["explain_checks"] = run_index_explain_checks(cfg)
    report["aggregations"] = run_all_aggregations(cfg)
    print(json.dumps(report, indent=2, default=str, ensure_ascii=False))


if __name__ == "__main__":
    main()
