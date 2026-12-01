"""Unit tests for modules/mongodb: hashing, validation, aggregations, MongoRawPort, backup/restore."""

from __future__ import annotations

import gzip
import json
import os
import re
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent.parent.parent
BACKEND_DIR = REPO_ROOT / "backend"
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.core.contracts import MongoRawPort

from modules.mongodb.analytics.aggregations import (
    pipeline_count_per_source_per_batch,
    pipeline_daily_ingest_stats,
    pipeline_distribution_by_region,
    pipeline_duplicate_candidates,
    pipeline_field_completeness,
    pipeline_latest_version_per_entity,
    pipeline_scale_regime_distribution,
)
from modules.mongodb.config import (
    MONGO_MODULE_DIR,
    get_mongo_settings,
    load_reliability_mapping,
)
from modules.mongodb.generator.synthetic_umkm import (
    generate_kki_records,
    generate_malformed_records,
    generate_sidt_records,
)
from modules.mongodb.ingest.hashing import (
    compute_deterministic_doc_id,
    compute_entity_key,
    compute_payload_hash,
)
from modules.mongodb.ingest.validator import EnvelopeValidationError, build_raw_document
from modules.mongodb.raw_port import MongoRawLakeService
from modules.mongodb.scripts.backup_mongo import apply_retention_policy
from modules.mongodb.scripts.common import (
    build_mongodump_cmd,
    build_mongoexport_cmd,
    build_mongorestore_cmd,
    build_namespace_mapping,
    mask_command,
    validate_db_name,
    verify_gzip_archive,
)
from modules.mongodb.scripts.restore_mongo import run_restore

_HEX64_RE = re.compile(r"^[a-f0-9]{64}$")
_PREFIX_RE = re.compile(r"^(ud\.?|cv\.?|pt\.?|galeri)\s+")


def _simulate_duplicate_candidates(docs: list[dict]) -> list[dict]:
    groups: dict[tuple[str, str], dict] = {}
    for d in docs:
        payload = d.get("raw_payload") or {}
        raw_name = payload.get("nama_usaha")
        if raw_name is None:
            raw_name = payload.get("nama_brand")
        city = payload.get("kabupaten_kota")
        if city is None:
            city = payload.get("kota_asal")
        norm_city = (city or "").strip().lower()
        norm_name = _PREFIX_RE.sub("", (raw_name or "").strip().lower()).strip()
        if norm_name == "":
            continue
        key = (norm_name, norm_city)
        grp = groups.setdefault(
            key, {"distinct_entities": set(), "total_snapshots": 0, "candidates": []}
        )
        grp["total_snapshots"] += 1
        grp["distinct_entities"].add(d["entity_key"])
        grp["candidates"].append(
            {"mongo_id": d["_id"], "entity_key": d["entity_key"], "raw_name": raw_name}
        )
    return [
        {
            "normalized_name": norm_name,
            "city": city,
            "distinct_entity_count": len(grp["distinct_entities"]),
            "total_snapshots": grp["total_snapshots"],
            "candidates": grp["candidates"],
        }
        for (norm_name, city), grp in groups.items()
        if len(grp["distinct_entities"]) > 1
    ]


def _simulate_region_distribution(docs: list[dict]) -> list[dict]:
    groups: dict[tuple[str, str], dict] = {}
    for d in docs:
        payload = d.get("raw_payload") or {}
        prov = payload.get("provinsi") or "TIDAK_DIKETAHUI"
        kab = payload.get("kabupaten_kota") or payload.get("kota_asal") or "TIDAK_DIKETAHUI"
        grp = groups.setdefault(
            (prov, kab), {"total_snapshots": 0, "unique_entities": set(), "sources": set()}
        )
        grp["total_snapshots"] += 1
        grp["unique_entities"].add(d["entity_key"])
        grp["sources"].add(d["source_name"])
    return [
        {
            "provinsi": prov,
            "kab_kota": kab,
            "total_snapshots": g["total_snapshots"],
            "total_unique_entities": len(g["unique_entities"]),
            "sources": sorted(g["sources"]),
        }
        for (prov, kab), g in groups.items()
    ]


class TestMongoModule(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = get_mongo_settings()
        rel_map = load_reliability_mapping(self.cfg.reliability_config_path)
        self.valid_reliabilities = set(rel_map["mappings"].keys())

    def test_implements_mongo_raw_port_protocol(self) -> None:
        service = MongoRawLakeService(settings=self.cfg)
        self.assertIsInstance(service, MongoRawPort)

    def test_init_js_and_schemas_exist_and_valid(self) -> None:
        init_js = (MONGO_MODULE_DIR / "01_init_mongo.js").read_text(encoding="utf-8")
        self.assertIn("raw_umkm_documents", init_js)
        self.assertIn("source_metadata_logs", init_js)
        self.assertIn("raw_umkm_quarantine", init_js)
        self.assertIn("vw_raw_umkm_latest", init_js)
        self.assertIn("txt_raw_payload_nama_usaha", init_js)

        for fname in (
            "raw_umkm_documents.validator.json",
            "source_metadata_logs.validator.json",
            "raw_umkm_quarantine.validator.json",
        ):
            parsed = json.loads((MONGO_MODULE_DIR / "schemas" / fname).read_text(encoding="utf-8"))
            self.assertIn("$jsonSchema", parsed)

    def test_synthetic_generator_counts_and_markers(self) -> None:
        base_time = datetime(2026, 12, 1, 8, 0, 0, tzinfo=timezone.utc)
        sidt = generate_sidt_records(base_time)
        kki = generate_kki_records(base_time)
        bad = generate_malformed_records(base_time)

        self.assertGreaterEqual(len(sidt) + len(kki), 40)
        self.assertEqual(len(sidt), 26)
        self.assertEqual(len(kki), 24)
        self.assertEqual(len(bad), 3)

        regimes = set()
        for rec in sidt + kki:
            self.assertEqual(rec["data_origin"], "synthetic")
            regimes.add(rec["raw_payload"]["skala_usaha"]["rezim_regulasi"])
            if rec["source_name"] == "sidt_kumkm":
                self.assertNotIn("kontak_telepon", rec["raw_payload"])
                self.assertNotIn("email", rec["raw_payload"])
        self.assertEqual(regimes, {"PP 7/2021", "UU 20/2008"})

    def test_full_sha256_hashing_and_entity_key(self) -> None:
        payload_a = {"b": 2, "a": 1}
        payload_b = {"a": 1, "b": 2}
        hash_a = compute_payload_hash(payload_a)
        hash_b = compute_payload_hash(payload_b)
        self.assertRegex(hash_a, _HEX64_RE)
        self.assertEqual(hash_a, hash_b)

        entity_key = compute_entity_key("sidt_kumkm", "SIDT-01-1001")
        self.assertEqual(entity_key, "sidt_kumkm:SIDT-01-1001")

        id_1 = compute_deterministic_doc_id("sidt_kumkm", "SIDT-01-1001", hash_a)
        id_2 = compute_deterministic_doc_id("sidt_kumkm", "SIDT-01-1001", hash_b)
        self.assertRegex(id_1, _HEX64_RE)
        self.assertEqual(len(id_1), 64)
        self.assertEqual(id_1, id_2)

        hash_c = compute_payload_hash({"a": 1, "b": 3})
        id_3 = compute_deterministic_doc_id("sidt_kumkm", "SIDT-01-1001", hash_c)
        self.assertNotEqual(hash_a, hash_c)
        self.assertNotEqual(id_1, id_3)

    def test_envelope_validation_and_malformed_rejection(self) -> None:
        base_time = datetime(2026, 12, 1, 8, 0, 0, tzinfo=timezone.utc)
        valid_rec = generate_sidt_records(base_time)[0]
        doc = build_raw_document(valid_rec, "batch_test_01", self.valid_reliabilities)
        self.assertNotIn("is_latest", doc)
        self.assertRegex(doc["_id"], _HEX64_RE)
        self.assertRegex(doc["payload_hash"], _HEX64_RE)
        self.assertEqual(doc["data_origin"], "synthetic")
        self.assertIn(doc["ingest_status"], {"valid", "partial"})

        non_synth = json.loads(json.dumps(valid_rec))
        non_synth["data_origin"] = "production"
        with self.assertRaises(EnvelopeValidationError):
            build_raw_document(non_synth, "batch_test_01", self.valid_reliabilities)

        for bad_rec in generate_malformed_records(base_time):
            with self.assertRaises(EnvelopeValidationError):
                build_raw_document(bad_rec, "batch_test_01", self.valid_reliabilities)

    def test_duplicate_candidates_pipeline_and_logic(self) -> None:
        pl = pipeline_duplicate_candidates()
        match_stages = [s["$match"] for s in pl if "$match" in s]
        self.assertIn({"normalized_name": {"$ne": ""}}, match_stages)
        self.assertIn({"distinct_entity_count": {"$gt": 1}}, match_stages)
        self.assertFalse(any("$merge" in s or "$out" in s for s in pl))

        same_entity_docs = [
            {
                "_id": "a" * 64,
                "entity_key": "sidt_kumkm:SIDT-001",
                "source_name": "sidt_kumkm",
                "raw_payload": {"nama_usaha": "Kopi Medan", "kabupaten_kota": "Kota Medan"},
            },
            {
                "_id": "b" * 64,
                "entity_key": "sidt_kumkm:SIDT-001",
                "source_name": "sidt_kumkm",
                "raw_payload": {"nama_usaha": "Kopi Medan", "kabupaten_kota": "Kota Medan"},
            },
        ]
        self.assertEqual(_simulate_duplicate_candidates(same_entity_docs), [])

        diff_entity_docs = [
            {
                "_id": "c" * 64,
                "entity_key": "sidt_kumkm:SIDT-002",
                "source_name": "sidt_kumkm",
                "raw_payload": {"nama_usaha": "UD. Tenun Ulos Jaya", "kabupaten_kota": "Kota Medan"},
            },
            {
                "_id": "d" * 64,
                "entity_key": "kki_bi_2026:KKI-009",
                "source_name": "kki_bi_2026",
                "raw_payload": {"nama_brand": "Tenun Ulos Jaya ", "kota_asal": "Kota Medan"},
            },
        ]
        cands = _simulate_duplicate_candidates(diff_entity_docs)
        self.assertEqual(len(cands), 1)
        self.assertEqual(cands[0]["distinct_entity_count"], 2)

        empty_name_docs = [
            {
                "_id": "e" * 64,
                "entity_key": "sidt_kumkm:SIDT-010",
                "source_name": "sidt_kumkm",
                "raw_payload": {"nama_usaha": None, "kabupaten_kota": "Kota Medan"},
            },
            {
                "_id": "f" * 64,
                "entity_key": "kki_bi_2026:KKI-011",
                "source_name": "kki_bi_2026",
                "raw_payload": {"nama_brand": "   ", "kota_asal": "Kota Medan"},
            },
        ]
        self.assertEqual(_simulate_duplicate_candidates(empty_name_docs), [])

    def test_region_distribution_separates_snapshots_and_unique_entities(self) -> None:
        pl = pipeline_distribution_by_region()
        project_stage = [s["$project"] for s in pl if "$project" in s][-1]
        self.assertIn("total_snapshots", project_stage)
        self.assertIn("total_unique_entities", project_stage)

        base_time = datetime(2026, 12, 1, 8, 0, 0, tzinfo=timezone.utc)
        sidt_docs = [
            build_raw_document(r, "batch_reg", self.valid_reliabilities)
            for r in generate_sidt_records(base_time)
        ]
        summary = _simulate_region_distribution(sidt_docs)
        self.assertEqual(sum(i["total_snapshots"] for i in summary), 26)
        self.assertEqual(sum(i["total_unique_entities"] for i in summary), 24)

    def test_restore_target_db_export_and_masking(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            archive = tmp_dir / "umkm_datalake_20261201_080000.archive.gz"
            with gzip.open(archive, "wb") as gz:
                gz.write(b"synthetic-archive-payload")

            ver = verify_gzip_archive(archive)
            self.assertTrue(ver["gzip_crc_valid"])

            cmd_default = build_mongorestore_cmd(
                self.cfg, "direct", archive, drop=False, dry_run=True
            )
            self.assertNotIn("--nsFrom", cmd_default)

            preview_isolated = run_restore(
                archive_path=archive,
                cfg=self.cfg,
                mode="docker",
                target_db="umkm_datalake_restore_test",
                drop=True,
                dry_run=True,
                preview_only=True,
            )
            self.assertEqual(preview_isolated["target_db"], "umkm_datalake_restore_test")
            self.assertEqual(
                preview_isolated["namespace_mapping"],
                {
                    "nsInclude": f"{self.cfg.mongo_db}.*",
                    "nsFrom": f"{self.cfg.mongo_db}.*",
                    "nsTo": "umkm_datalake_restore_test.*",
                },
            )

            for bad_db in ("", "   ", "bad db", "bad.db", "bad/db", "admin", "local", "config", "x" * 65):
                with self.assertRaises(ValueError):
                    validate_db_name(bad_db)
                with self.assertRaises(ValueError):
                    build_namespace_mapping(self.cfg.mongo_db, bad_db)

            dummy_pw = "test_only_" + "redacted"
            masked = mask_command(
                [
                    "mongorestore",
                    f"--uri=mongodb://testuser:{dummy_pw}@localhost:27017/",
                    "--password",
                    dummy_pw,
                ]
            )
            self.assertNotIn(dummy_pw, masked)
            self.assertIn("--uri=<REDACTED>", masked)

            cmd_dump = build_mongodump_cmd(self.cfg, "docker", archive)
            self.assertEqual(cmd_dump[:3], ["docker", "exec", self.cfg.mongo_container_name])

            cmd_export = build_mongoexport_cmd(self.cfg, "docker", self.cfg.raw_collection, tmp_dir / "out.json")
            self.assertIn("mongoexport", cmd_export)

    def test_retention_policy_keeps_min_and_deletes_old(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            now = datetime(2026, 12, 10, 0, 0, 0, tzinfo=timezone.utc)
            files = []
            for days_ago in (1, 3, 10, 15):
                p = tmp_dir / f"umkm_datalake_{days_ago}.archive.gz"
                p.write_bytes(b"data")
                ts = (now - timedelta(days=days_ago)).timestamp()
                os.utime(p, (ts, ts))
                files.append(p)

            deleted = apply_retention_policy(tmp_dir, retention_days=7, keep_min=2, now=now)
            self.assertEqual(len(deleted), 2)
            self.assertTrue(files[0].exists())
            self.assertTrue(files[1].exists())
            self.assertFalse(files[2].exists())
            self.assertFalse(files[3].exists())

    def test_all_aggregation_builders_and_schema_doc_hashes(self) -> None:
        pipelines = [
            pipeline_count_per_source_per_batch(),
            pipeline_field_completeness(),
            pipeline_distribution_by_region(),
            pipeline_duplicate_candidates(),
            pipeline_scale_regime_distribution(),
            pipeline_daily_ingest_stats(),
            pipeline_latest_version_per_entity(),
        ]
        for pl in pipelines:
            self.assertIsInstance(pl, list)
            self.assertGreater(len(pl), 0)

        schema_doc = (MONGO_MODULE_DIR / "docs" / "schema_design.md").read_text(encoding="utf-8")
        json_blocks = re.findall(r"```json\s*(\{.*?\})\s*```", schema_doc, flags=re.DOTALL)
        self.assertGreaterEqual(len(json_blocks), 2)
        for idx in (0, 1):
            example = json.loads(json_blocks[idx])
            expected_payload_hash = compute_payload_hash(example["raw_payload"])
            expected_id = compute_deterministic_doc_id(
                example["source_name"], example["source_id"], expected_payload_hash
            )
            self.assertEqual(example["payload_hash"], expected_payload_hash)
            self.assertEqual(example["_id"], expected_id)


if __name__ == "__main__":
    unittest.main()
