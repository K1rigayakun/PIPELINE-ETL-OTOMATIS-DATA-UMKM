"""Unit and contract tests for modules/streaming (Connectors, E.164, Fuzzy Match, Port Contracts)."""

from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent.parent.parent
BACKEND_DIR = REPO_ROOT / "backend"
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.core.contracts import ExtractorPort, TransformPort

from modules.streaming.connectors.nominatim_client import is_within_indonesia
from modules.streaming.streaming_port import StreamingPipelineService
from modules.streaming.transform.matcher import compute_entity_similarity
from modules.streaming.transform.normalizer import (
    harmonize_sector,
    normalize_address,
    normalize_e164_indonesia,
    strip_legal_prefix,
)


class TestStreamingModule(unittest.TestCase):
    def test_implements_extractor_and_transform_ports(self) -> None:
        svc = StreamingPipelineService()
        self.assertIsInstance(svc, ExtractorPort)
        self.assertIsInstance(svc, TransformPort)

    def test_e164_normalization_and_address_and_sector(self) -> None:
        self.assertEqual(normalize_e164_indonesia("0812-3344-5566"), ("+6281233445566", True))
        self.assertEqual(normalize_e164_indonesia("85640112233"), ("+6285640112233", True))
        self.assertEqual(normalize_e164_indonesia("+62 813-4200-7788"), ("+6281342007788", True))
        self.assertEqual(normalize_e164_indonesia(""), (None, False))

        self.assertEqual(normalize_address("Jln. Slamet Riyadi No.12"), "Jl. Slamet Riyadi No. 12")
        self.assertEqual(harmonize_sector("F&B"), "Kuliner & F&B")
        self.assertEqual(harmonize_sector("Wastra"), "Fashion & Wastra")
        self.assertEqual(strip_legal_prefix("CV. Batik Canting Mas"), "batik canting mas")

    def test_fuzzy_similarity_and_indonesia_bounds(self) -> None:
        score = compute_entity_similarity("CV Batik Canting Mas", "Batik Canting Mas")
        self.assertGreaterEqual(score, 0.95)
        self.assertTrue(is_within_indonesia(-7.5696, 110.8012))
        self.assertFalse(is_within_indonesia(35.6762, 139.6503))

    def test_extract_and_transform_batch_end_to_end(self) -> None:
        svc = StreamingPipelineService()
        docs, meta = asyncio.run(svc.extract_batch("BATCH-UNIT-01", batch_size=6, source_mode="mixed"))
        self.assertEqual(len(docs), 6)
        self.assertGreaterEqual(len(meta), 1)

        res = asyncio.run(svc.transform_batch("RUN-UNIT-01", "BATCH-UNIT-01", docs, []))
        self.assertGreater(len(res.clean_records), 0)
        self.assertGreaterEqual(res.avg_dq_score, 85.0)
        for rec in res.clean_records:
            self.assertTrue(rec.nomor_kontak.startswith("+62"))

    def test_scale_600_records_enrichment_dedup_and_rejection(self) -> None:
        svc = StreamingPipelineService()
        docs, meta = asyncio.run(svc.extract_batch("BATCH-SCALE-600", batch_size=600, source_mode="mixed"))
        self.assertEqual(len(docs), 600)
        res = asyncio.run(svc.transform_batch("RUN-SCALE-600", "BATCH-SCALE-600", docs, []))
        self.assertGreaterEqual(len(res.clean_records), 500)
        self.assertGreater(res.merged_count, 0)
        self.assertGreater(len(res.rejected_records), 0)
        self.assertGreater(len(res.enrichment_logs), 0)
        self.assertGreaterEqual(res.avg_dq_score, 90.0)


if __name__ == "__main__":
    unittest.main()
