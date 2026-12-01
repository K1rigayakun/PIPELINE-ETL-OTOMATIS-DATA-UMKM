"""Concrete implementation of ExtractorPort & TransformPort for UMKM Hybrid ETL."""

from __future__ import annotations

import itertools
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
BACKEND_DIR = REPO_ROOT / "backend"
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.schemas.umkm import (
    RawUmkmDocument,
    RejectedRecord,
    SourceMetadataLog,
    TransformResult,
    UmkmCleanRecord,
    UmkmEnrichmentLog,
)

from modules.streaming.connectors.kki_bi_scraper import KKI_BI_URL, KkiBiScraper
from modules.streaming.connectors.nominatim_client import NominatimClient
from modules.streaming.connectors.satudata_connector import SATU_DATA_URL, SatuDataConnector
from modules.streaming.transform.dq_scorer import compute_clean_dq_score, compute_raw_completeness
from modules.streaming.transform.matcher import DEFAULT_FUZZY_THRESHOLD, find_best_geographic_match
from modules.streaming.transform.normalizer import (
    harmonize_sector,
    normalize_address,
    normalize_e164_indonesia,
    strip_legal_prefix,
)

WIB = timezone(timedelta(hours=7))


class StreamingPipelineService:
    """Implements `ExtractorPort` and `TransformPort` using real connectors, RapidFuzz, E.164, and Nominatim."""

    def __init__(self, fuzzy_threshold: float = DEFAULT_FUZZY_THRESHOLD) -> None:
        self.kki_scraper = KkiBiScraper()
        self.satudata = SatuDataConnector()
        self.nominatim = NominatimClient()
        self.fuzzy_threshold = fuzzy_threshold
        self._seq = 0
        self._mixed_pool = self._build_interleaved_pool()
        self._cycle = itertools.cycle(self._mixed_pool)

    def _build_interleaved_pool(self) -> list[dict[str, Any]]:
        bi = [
            {
                **r,
                "source_name": "Bank Indonesia - Karya Kreatif Indonesia",
                "source_url": KKI_BI_URL,
                "src_tag": "BI",
            }
            for r in self.kki_scraper.fetch_records()
        ]
        sdi = [
            {
                **r,
                "source_name": "Portal Satu Data Indonesia",
                "source_url": SATU_DATA_URL,
                "src_tag": "SDI",
            }
            for r in self.satudata.fetch_records()
        ]
        interleaved: list[dict[str, Any]] = []
        for a, b in itertools.zip_longest(bi, sdi):
            if a is not None:
                interleaved.append(a)
            if b is not None:
                interleaved.append(b)
        return interleaved

    async def extract_batch(
        self, batch_id: str, batch_size: int = 6, source_mode: str = "mixed"
    ) -> tuple[list[RawUmkmDocument], list[SourceMetadataLog]]:
        t0 = time.perf_counter()
        now = datetime.now(WIB)
        docs: list[RawUmkmDocument] = []
        source_counts: dict[tuple[str, str], int] = {}

        attempts = 0
        while len(docs) < batch_size and attempts < batch_size * 4:
            attempts += 1
            sample = dict(next(self._cycle))
            if source_mode == "kki_bi" and "Bank Indonesia" not in sample["source_name"]:
                continue
            if source_mode == "satu_data" and "Satu Data" not in sample["source_name"]:
                continue

            doc_id = f"RAW_{sample['src_tag']}_{sample['source_id']}_{batch_id}"
            payload = {
                k: v
                for k, v in sample.items()
                if k not in ("source_id", "source_name", "source_url", "src_tag")
            }
            docs.append(
                RawUmkmDocument(
                    _id=doc_id,
                    source_id=sample["source_id"],
                    source_name=sample["source_name"],
                    source_url=sample["source_url"],
                    batch_id=batch_id,
                    extracted_at=now,
                    raw_payload=payload,
                )
            )
            key = (sample["source_name"], sample["source_url"])
            source_counts[key] = source_counts.get(key, 0) + 1

        elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
        meta_logs = [
            SourceMetadataLog(
                batch_id=batch_id,
                source_name=sname,
                source_url=surl,
                fetched_count=cnt,
                status="SUCCESS",
                duration_ms=elapsed_ms,
                logged_at=now,
            )
            for (sname, surl), cnt in source_counts.items()
        ]
        return docs, meta_logs

    async def transform_batch(
        self,
        run_id: str,
        batch_id: str,
        raw_docs: list[RawUmkmDocument],
        existing_clean: list[UmkmCleanRecord],
    ) -> TransformResult:
        now = datetime.now(WIB)
        ts_tag = now.strftime("%H%M%S")
        clean_map: dict[str, UmkmCleanRecord] = {r.id_umkm: r for r in existing_clean}
        clean_out: dict[str, UmkmCleanRecord] = {}
        enrichment_logs: list[UmkmEnrichmentLog] = []
        rejected_records: list[RejectedRecord] = []
        merged_count = 0

        secondary_pool = self.satudata.get_enrichment_reference_pool()

        raw_completeness_list: list[float] = []
        clean_completeness_list: list[float] = []
        valid_phone_count = 0

        for doc in raw_docs:
            p = doc.raw_payload
            raw_completeness_list.append(compute_raw_completeness(p))

            nama_usaha = str(p.get("nama_usaha") or "").strip()
            kota = str(p.get("kota") or p.get("kabupaten_kota") or "").strip()
            provinsi = str(p.get("provinsi") or "Indonesia").strip()
            raw_alamat = str(p.get("alamat") or p.get("alamat_lengkap") or "").strip()
            raw_phone = str(p.get("kontak") or p.get("nomor_kontak") or "").strip()
            raw_email = str(p.get("email") or "").strip()
            lat = p.get("lat") if p.get("lat") is not None else p.get("latitude")
            lng = p.get("lng") if p.get("lng") is not None else p.get("longitude")

            # Cross-source fuzzy enrichment from Satu Data secondary pool if address or phone missing
            if not raw_alamat or not raw_phone or not raw_email:
                matched_sec, sec_score = find_best_geographic_match(
                    nama_usaha, kota, secondary_pool, threshold=self.fuzzy_threshold
                )
                if matched_sec:
                    if not raw_alamat and matched_sec.get("alamat"):
                        raw_alamat = str(matched_sec["alamat"])
                        self._seq += 1
                        enrichment_logs.append(
                            UmkmEnrichmentLog(
                                id_log=f"LOG-{ts_tag}-{self._seq:04d}",
                                id_umkm=doc.source_id,
                                nama_usaha=nama_usaha,
                                field_diperkaya="alamat_lengkap",
                                nilai_lama="(kosong)",
                                nilai_baru=normalize_address(raw_alamat),
                                sumber_pengaya="Satu Data Indonesia",
                                metode_matching=f"Fuzzy Token Sort ({sec_score:.2f})",
                                confidence_score=min(1.0, sec_score),
                                action_status="ENRICHED",
                                timestamp_enrichment=now,
                            )
                        )
                    if not raw_phone and matched_sec.get("kontak"):
                        raw_phone = str(matched_sec["kontak"])
                    if not raw_email and matched_sec.get("email"):
                        raw_email = str(matched_sec["email"])
                    if lat is None and matched_sec.get("lat") is not None:
                        lat = matched_sec["lat"]
                        lng = matched_sec["lng"]

            # ITU-T E.164 normalization
            e164_phone, phone_ok = normalize_e164_indonesia(raw_phone)
            if not phone_ok or not e164_phone:
                self._seq += 1
                rejected_records.append(
                    RejectedRecord(
                        reject_id=f"REJ-{ts_tag}-{self._seq:04d}",
                        run_id=run_id,
                        source_id=doc.source_id,
                        nama_usaha=nama_usaha or doc.source_id,
                        raw_reason="Nomor kontak kosong atau tidak memenuhi format telepon Indonesia (+62 E.164)",
                        failed_rule="MANDATORY_CONTACT_E164",
                        created_at=now,
                    )
                )
                continue

            valid_phone_count += 1
            norm_alamat = normalize_address(raw_alamat) or f"Wilayah {kota}"
            sektor = harmonize_sector(str(p.get("sektor") or p.get("kategori_sektor") or ""))
            email = raw_email or None

            # Address & Nominatim spatial enrichment
            if lat is None or lng is None:
                geo = self.nominatim.geocode(norm_alamat, kota, provinsi)
                if geo:
                    lat, lng = geo
                    self._seq += 1
                    enrichment_logs.append(
                        UmkmEnrichmentLog(
                            id_log=f"LOG-{ts_tag}-{self._seq:04d}",
                            id_umkm=doc.source_id,
                            nama_usaha=nama_usaha,
                            field_diperkaya="latitude & longitude",
                            nilai_lama="null, null",
                            nilai_baru=f"{lat:.4f}, {lng:.4f}",
                            sumber_pengaya="OpenStreetMap Nominatim API",
                            metode_matching="Geocoding Alamat & Kota",
                            confidence_score=0.91,
                            action_status="ENRICHED",
                            timestamp_enrichment=now,
                        )
                    )

            # Check existing golden records for deduplication or idempotent refresh
            candidate_list = [
                {
                    "id_umkm": r.id_umkm,
                    "nama_usaha": r.nama_usaha,
                    "kota": r.kabupaten_kota,
                }
                for r in clean_map.values()
            ]
            matched_existing: UmkmCleanRecord | None = clean_map.get(doc.source_id)
            match_score = 1.0
            if matched_existing is None:
                cand_hit, match_score = find_best_geographic_match(
                    nama_usaha, kota, candidate_list, threshold=0.80
                )
                if cand_hit:
                    matched_existing = clean_map.get(cand_hit["id_umkm"])

            if matched_existing is not None and matched_existing.id_umkm != doc.source_id:
                merged_count += 1
                # Ensure enrichment log FK points to matched_existing.id_umkm and is included in clean_out
                for log in enrichment_logs:
                    if log.id_umkm == doc.source_id:
                        log.id_umkm = matched_existing.id_umkm

                self._seq += 1
                enrichment_logs.append(
                    UmkmEnrichmentLog(
                        id_log=f"LOG-{ts_tag}-{self._seq:04d}",
                        id_umkm=matched_existing.id_umkm,
                        nama_usaha=matched_existing.nama_usaha,
                        field_diperkaya="entity_deduplication",
                        nilai_lama=f"{nama_usaha} ({doc.source_id})",
                        nilai_baru=f"Digabung ke golden record {matched_existing.id_umkm}",
                        sumber_pengaya="Deduplication Engine",
                        metode_matching=f"Prefix Strip + RapidFuzz ({match_score:.2f})",
                        confidence_score=min(1.0, match_score),
                        action_status="MERGED",
                        timestamp_enrichment=now,
                    )
                )
                merged_addr = matched_existing.alamat_lengkap or norm_alamat
                merged_phone = matched_existing.nomor_kontak or e164_phone
                merged_email = matched_existing.email or email
                merged_lat = matched_existing.latitude if matched_existing.latitude is not None else lat
                merged_lng = matched_existing.longitude if matched_existing.longitude is not None else lng
                clean_comp, dq_score = compute_clean_dq_score(
                    matched_existing.nama_usaha,
                    matched_existing.nama_pemilik,
                    merged_addr,
                    merged_phone,
                    True,
                    merged_email,
                    merged_lat,
                    merged_lng,
                    matched_existing.kategori_sektor,
                )
                updated_rec = matched_existing.model_copy(
                    update={
                        "alamat_lengkap": merged_addr,
                        "nomor_kontak": merged_phone,
                        "email": merged_email,
                        "latitude": merged_lat,
                        "longitude": merged_lng,
                        "data_quality_score": max(matched_existing.data_quality_score, dq_score),
                        "updated_at": now,
                    }
                )
                clean_map[updated_rec.id_umkm] = updated_rec
                clean_out[updated_rec.id_umkm] = updated_rec
                clean_completeness_list.append(clean_comp)
                continue

            if e164_phone and raw_phone != e164_phone:
                self._seq += 1
                enrichment_logs.append(
                    UmkmEnrichmentLog(
                        id_log=f"LOG-{ts_tag}-{self._seq:04d}",
                        id_umkm=doc.source_id,
                        nama_usaha=nama_usaha,
                        field_diperkaya="nomor_kontak",
                        nilai_lama=raw_phone,
                        nilai_baru=e164_phone,
                        sumber_pengaya="Normalizer ITU-T E.164",
                        metode_matching="Regex Prefix +62",
                        confidence_score=0.99,
                        action_status="ENRICHED",
                        timestamp_enrichment=now,
                    )
                )

            pemilik = str(p.get("pemilik") or p.get("nama_pemilik") or "Pengelola UMKM").strip()
            clean_comp, dq_score = compute_clean_dq_score(
                nama_usaha,
                pemilik,
                norm_alamat,
                e164_phone,
                phone_ok,
                email,
                lat,
                lng,
                sektor,
            )
            clean_completeness_list.append(clean_comp)

            rec = UmkmCleanRecord(
                id_umkm=doc.source_id,
                nama_usaha=nama_usaha,
                nama_pemilik=pemilik,
                kategori_sektor=sektor,
                alamat_lengkap=norm_alamat,
                kabupaten_kota=kota,
                provinsi=provinsi,
                nomor_kontak=e164_phone,
                email=email,
                latitude=lat,
                longitude=lng,
                status_kurasi_bi=str(p.get("kurasi") or "Terverifikasi"),
                data_quality_score=dq_score,
                updated_at=now,
                source_primary=doc.source_name,
                mongo_raw_id=doc.id,
            )
            clean_map[rec.id_umkm] = rec
            clean_out[rec.id_umkm] = rec

        avg_raw = (
            round(sum(raw_completeness_list) / len(raw_completeness_list), 1)
            if raw_completeness_list
            else 0.0
        )
        avg_clean = (
            round(sum(clean_completeness_list) / len(clean_completeness_list), 1)
            if clean_completeness_list
            else 0.0
        )
        final_clean_list = list(clean_out.values())
        avg_dq = (
            round(sum(r.data_quality_score for r in final_clean_list) / len(final_clean_list), 1)
            if final_clean_list
            else 0.0
        )
        phone_pct = round((valid_phone_count / len(raw_docs)) * 100.0, 1) if raw_docs else 100.0

        return TransformResult(
            clean_records=final_clean_list,
            enrichment_logs=enrichment_logs,
            rejected_records=rejected_records,
            merged_count=merged_count,
            raw_completeness_pct=avg_raw,
            clean_completeness_pct=avg_clean,
            phone_validity_pct=phone_pct,
            avg_dq_score=avg_dq,
        )
