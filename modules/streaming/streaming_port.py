"""Concrete implementation of ExtractorPort & TransformPort for UMKM Hybrid ETL."""

from __future__ import annotations

import itertools
import math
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
from app.transforms.kki_enrichment import parse_kabupaten_kota_from_address

from modules.streaming.connectors.kki_bi_scraper import KKI_BI_URL, KkiBiScraper
from modules.streaming.connectors.nominatim_client import NominatimClient
from modules.streaming.connectors.satudata_connector import SATU_DATA_URL, SatuDataConnector
from modules.streaming.transform.dq_scorer import compute_clean_dq_score, compute_raw_completeness
from modules.streaming.transform.matcher import DEFAULT_FUZZY_THRESHOLD, find_best_geographic_match
from modules.streaming.transform.normalizer import (
    harmonize_sector,
    normalize_address,
    normalize_e164_indonesia,
    normalize_email,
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
        self._run_nonce = int(time.time()) % 10000
        self._mixed_pool = self._build_interleaved_pool()
        self._cycle = itertools.cycle(self._mixed_pool)

        # Pre-index secondary pool by lowercase city for fast O(1) lookup during scale runs
        self._secondary_by_city: dict[str, list[dict[str, Any]]] = {}
        for item in self.satudata.get_enrichment_reference_pool():
            city_key = str(item.get("kota") or "").strip().lower()
            self._secondary_by_city.setdefault(city_key, []).append(item)

    def _build_interleaved_pool(self) -> list[dict[str, Any]]:
        bi = [
            {
                **r,
                "source_name": "Bank Indonesia - Karya Kreatif Indonesia",
                "source_url": r.get("detail_url") or KKI_BI_URL,
                "source_url_base": KKI_BI_URL,
                "src_tag": "BI",
            }
            for r in self.kki_scraper.fetch_records()
        ]
        sdi = [
            {
                **r,
                "source_name": "Portal Satu Data Indonesia",
                "source_url": r.get("source_dataset") or SATU_DATA_URL,
                "source_url_base": SATU_DATA_URL,
                "src_tag": "SDI",
            }
            for r in self.satudata.fetch_records()
        ]
        # Interleave 10 primary KKI BI records per 1 secondary Satu Data record so every micro-batch >= 6 spans both portals
        interleaved: list[dict[str, Any]] = []
        sdi_idx = 0
        for idx, bi_item in enumerate(bi):
            interleaved.append(bi_item)
            if (idx + 1) % 5 == 0 and sdi_idx < len(sdi):
                # Put SDI early for small batches (5 BI + 1 SDI in batch 6, 10:1 overall scale after)
                if idx < 15 or (idx + 1) % 10 == 0:
                    interleaved.append(sdi[sdi_idx])
                    sdi_idx += 1
        while sdi_idx < len(sdi):
            interleaved.append(sdi[sdi_idx])
            sdi_idx += 1
        return interleaved

    async def extract_batch(
        self, batch_id: str, batch_size: int = 6, source_mode: str = "mixed"
    ) -> tuple[list[RawUmkmDocument], list[SourceMetadataLog]]:
        t0 = time.perf_counter()
        now = datetime.now(WIB)
        docs: list[RawUmkmDocument] = []
        source_counts: dict[tuple[str, str], int] = {}

        attempts = 0
        max_attempts = max(batch_size * 6, len(self._mixed_pool) + 20)
        while len(docs) < batch_size and attempts < max_attempts:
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
                if k not in ("source_id", "source_name", "source_url", "source_url_base", "src_tag")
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
            key = (sample["source_name"], sample.get("source_url_base") or sample["source_url"])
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

    def _next_id(self, prefix: str, ts_tag: str) -> str:
        self._seq += 1
        return f"{prefix}-{ts_tag}-{self._run_nonce:04d}{self._seq:05d}"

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
        city_index: dict[str, list[dict[str, str]]] = {}
        for r in existing_clean:
            city_index.setdefault(r.kabupaten_kota.strip().lower(), []).append(
                {"id_umkm": r.id_umkm, "nama_usaha": r.nama_usaha, "kota": r.kabupaten_kota}
            )

        clean_out: dict[str, UmkmCleanRecord] = {}
        enrichment_logs: list[UmkmEnrichmentLog] = []
        rejected_records: list[RejectedRecord] = []
        merged_count = 0

        raw_completeness_list: list[float] = []
        clean_completeness_list: list[float] = []
        valid_phone_count = 0

        for doc in raw_docs:
            p = doc.raw_payload
            raw_completeness_list.append(compute_raw_completeness(p))

            nama_usaha = str(p.get("nama_usaha") or "").strip()
            raw_alamat = str(p.get("alamat") or p.get("alamat_lengkap") or "").strip()
            if raw_alamat in ("-", "http://-", "null", "None"):
                raw_alamat = ""
            kota = str(p.get("kota") or p.get("kabupaten_kota") or "").strip()
            if not kota and raw_alamat:
                kota = parse_kabupaten_kota_from_address(raw_alamat) or ""
            provinsi = str(p.get("provinsi") or "Indonesia").strip()
            raw_phone = str(p.get("kontak") or p.get("nomor_kontak") or "").strip()
            raw_email = normalize_email(str(p.get("email") or "").strip()) or ""
            if raw_phone in ("-", "null", "None"):
                raw_phone = ""
            lat = p.get("lat") if p.get("lat") is not None else p.get("latitude")
            lng = p.get("lng") if p.get("lng") is not None else p.get("longitude")
            try:
                lat = float(lat) if lat not in (None, "") else None
                lng = float(lng) if lng not in (None, "") else None
                if lat is not None and not (math.isfinite(lat) and -90.0 <= lat <= 90.0):
                    lat = None
                if lng is not None and not (math.isfinite(lng) and -180.0 <= lng <= 180.0):
                    lng = None
            except (TypeError, ValueError):
                lat, lng = None, None

            if not nama_usaha or not kota:
                rejected_records.append(
                    RejectedRecord(
                        reject_id=self._next_id("REJ", ts_tag),
                        run_id=run_id,
                        source_id=doc.source_id,
                        nama_usaha=nama_usaha or doc.source_id,
                        raw_reason="Nama usaha atau kabupaten/kota kosong",
                        failed_rule="MANDATORY_IDENTITY",
                        created_at=now,
                    )
                )
                continue

            doc_logs: list[UmkmEnrichmentLog] = []

            # Cross-source fuzzy enrichment from Satu Data secondary pool (indexed by city)
            if "Satu Data" not in doc.source_name:
                city_sec_candidates = self._secondary_by_city.get(kota.lower(), [])
                matched_sec, sec_score = find_best_geographic_match(
                    nama_usaha, kota, city_sec_candidates, threshold=self.fuzzy_threshold
                )
                if matched_sec:
                    sec_addr = str(matched_sec.get("alamat") or "").strip()
                    if not raw_alamat and sec_addr:
                        raw_alamat = sec_addr
                        doc_logs.append(
                            UmkmEnrichmentLog(
                                id_log=self._next_id("LOG", ts_tag),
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
                    elif raw_alamat and "kec" not in raw_alamat.lower() and "kecamatan" in sec_addr.lower():
                        old_addr = raw_alamat
                        kec_part = sec_addr.split(",")[0].strip()
                        raw_alamat = f"{raw_alamat}, {kec_part}"
                        doc_logs.append(
                            UmkmEnrichmentLog(
                                id_log=self._next_id("LOG", ts_tag),
                                id_umkm=doc.source_id,
                                nama_usaha=nama_usaha,
                                field_diperkaya="alamat_lengkap",
                                nilai_lama=old_addr,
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
                        doc_logs.append(
                            UmkmEnrichmentLog(
                                id_log=self._next_id("LOG", ts_tag),
                                id_umkm=doc.source_id,
                                nama_usaha=nama_usaha,
                                field_diperkaya="nomor_kontak",
                                nilai_lama="(kosong)",
                                nilai_baru=raw_phone,
                                sumber_pengaya="Satu Data Indonesia",
                                metode_matching=f"Fuzzy Token Sort ({sec_score:.2f})",
                                confidence_score=min(1.0, sec_score),
                                action_status="ENRICHED",
                                timestamp_enrichment=now,
                            )
                        )
                    if not raw_email and matched_sec.get("email"):
                        raw_email = str(matched_sec["email"])
                        doc_logs.append(
                            UmkmEnrichmentLog(
                                id_log=self._next_id("LOG", ts_tag),
                                id_umkm=doc.source_id,
                                nama_usaha=nama_usaha,
                                field_diperkaya="email",
                                nilai_lama="(kosong)",
                                nilai_baru=raw_email,
                                sumber_pengaya="Satu Data Indonesia",
                                metode_matching=f"Fuzzy Token Sort ({sec_score:.2f})",
                                confidence_score=min(1.0, sec_score),
                                action_status="ENRICHED",
                                timestamp_enrichment=now,
                            )
                        )
                    if lat is None and matched_sec.get("lat") is not None:
                        lat = matched_sec["lat"]
                        lng = matched_sec["lng"]
                        doc_logs.append(
                            UmkmEnrichmentLog(
                                id_log=self._next_id("LOG", ts_tag),
                                id_umkm=doc.source_id,
                                nama_usaha=nama_usaha,
                                field_diperkaya="latitude & longitude",
                                nilai_lama="null, null",
                                nilai_baru=f"{lat:.4f}, {lng:.4f}",
                                sumber_pengaya="Satu Data Indonesia",
                                metode_matching=f"Fuzzy Token Sort ({sec_score:.2f})",
                                confidence_score=min(1.0, sec_score),
                                action_status="ENRICHED",
                                timestamp_enrichment=now,
                            )
                        )

            # Check cross-source merge before E.164 rejection when secondary source omits telephone
            e164_phone, phone_ok = normalize_e164_indonesia(raw_phone)
            if (not phone_ok or not e164_phone) and not raw_phone:
                city_cands = city_index.get(kota.lower(), [])
                cand_hit, _ = find_best_geographic_match(
                    nama_usaha, kota, city_cands, threshold=0.72
                )
                if cand_hit and cand_hit["id_umkm"] != doc.source_id:
                    golden = clean_map.get(cand_hit["id_umkm"])
                    if golden and golden.nomor_kontak:
                        e164_phone = golden.nomor_kontak
                        phone_ok = True

            # ITU-T E.164 normalization gate
            if not phone_ok or not e164_phone:
                rejected_records.append(
                    RejectedRecord(
                        reject_id=self._next_id("REJ", ts_tag),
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
            norm_alamat = normalize_address(raw_alamat)
            if not norm_alamat:
                norm_alamat = f"Wilayah {kota}, {provinsi}"
                doc_logs.append(
                    UmkmEnrichmentLog(
                        id_log=self._next_id("LOG", ts_tag),
                        id_umkm=doc.source_id,
                        nama_usaha=nama_usaha,
                        field_diperkaya="alamat_lengkap",
                        nilai_lama="(kosong)",
                        nilai_baru=norm_alamat,
                        sumber_pengaya="Normalizer Wilayah",
                        metode_matching="Fallback Wilayah Kabupaten/Kota",
                        confidence_score=0.78,
                        action_status="ENRICHED",
                        timestamp_enrichment=now,
                    )
                )
            sektor = harmonize_sector(str(p.get("sektor") or p.get("kategori_sektor") or ""))
            email = raw_email or None

            # Nominatim spatial enrichment
            if lat is None or lng is None:
                geo = self.nominatim.geocode(norm_alamat, kota, provinsi)
                if geo:
                    lat, lng = geo
                    doc_logs.append(
                        UmkmEnrichmentLog(
                            id_log=self._next_id("LOG", ts_tag),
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

            # Deduplication check indexed by city (O(1) lookup)
            matched_existing: UmkmCleanRecord | None = clean_map.get(doc.source_id)
            match_score = 1.0
            if matched_existing is None:
                city_cands = city_index.get(kota.lower(), [])
                dedup_thresh = 0.72 if "Satu Data" in doc.source_name else 0.85
                cand_hit, match_score = find_best_geographic_match(
                    nama_usaha, kota, city_cands, threshold=dedup_thresh
                )
                if cand_hit:
                    matched_existing = clean_map.get(cand_hit["id_umkm"])

            if matched_existing is not None and matched_existing.id_umkm != doc.source_id:
                merged_count += 1
                for log in doc_logs:
                    log.id_umkm = matched_existing.id_umkm
                enrichment_logs.extend(doc_logs)

                enrichment_logs.append(
                    UmkmEnrichmentLog(
                        id_log=self._next_id("LOG", ts_tag),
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
                doc_logs.append(
                    UmkmEnrichmentLog(
                        id_log=self._next_id("LOG", ts_tag),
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

            enrichment_logs.extend(doc_logs)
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
            is_new = rec.id_umkm not in clean_map
            clean_map[rec.id_umkm] = rec
            clean_out[rec.id_umkm] = rec
            if is_new:
                city_index.setdefault(kota.lower(), []).append(
                    {"id_umkm": rec.id_umkm, "nama_usaha": rec.nama_usaha, "kota": rec.kabupaten_kota}
                )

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
