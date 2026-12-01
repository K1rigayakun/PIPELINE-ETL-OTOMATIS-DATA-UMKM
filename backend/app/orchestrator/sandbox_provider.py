"""Default Sandbox Extractor & Transform Provider for Michael's ETL Orchestrator.

Allows Michael's ETL Pipeline Orchestrator, FastAPI API, and Real-Time Dashboard to execute
end-to-end micro-batch demonstrations while Fikri's production scrapers & rapidfuzz module
are developed in `modules/streaming/`.
"""

from __future__ import annotations

import itertools
import re
from datetime import datetime, timedelta, timezone
from difflib import SequenceMatcher
from typing import Any

from app.schemas.umkm import (
    RawUmkmDocument,
    RejectedRecord,
    SourceMetadataLog,
    TransformResult,
    UmkmCleanRecord,
    UmkmEnrichmentLog,
)

WIB = timezone(timedelta(hours=7))

_SANDBOX_STREAM_POOL: list[dict[str, Any]] = [
    {
        "source_id": "BI-UMKM-101",
        "source_name": "Bank Indonesia - Karya Kreatif Indonesia",
        "source_url": "https://www.karyakreatifindonesia.co.id/produk-umkm-kki",
        "nama_usaha": "Keripik Tempe Sanan Putra",
        "pemilik": "Agus Prasetyo",
        "sektor": "F&B",
        "alamat": "",
        "kota": "Malang",
        "provinsi": "Jawa Timur",
        "kontak": "0812-3344-5566",
        "email": "tempemalangsanan@umkm.id",
        "kurasi": "Kurasi Nasional KKI",
        "enrich_alamat": "Jl. Sanan No. 42, Blimbing",
        "lat": -7.9547,
        "lng": 112.6462,
    },
    {
        "source_id": "BI-UMKM-102",
        "source_name": "Bank Indonesia - Karya Kreatif Indonesia",
        "source_url": "https://www.karyakreatifindonesia.co.id/produk-umkm-kki",
        "nama_usaha": "Tenun Lurik Prasojo Klaten",
        "pemilik": "Sri Lestari",
        "sektor": "Wastra",
        "alamat": "Jl. Pedan Raya No. 11",
        "kota": "Klaten",
        "provinsi": "Jawa Tengah",
        "kontak": "85640112233",
        "email": "lurikprasojo@klaten.id",
        "kurasi": "Kurasi Unggulan KKI",
        "lat": None,
        "lng": None,
        "nominatim_lat": -7.7056,
        "nominatim_lng": 110.7138,
    },
    {
        "source_id": "SDI-UMKM-501",
        "source_name": "Portal Satu Data Indonesia",
        "source_url": "https://data.go.id/dataset/dataset/database-usaha-mikro-kecil-dan-menengah",
        "nama_usaha": "CV Batik Canting Mas",
        "pemilik": "Siti Rahmawati",
        "sektor": "Fashion & Wastra",
        "alamat": "Jl. Slamet Riyadi No. 214, Laweyan",
        "kota": "Surakarta",
        "provinsi": "Jawa Tengah",
        "kontak": "+6281227408812",
        "email": "kontak@cantingmas.id",
        "kurasi": "Terdaftar Satu Data",
        "lat": -7.5696,
        "lng": 110.8012,
    },
    {
        "source_id": "SDI-UMKM-502",
        "source_name": "Portal Satu Data Indonesia",
        "source_url": "https://data.go.id/dataset/dataset/database-usaha-mikro-kecil-dan-menengah",
        "nama_usaha": "Gula Aren Organik Lebak",
        "pemilik": "Ujang Suryana",
        "sektor": "Perkebunan",
        "alamat": "Kp. Cisimet No. 8, Leuwidamar",
        "kota": "Lebak",
        "provinsi": "Banten",
        "kontak": "0852-1900-4411",
        "email": "",
        "kurasi": "Terdaftar Satu Data",
        "lat": -6.5824,
        "lng": 106.1977,
    },
    {
        "source_id": "SDI-UMKM-503",
        "source_name": "Portal Satu Data Indonesia",
        "source_url": "https://data.go.id/dataset/dataset/database-usaha-mikro-kecil-dan-menengah",
        "nama_usaha": "Kerajinan Rotan Cirebon Maju",
        "pemilik": "Dedi Kurniawan",
        "sektor": "Kerajinan",
        "alamat": "",
        "kota": "Cirebon",
        "provinsi": "Jawa Barat",
        "kontak": "",
        "email": "",
        "kurasi": "Terdaftar Satu Data",
        "reject_reason": "Nomor kontak & alamat kosong serta tidak ditemukan kecocokan di sumber sekunder",
    },
    {
        "source_id": "BI-UMKM-103",
        "source_name": "Bank Indonesia - Karya Kreatif Indonesia",
        "source_url": "https://www.karyakreatifindonesia.co.id/produk-umkm-kki",
        "nama_usaha": "Kopi Toraja Sapan Mandiri",
        "pemilik": "Yohanis Rante",
        "sektor": "Agribisnis",
        "alamat": "Jl. Poros Rantepao No. 34",
        "kota": "Toraja Utara",
        "provinsi": "Sulawesi Selatan",
        "kontak": "+62 813-4200-7788",
        "email": "kopi@torajasapan.id",
        "kurasi": "Kurasi Ekspor KKI",
        "lat": -2.9712,
        "lng": 119.9001,
    },
    {
        "source_id": "BI-UMKM-104",
        "source_name": "Bank Indonesia - Karya Kreatif Indonesia",
        "source_url": "https://www.karyakreatifindonesia.co.id/produk-umkm-kki",
        "nama_usaha": "Pempek Cek Ina Palembang",
        "pemilik": "Ina Marlina",
        "sektor": "Olahan Pangan",
        "alamat": "Jl. Merdeka No. 17, Ilir Barat",
        "kota": "Palembang",
        "provinsi": "Sumatera Selatan",
        "kontak": "081373112200",
        "email": "order@pempekcekina.id",
        "kurasi": "Kurasi Nasional KKI",
        "lat": -2.9896,
        "lng": 104.7481,
    },
    {
        "source_id": "SDI-UMKM-504",
        "source_name": "Portal Satu Data Indonesia",
        "source_url": "https://data.go.id/dataset/dataset/database-usaha-mikro-kecil-dan-menengah",
        "nama_usaha": "Gerabah Banyumulek Lombok",
        "pemilik": "Lalu Suparman",
        "sektor": "Kriya & Kerajinan",
        "alamat": "Jl. Wisata Gerabah No. 5, Kediri",
        "kota": "Lombok Barat",
        "provinsi": "Nusa Tenggara Barat",
        "kontak": "0878-6500-9911",
        "email": "gerabah@banyumulek.id",
        "kurasi": "Terdaftar Satu Data",
        "lat": None,
        "lng": None,
        "nominatim_lat": -8.6458,
        "nominatim_lng": 116.1228,
    },
]

_SECTOR_HARMONIZATION = {
    "f&b": "Kuliner & F&B",
    "kuliner": "Kuliner & F&B",
    "olahan pangan": "Kuliner & F&B",
    "wastra": "Fashion & Wastra",
    "fashion": "Fashion & Wastra",
    "kerajinan": "Kriya & Kerajinan",
    "kriya": "Kriya & Kerajinan",
    "perkebunan": "Agribisnis",
    "pertanian": "Agribisnis",
}


def _strip_legal_prefix(name: str) -> str:
    return re.sub(r"^(cv|pt|ud|pd)\s+", "", name.strip(), flags=re.IGNORECASE).strip().lower()


def _normalize_e164_id(raw_phone: str) -> tuple[str | None, bool]:
    digits = re.sub(r"\D", "", raw_phone or "")
    if not digits:
        return None, False
    if digits.startswith("62"):
        normalized = f"+{digits}"
    elif digits.startswith("0"):
        normalized = f"+62{digits[1:]}"
    elif digits.startswith("8"):
        normalized = f"+62{digits}"
    else:
        return None, False
    return normalized, len(normalized) >= 11


def _harmonize_sector(raw_sector: str) -> str:
    key = (raw_sector or "").strip().lower()
    return _SECTOR_HARMONIZATION.get(key, raw_sector or "Lainnya")


class SandboxPipelineProvider:
    """Implements both ExtractorPort and TransformPort for Michael's orchestrator sandbox."""

    def __init__(self) -> None:
        self._cycle = itertools.cycle(_SANDBOX_STREAM_POOL)
        self._seq = 100

    async def extract_batch(
        self, batch_id: str, batch_size: int = 6, source_mode: str = "mixed"
    ) -> tuple[list[RawUmkmDocument], list[SourceMetadataLog]]:
        now = datetime.now(WIB)
        docs: list[RawUmkmDocument] = []
        source_counts: dict[tuple[str, str], int] = {}

        attempts = 0
        while len(docs) < batch_size and attempts < batch_size * 3:
            attempts += 1
            sample = dict(next(self._cycle))
            if source_mode == "kki_bi" and "Bank Indonesia" not in sample["source_name"]:
                continue
            if source_mode == "satu_data" and "Satu Data" not in sample["source_name"]:
                continue

            src_tag = "BI" if "Bank Indonesia" in sample["source_name"] else "SDI"
            doc_id = f"RAW_{src_tag}_{sample['source_id']}"
            payload = {k: v for k, v in sample.items() if k not in ("source_id", "source_name", "source_url")}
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

        meta_logs = [
            SourceMetadataLog(
                batch_id=batch_id,
                source_name=sname,
                source_url=surl,
                fetched_count=cnt,
                status="SUCCESS",
                duration_ms=145.0,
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
        clean_records: list[UmkmCleanRecord] = []
        enrichment_logs: list[UmkmEnrichmentLog] = []
        rejected_records: list[RejectedRecord] = []
        merged_count = 0

        existing_by_norm = {
            (_strip_legal_prefix(r.nama_usaha), r.kabupaten_kota.lower()): r for r in existing_clean
        }

        raw_field_scores: list[float] = []
        clean_field_scores: list[float] = []
        valid_phones = 0

        for doc in raw_docs:
            p = doc.raw_payload
            raw_fields = [p.get("nama_usaha"), p.get("pemilik"), p.get("alamat"), p.get("kontak"), p.get("email"), p.get("lat")]
            raw_comp = (sum(1 for f in raw_fields if f not in (None, "")) / len(raw_fields)) * 100
            raw_field_scores.append(raw_comp)

            raw_phone = str(p.get("kontak") or "")
            e164_phone, phone_ok = _normalize_e164_id(raw_phone)

            if p.get("reject_reason") or not phone_ok:
                self._seq += 1
                rejected_records.append(
                    RejectedRecord(
                        reject_id=f"REJ-{self._seq}",
                        run_id=run_id,
                        source_id=doc.source_id,
                        nama_usaha=str(p.get("nama_usaha") or doc.source_id),
                        raw_reason=str(p.get("reject_reason") or "Nomor kontak tidak valid/kosong"),
                        failed_rule="MANDATORY_CONTACT_E164",
                        created_at=now,
                    )
                )
                continue

            valid_phones += 1
            nama_usaha = str(p.get("nama_usaha") or "")
            kota = str(p.get("kota") or "")
            norm_key = (_strip_legal_prefix(nama_usaha), kota.lower())

            # Deduplication / fuzzy merge check against existing golden records
            matched_existing: UmkmCleanRecord | None = existing_by_norm.get(norm_key)
            if not matched_existing:
                for (ex_name, ex_city), ex_rec in existing_by_norm.items():
                    if ex_city == kota.lower():
                        sim = SequenceMatcher(None, _strip_legal_prefix(nama_usaha), ex_name).ratio()
                        if sim >= 0.82:
                            matched_existing = ex_rec
                            break

            alamat = str(p.get("alamat") or "")
            if not alamat and p.get("enrich_alamat"):
                alamat = str(p["enrich_alamat"])
                self._seq += 1
                enrichment_logs.append(
                    UmkmEnrichmentLog(
                        id_log=f"LOG-{self._seq}",
                        id_umkm=matched_existing.id_umkm if matched_existing else doc.source_id,
                        nama_usaha=nama_usaha,
                        field_diperkaya="alamat_lengkap",
                        nilai_lama="(kosong)",
                        nilai_baru=alamat,
                        sumber_pengaya="Satu Data Indonesia",
                        metode_matching="Fuzzy Match (0.93)",
                        confidence_score=0.93,
                        action_status="ENRICHED",
                        timestamp_enrichment=now,
                    )
                )

            if e164_phone and raw_phone != e164_phone:
                self._seq += 1
                enrichment_logs.append(
                    UmkmEnrichmentLog(
                        id_log=f"LOG-{self._seq}",
                        id_umkm=matched_existing.id_umkm if matched_existing else doc.source_id,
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

            lat = p.get("lat")
            lng = p.get("lng")
            if (lat is None or lng is None) and p.get("nominatim_lat") is not None:
                lat = p["nominatim_lat"]
                lng = p["nominatim_lng"]
                self._seq += 1
                enrichment_logs.append(
                    UmkmEnrichmentLog(
                        id_log=f"LOG-{self._seq}",
                        id_umkm=matched_existing.id_umkm if matched_existing else doc.source_id,
                        nama_usaha=nama_usaha,
                        field_diperkaya="latitude & longitude",
                        nilai_lama="null, null",
                        nilai_baru=f"{lat}, {lng}",
                        sumber_pengaya="OpenStreetMap Nominatim API",
                        metode_matching="Geocoding Alamat & Kota",
                        confidence_score=0.91,
                        action_status="ENRICHED",
                        timestamp_enrichment=now,
                    )
                )

            if matched_existing:
                merged_count += 1
                self._seq += 1
                enrichment_logs.append(
                    UmkmEnrichmentLog(
                        id_log=f"LOG-{self._seq}",
                        id_umkm=matched_existing.id_umkm,
                        nama_usaha=matched_existing.nama_usaha,
                        field_diperkaya="entity_deduplication",
                        nilai_lama=f"{nama_usaha} ({doc.source_id})",
                        nilai_baru=f"Digabung ke golden record {matched_existing.id_umkm}",
                        sumber_pengaya="Deduplication Engine",
                        metode_matching="Prefix Strip + Fuzzy (>= 0.82)",
                        confidence_score=0.96,
                        action_status="MERGED",
                        timestamp_enrichment=now,
                    )
                )
                updated = matched_existing.model_copy(
                    update={
                        "alamat_lengkap": matched_existing.alamat_lengkap or alamat,
                        "nomor_kontak": matched_existing.nomor_kontak or e164_phone,
                        "latitude": matched_existing.latitude if matched_existing.latitude is not None else lat,
                        "longitude": matched_existing.longitude if matched_existing.longitude is not None else lng,
                        "updated_at": now,
                    }
                )
                clean_records.append(updated)
                clean_field_scores.append(updated.data_quality_score)
                continue

            sektor = _harmonize_sector(str(p.get("sektor") or ""))
            email = str(p.get("email") or "") or None
            completeness_items = [nama_usaha, p.get("pemilik"), alamat, e164_phone, email, lat]
            clean_comp = (sum(1 for item in completeness_items if item not in (None, "")) / len(completeness_items)) * 100
            dq_score = round(min(99.2, (clean_comp * 0.65) + (35.0 if phone_ok else 10.0)), 1)
            clean_field_scores.append(clean_comp)

            rec = UmkmCleanRecord(
                id_umkm=doc.source_id,
                nama_usaha=nama_usaha,
                nama_pemilik=str(p.get("pemilik") or "Pengelola UMKM"),
                kategori_sektor=sektor,
                alamat_lengkap=alamat or f"Wilayah {kota}",
                kabupaten_kota=kota,
                provinsi=str(p.get("provinsi") or "Indonesia"),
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
            clean_records.append(rec)
            existing_by_norm[norm_key] = rec

        avg_raw = round(sum(raw_field_scores) / len(raw_field_scores), 1) if raw_field_scores else 0.0
        avg_clean = round(sum(clean_field_scores) / len(clean_field_scores), 1) if clean_field_scores else 0.0
        avg_dq = (
            round(sum(r.data_quality_score for r in clean_records) / len(clean_records), 1)
            if clean_records
            else 0.0
        )
        phone_pct = round((valid_phones / len(raw_docs)) * 100, 1) if raw_docs else 100.0

        return TransformResult(
            clean_records=clean_records,
            enrichment_logs=enrichment_logs,
            rejected_records=rejected_records,
            merged_count=merged_count,
            raw_completeness_pct=avg_raw,
            clean_completeness_pct=avg_clean,
            phone_validity_pct=phone_pct,
            avg_dq_score=avg_dq,
        )
