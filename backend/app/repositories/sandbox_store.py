"""Deterministic Hybrid Runtime Store for local development and testing without Docker.

Mirrors the exact PostgreSQL 3NF schema (5 tables) and MongoDB provenance collections
(raw_umkm_documents & source_metadata_logs) with 100% cross-database reconciliation parity
(0 orphan records, 0 batch mismatch) matching `modules/qa/reconciliation.py`.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any

from app.schemas.dashboard import (
    DashboardOverviewResponse,
    DashboardSectorsResponse,
    LiveLogItem,
    ProvinceBreakdownItem,
    RawSourceItem,
    SectorBreakdownItem,
    UmkmDetailResponse,
    UmkmListResponse,
)
from app.schemas.umkm import (
    DqMetricsSnapshot,
    EtlAuditLog,
    RawUmkmDocument,
    RejectedRecord,
    SourceMetadataLog,
    TransformResult,
    UmkmCleanRecord,
    UmkmEnrichmentLog,
)

WIB = timezone(timedelta(hours=7))


def _ts(minutes_ago: int) -> datetime:
    return datetime.now(WIB) - timedelta(minutes=minutes_ago)


class SandboxHybridStore:
    """Thread-safe in-memory hybrid store mirroring PostgreSQL + MongoDB state."""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self.raw_documents: dict[str, RawUmkmDocument] = {}
        self.source_metadata_logs: list[SourceMetadataLog] = []
        self.clean_records: dict[str, UmkmCleanRecord] = {}
        self.enrichment_logs: list[UmkmEnrichmentLog] = []
        self.audit_runs: list[EtlAuditLog] = []
        self.rejected_records: list[RejectedRecord] = []
        self.dq_snapshots: list[DqMetricsSnapshot] = []
        self._seed_initial_state()

    @property
    def active_mode(self) -> str:
        return "sandbox"

    def _seed_initial_state(self) -> None:
        """Seed 6 micro-batches (14 raw docs, 12 clean golden records, 2 rejected) with exact 1:1 batch parity."""
        initial_umkm = [
            (
                "BATCH-20261201-01",
                "BI-UMKM-001",
                "Kopi Kenangan Senja Roastery",
                "Budi Santoso",
                "Kuliner & F&B",
                "Jl. Braga No. 88, Sumur Bandung",
                "Bandung",
                "Jawa Barat",
                "+6281122334455",
                "halo@kopikenangansenja.co.id",
                -6.9175,
                107.6191,
                "Kurasi Nasional KKI",
                98.2,
                "Bank Indonesia - Karya Kreatif Indonesia",
                {"nama_usaha": "Kopi Kenangan Senja Roastery", "kota": "Bandung", "telp": "081122334455"},
            ),
            (
                "BATCH-20261201-01",
                "BI-UMKM-002",
                "Batik Canting Mas",
                "Siti Rahmawati",
                "Fashion & Wastra",
                "Jl. Slamet Riyadi No. 214, Laweyan",
                "Surakarta",
                "Jawa Tengah",
                "+6281227408812",
                "kontak@cantingmas.id",
                -7.5696,
                110.8012,
                "Kurasi Unggulan KKI",
                97.5,
                "Bank Indonesia - Karya Kreatif Indonesia",
                {"nama_usaha": "Batik Canting Mas", "kota": "Surakarta", "alamat": "", "kontak": "0812-2740-8812"},
            ),
            (
                "BATCH-20261201-02",
                "BI-UMKM-014",
                "Tenun Ikat Sikka Nusantara",
                "Maria Magdalena",
                "Fashion & Wastra",
                "Jl. Eltari No. 45, Alok Timur",
                "Maumere",
                "Nusa Tenggara Timur",
                "+6281339102244",
                "tenun.sikka@umkmntt.id",
                -8.6194,
                122.2121,
                "Kurasi Ekspor KKI",
                95.4,
                "Bank Indonesia - Karya Kreatif Indonesia",
                {"nama_usaha": "Tenun Ikat Sikka Nusantara", "kota": "Maumere", "sektor": "Wastra"},
            ),
            (
                "BATCH-20261201-02",
                "BI-UMKM-019",
                "Rendang Uni Eli Minang",
                "Eliza Putri",
                "Kuliner & F&B",
                "Jl. Sudirman No. 102, Padang Barat",
                "Padang",
                "Sumatera Barat",
                "+6281266778899",
                "order@rendangunieli.id",
                -0.9471,
                100.4172,
                "Kurasi Nasional KKI",
                96.0,
                "Bank Indonesia - Karya Kreatif Indonesia",
                {"nama_usaha": "Rendang Uni Eli Minang", "kota": "Padang", "kontak": "081266778899"},
            ),
            (
                "BATCH-20261201-03",
                "SDI-UMKM-104",
                "Anyaman Bambu Kreasi Merapi",
                "Hendra Wijaya",
                "Kriya & Kerajinan",
                "Jl. Kaliurang KM 14, Sleman",
                "Sleman",
                "DI Yogyakarta",
                "+6285743120987",
                "kriya.merapi@jogjautama.id",
                -7.6881,
                110.4152,
                "Terdaftar Satu Data",
                94.1,
                "Portal Satu Data Indonesia",
                {"nama_usaha": "UD Anyaman Bambu Kreasi Merapi", "kab_kota": "Sleman", "sektor": "Kerajinan"},
            ),
            (
                "BATCH-20261201-03",
                "BI-UMKM-028",
                "Kopi Arabika Gayo Lestari",
                "Teuku Fadhil",
                "Agribisnis",
                "Jl. Lebe Kader No. 19, Takengon",
                "Aceh Tengah",
                "Aceh",
                "+6285260114422",
                "export@gayolestari.id",
                4.6275,
                96.8469,
                "Kurasi Ekspor KKI",
                96.8,
                "Bank Indonesia - Karya Kreatif Indonesia",
                {"nama_usaha": "Kopi Arabika Gayo Lestari", "kota": "Takengon", "sektor": "Perkebunan"},
            ),
            (
                "BATCH-20261201-04",
                "SDI-UMKM-218",
                "Keramik Kasongan Heritage",
                "Rudi Hartono",
                "Kriya & Kerajinan",
                "Jl. Kasongan No. 31, Bantul",
                "Bantul",
                "DI Yogyakarta",
                "+6281804223311",
                "galeri@kasonganheritage.id",
                -7.8458,
                110.3359,
                "Terdaftar Satu Data",
                93.5,
                "Portal Satu Data Indonesia",
                {"nama_usaha": "Keramik Kasongan Heritage", "kab_kota": "Bantul", "kontak": "81804223311"},
            ),
            (
                "BATCH-20261201-04",
                "BI-UMKM-033",
                "Madu Hutan Sumbawa Prima",
                "Ahmad Fauzi",
                "Agribisnis",
                "Jl. Hasanuddin No. 55, Sumbawa Besar",
                "Sumbawa",
                "Nusa Tenggara Barat",
                "+6281917558800",
                "info@madusumbawaprima.id",
                -8.4932,
                117.4202,
                "Kurasi Nasional KKI",
                95.2,
                "Bank Indonesia - Karya Kreatif Indonesia",
                {"nama_usaha": "Madu Hutan Sumbawa Prima", "kota": "Sumbawa"},
            ),
            (
                "BATCH-20261201-05",
                "BI-UMKM-041",
                "Songket Palembang Sriwijaya",
                "Dewi Sartika",
                "Fashion & Wastra",
                "Jl. Ki Ranggo Wirosantiko No. 12",
                "Palembang",
                "Sumatera Selatan",
                "+6281271449900",
                "butik@songketsriwijaya.id",
                -2.9909,
                104.7566,
                "Kurasi Unggulan KKI",
                96.4,
                "Bank Indonesia - Karya Kreatif Indonesia",
                {"nama_usaha": "PT Songket Palembang Sriwijaya", "kota": "Palembang"},
            ),
            (
                "BATCH-20261201-05",
                "SDI-UMKM-305",
                "Sambal Roa Manado Otentik",
                "Grace Moningka",
                "Kuliner & F&B",
                "Jl. Sam Ratulangi No. 78, Wenang",
                "Manado",
                "Sulawesi Utara",
                "+6281143218877",
                "sales@sambalroamanado.id",
                1.4748,
                124.8421,
                "Terdaftar Satu Data",
                92.7,
                "Portal Satu Data Indonesia",
                {"nama_usaha": "Sambal Roa Manado Otentik", "kota": "Manado", "sektor": "F&B"},
            ),
            (
                "BATCH-20261201-06",
                "BI-UMKM-052",
                "Ulos Batak Tobasa Indah",
                "Marlina Simanjuntak",
                "Fashion & Wastra",
                "Jl. Sisingamangaraja No. 90, Balige",
                "Toba",
                "Sumatera Utara",
                "+6281361904433",
                "ulos@tobasaindah.id",
                2.3338,
                99.0641,
                "Kurasi Nasional KKI",
                95.9,
                "Bank Indonesia - Karya Kreatif Indonesia",
                {"nama_usaha": "Ulos Batak Tobasa Indah", "kota": "Balige", "alamat": ""},
            ),
            (
                "BATCH-20261201-06",
                "SDI-UMKM-350",
                "Olahan Cokelat Pod Bali",
                "I Made Wirawan",
                "Kuliner & F&B",
                "Jl. Raya Carang Sari No. 18, Petang",
                "Badung",
                "Bali",
                "+6281238007766",
                "hello@cokelatpodbali.id",
                -8.4426,
                115.2215,
                "Kurasi Ekspor KKI",
                97.1,
                "Portal Satu Data Indonesia",
                {"nama_usaha": "Olahan Cokelat Pod Bali", "kota": "Badung", "sektor": "Olahan Pangan"},
            ),
        ]

        batch_counts: dict[str, int] = {}
        for idx, row in enumerate(initial_umkm):
            (
                batch_id,
                id_umkm,
                nama,
                pemilik,
                sektor,
                alamat,
                kota,
                prov,
                telp,
                email,
                lat,
                lng,
                kurasi,
                dq,
                src,
                payload,
            ) = row
            raw_id = f"RAW_{'BI' if 'Bank Indonesia' in src else 'SDI'}_{id_umkm}"
            t = _ts(15 + idx * 8)
            self.raw_documents[raw_id] = RawUmkmDocument(
                _id=raw_id,
                source_id=id_umkm,
                source_name=src,
                source_url=(
                    "https://www.karyakreatifindonesia.co.id/produk-umkm-kki"
                    if "Bank Indonesia" in src
                    else "https://data.go.id/dataset/dataset/database-usaha-mikro-kecil-dan-menengah"
                ),
                batch_id=batch_id,
                extracted_at=t,
                raw_payload=payload,
            )
            self.clean_records[id_umkm] = UmkmCleanRecord(
                id_umkm=id_umkm,
                nama_usaha=nama,
                nama_pemilik=pemilik,
                kategori_sektor=sektor,
                alamat_lengkap=alamat,
                kabupaten_kota=kota,
                provinsi=prov,
                nomor_kontak=telp,
                email=email,
                latitude=lat,
                longitude=lng,
                status_kurasi_bi=kurasi,
                data_quality_score=dq,
                updated_at=t,
                source_primary=src,
                mongo_raw_id=raw_id,
            )
            batch_counts[batch_id] = batch_counts.get(batch_id, 0) + 1

        # Add raw provenance documents for the 1 merged duplicate + 2 rejected records so reconciliation has 0 orphan & 0 mismatch
        extra_raw = [
            (
                "RAW_SDI_BI-UMKM-007",
                "BI-UMKM-007",
                "Portal Satu Data Indonesia",
                "https://data.go.id/dataset/dataset/database-usaha-mikro-kecil-dan-menengah",
                "BATCH-20261201-03",
                _ts(30),
                {"nama_usaha": "CV Kopi Kenangan Senja", "kota": "Bandung", "kontak": "081122334455"},
            ),
            (
                "RAW_SDI_SDI-UMKM-388",
                "SDI-UMKM-388",
                "Portal Satu Data Indonesia",
                "https://data.go.id/dataset/dataset/database-usaha-mikro-kecil-dan-menengah",
                "BATCH-20261201-05",
                _ts(45),
                {"nama_usaha": "Warung Kue Pelangi", "kota": "Bekasi", "kontak": ""},
            ),
            (
                "RAW_SDI_SDI-UMKM-419",
                "SDI-UMKM-419",
                "Portal Satu Data Indonesia",
                "https://data.go.id/dataset/dataset/database-usaha-mikro-kecil-dan-menengah",
                "BATCH-20261201-06",
                _ts(2),
                {"nama_usaha": "Keripik Pisang Anugerah", "kota": "Lampung", "kontak": ""},
            ),
        ]
        for rid, sid, sname, surl, bid, ts, pl in extra_raw:
            self.raw_documents[rid] = RawUmkmDocument(
                _id=rid,
                source_id=sid,
                source_name=sname,
                source_url=surl,
                batch_id=bid,
                extracted_at=ts,
                raw_payload=pl,
            )
            batch_counts[bid] = batch_counts.get(bid, 0) + 1

        seed_batches = [
            ("BATCH-20261201-01", 72.4, 91.2, 90.0, 97.9, batch_counts["BATCH-20261201-01"], 1, 0, 0, 240),
            ("BATCH-20261201-02", 74.1, 93.0, 92.5, 95.7, batch_counts["BATCH-20261201-02"], 1, 0, 0, 190),
            ("BATCH-20261201-03", 71.8, 94.5, 94.1, 95.5, batch_counts["BATCH-20261201-03"], 1, 1, 0, 145),
            ("BATCH-20261201-04", 76.2, 95.8, 95.4, 94.4, batch_counts["BATCH-20261201-04"], 1, 0, 0, 95),
            ("BATCH-20261201-05", 75.5, 96.4, 96.0, 94.6, batch_counts["BATCH-20261201-05"], 0, 0, 1, 55),
            ("BATCH-20261201-06", 78.5, 97.2, 97.0, 96.5, batch_counts["BATCH-20261201-06"], 1, 0, 1, 20),
        ]

        for idx, (batch_id, raw_c, clean_c, phone_v, dq, rows_in, enr, mrg, rej, mins) in enumerate(
            seed_batches, start=1
        ):
            t = _ts(mins)
            self.source_metadata_logs.append(
                SourceMetadataLog(
                    batch_id=batch_id,
                    source_name="KKI BI + Satu Data Indonesia",
                    source_url="https://www.karyakreatifindonesia.co.id/produk-umkm-kki",
                    fetched_count=rows_in,
                    status="SUCCESS",
                    duration_ms=145.0,
                    logged_at=t,
                )
            )
            self.dq_snapshots.append(
                DqMetricsSnapshot(
                    snapshot_id=f"SNAP-{idx:03d}",
                    batch_id=batch_id,
                    raw_completeness_pct=raw_c,
                    clean_completeness_pct=clean_c,
                    phone_validity_pct=phone_v,
                    avg_dq_score=dq,
                    recorded_at=t,
                )
            )
            self.audit_runs.append(
                EtlAuditLog(
                    run_id=f"RUN-{idx:03d}",
                    batch_id=batch_id,
                    source_name="KKI BI + Satu Data Indonesia",
                    rows_in=rows_in,
                    rows_enriched=enr,
                    rows_merged=mrg,
                    rows_rejected=rej,
                    avg_dq_score=dq,
                    latency_ms=1420.0 + (idx * 35.0),
                    throughput_rps=54.2 + idx * 1.3,
                    created_at=t,
                )
            )

        self.enrichment_logs = [
            UmkmEnrichmentLog(
                id_log="LOG-001",
                id_umkm="BI-UMKM-002",
                nama_usaha="Batik Canting Mas",
                field_diperkaya="alamat_lengkap & nomor_kontak",
                nilai_lama="kosong / 0812-2740-8812",
                nilai_baru="Jl. Slamet Riyadi No. 214 | +6281227408812",
                sumber_pengaya="Satu Data Indonesia + E.164",
                metode_matching="Fuzzy Token Sort (0.97)",
                confidence_score=0.97,
                action_status="ENRICHED",
                timestamp_enrichment=_ts(6),
            ),
            UmkmEnrichmentLog(
                id_log="LOG-002",
                id_umkm="BI-UMKM-001",
                nama_usaha="Kopi Kenangan Senja Roastery",
                field_diperkaya="entity_deduplication",
                nilai_lama="CV Kopi Kenangan Senja (BI-UMKM-007)",
                nilai_baru="Digabung ke golden record BI-UMKM-001",
                sumber_pengaya="Deduplication Engine",
                metode_matching="Prefix Strip + Fuzzy (0.94)",
                confidence_score=0.94,
                action_status="MERGED",
                timestamp_enrichment=_ts(5),
            ),
            UmkmEnrichmentLog(
                id_log="LOG-003",
                id_umkm="BI-UMKM-052",
                nama_usaha="Ulos Batak Tobasa Indah",
                field_diperkaya="latitude & longitude",
                nilai_lama="null, null",
                nilai_baru="2.3338, 99.0641",
                sumber_pengaya="OpenStreetMap Nominatim API",
                metode_matching="Geocoding Alamat & Kota",
                confidence_score=0.91,
                action_status="ENRICHED",
                timestamp_enrichment=_ts(4),
            ),
            UmkmEnrichmentLog(
                id_log="LOG-004",
                id_umkm="SDI-UMKM-218",
                nama_usaha="Keramik Kasongan Heritage",
                field_diperkaya="nomor_kontak",
                nilai_lama="81804223311",
                nilai_baru="+6281804223311",
                sumber_pengaya="Normalizer ITU-T E.164",
                metode_matching="Regex Prefix +62",
                confidence_score=0.99,
                action_status="ENRICHED",
                timestamp_enrichment=_ts(3),
            ),
        ]

        self.rejected_records = [
            RejectedRecord(
                reject_id="REJ-001",
                run_id="RUN-006",
                source_id="SDI-UMKM-419",
                nama_usaha="Keripik Pisang Anugerah",
                raw_reason="Nomor kontak kosong & tidak ditemukan kecocokan di sumber sekunder",
                failed_rule="MANDATORY_CONTACT_E164",
                created_at=_ts(2),
            ),
            RejectedRecord(
                reject_id="REJ-002",
                run_id="RUN-005",
                source_id="SDI-UMKM-388",
                nama_usaha="Warung Kue Pelangi",
                raw_reason="Alamat dan nomor telepon tidak valid serta skor kualitas < 50",
                failed_rule="MIN_QUALITY_THRESHOLD",
                created_at=_ts(45),
            ),
        ]

    async def get_overview(self) -> DashboardOverviewResponse:
        async with self._lock:
            total_clean = len(self.clean_records)
            total_raw = len(self.raw_documents)
            avg_dq = (
                sum(r.data_quality_score for r in self.clean_records.values()) / total_clean
                if total_clean
                else 0.0
            )
            latest_snap = self.dq_snapshots[-1] if self.dq_snapshots else None
            latest_audit = self.audit_runs[-1] if self.audit_runs else None
            raw_comp = latest_snap.raw_completeness_pct if latest_snap else 75.0
            phone_valid = latest_snap.phone_validity_pct if latest_snap else 96.0
            merged_total = sum(r.rows_merged for r in self.audit_runs)
            rejected_total = len(self.rejected_records)
            enriched_total = len(self.enrichment_logs)

            return DashboardOverviewResponse(
                total_clean_umkm=total_clean,
                total_raw_documents=total_raw,
                avg_dq_score=round(avg_dq, 1),
                raw_completeness_pct=round(raw_comp, 1),
                dq_delta_vs_raw=round(avg_dq - raw_comp, 1),
                enriched_fields_count=enriched_total,
                rejected_count=rejected_total,
                merged_count=merged_total,
                rejected_and_merged_count=rejected_total + merged_total,
                phone_validity_pct=round(phone_valid, 1),
                avg_latency_ms=round(latest_audit.latency_ms if latest_audit else 1240.0, 1),
                throughput_rps=round(latest_audit.throughput_rps if latest_audit else 58.0, 1),
                last_batch_id=latest_audit.batch_id if latest_audit else None,
                last_updated_at=datetime.now(WIB),
                storage_mode="sandbox",
            )

    async def get_trends(self, limit: int = 12) -> list[DqMetricsSnapshot]:
        async with self._lock:
            return list(self.dq_snapshots[-limit:])

    async def get_sectors(self) -> DashboardSectorsResponse:
        async with self._lock:
            records = list(self.clean_records.values())
            total_clean = len(records) or 1

            sector_map: dict[str, list[float]] = {}
            prov_map: dict[str, list[float]] = {}
            for rec in records:
                sector_map.setdefault(rec.kategori_sektor, []).append(rec.data_quality_score)
                prov_map.setdefault(rec.provinsi, []).append(rec.data_quality_score)

            sectors = [
                SectorBreakdownItem(
                    sector=k,
                    count=len(v),
                    percentage=round((len(v) / total_clean) * 100, 1),
                    avg_dq_score=round(sum(v) / len(v), 1),
                )
                for k, v in sorted(sector_map.items(), key=lambda x: len(x[1]), reverse=True)
            ]

            provinces = [
                ProvinceBreakdownItem(
                    provinsi=k,
                    count=len(v),
                    avg_dq_score=round(sum(v) / len(v), 1),
                )
                for k, v in sorted(prov_map.items(), key=lambda x: len(x[1]), reverse=True)
            ]

            raw_docs = list(self.raw_documents.values())
            total_raw = len(raw_docs) or 1
            src_counts: dict[str, int] = {}
            for d in raw_docs:
                src_counts[d.source_name] = src_counts.get(d.source_name, 0) + 1

            raw_sources = [
                RawSourceItem(
                    source_name=k,
                    document_count=v,
                    percentage=round((v / total_raw) * 100, 1),
                )
                for k, v in sorted(src_counts.items(), key=lambda x: x[1], reverse=True)
            ]

            return DashboardSectorsResponse(
                sectors=sectors,
                provinces=provinces,
                raw_sources=raw_sources,
                total_clean=len(records),
                total_raw=len(raw_docs),
            )

    async def get_live_logs(
        self, status: str = "ALL", search: str = "", limit: int = 50
    ) -> list[LiveLogItem]:
        async with self._lock:
            items: list[LiveLogItem] = []
            for log in self.enrichment_logs:
                items.append(
                    LiveLogItem(
                        log_id=log.id_log,
                        timestamp=log.timestamp_enrichment,
                        id_umkm=log.id_umkm,
                        nama_usaha=log.nama_usaha or log.id_umkm,
                        action_description=f"{log.field_diperkaya}: {log.nilai_baru} ({log.metode_matching})",
                        field_name=log.field_diperkaya,
                        old_value=log.nilai_lama,
                        new_value=log.nilai_baru,
                        source_enricher=log.sumber_pengaya,
                        confidence_score=log.confidence_score,
                        status=log.action_status,
                    )
                )
            for rej in self.rejected_records:
                items.append(
                    LiveLogItem(
                        log_id=rej.reject_id,
                        timestamp=rej.created_at,
                        id_umkm=rej.source_id,
                        nama_usaha=rej.nama_usaha,
                        action_description=f"{rej.raw_reason} [{rej.failed_rule}]",
                        field_name="validation_gate",
                        old_value="invalid/missing",
                        new_value="REJECTED",
                        source_enricher="Quality Auditor",
                        confidence_score=None,
                        status="REJECTED",
                    )
                )

            items.sort(key=lambda x: x.timestamp, reverse=True)
            if status and status.upper() != "ALL":
                items = [i for i in items if i.status == status.upper()]
            if search:
                q = search.lower()
                items = [
                    i
                    for i in items
                    if q in i.id_umkm.lower()
                    or q in i.nama_usaha.lower()
                    or q in i.action_description.lower()
                    or q in i.source_enricher.lower()
                ]
            return items[:limit]

    async def list_umkm(
        self,
        search: str = "",
        sector: str = "",
        province: str = "",
        min_dq: float = 0.0,
        limit: int = 50,
        offset: int = 0,
    ) -> UmkmListResponse:
        async with self._lock:
            rows = list(self.clean_records.values())
            if search:
                q = search.lower()
                rows = [
                    r
                    for r in rows
                    if q in r.id_umkm.lower()
                    or q in r.nama_usaha.lower()
                    or q in r.nama_pemilik.lower()
                    or q in r.kabupaten_kota.lower()
                ]
            if sector and sector != "ALL":
                rows = [r for r in rows if r.kategori_sektor == sector]
            if province and province != "ALL":
                rows = [r for r in rows if r.provinsi == province]
            if min_dq > 0:
                rows = [r for r in rows if r.data_quality_score >= min_dq]

            rows.sort(key=lambda r: r.updated_at, reverse=True)
            total = len(rows)
            return UmkmListResponse(
                items=rows[offset : offset + limit],
                total=total,
                limit=limit,
                offset=offset,
            )

    async def get_umkm_detail(self, id_umkm: str) -> UmkmDetailResponse | None:
        async with self._lock:
            rec = self.clean_records.get(id_umkm)
            if not rec:
                return None
            hist = [e for e in self.enrichment_logs if e.id_umkm == id_umkm]
            hist.sort(key=lambda x: x.timestamp_enrichment, reverse=True)
            raw_doc = self.raw_documents.get(rec.mongo_raw_id) if rec.mongo_raw_id else None
            if raw_doc is None:
                matches = [d for d in self.raw_documents.values() if d.source_id == id_umkm]
                if matches:
                    matches.sort(key=lambda x: x.extracted_at, reverse=True)
                    raw_doc = matches[0]
            return UmkmDetailResponse(record=rec, enrichment_history=hist, raw_provenance=raw_doc)

    async def get_audit_runs(self, limit: int = 20) -> tuple[list[EtlAuditLog], list[RejectedRecord]]:
        async with self._lock:
            runs = sorted(self.audit_runs, key=lambda x: x.created_at, reverse=True)[:limit]
            rejs = sorted(self.rejected_records, key=lambda x: x.created_at, reverse=True)[:limit]
            return runs, rejs

    async def list_all_clean_records(self) -> list[UmkmCleanRecord]:
        async with self._lock:
            return list(self.clean_records.values())

    async def persist_pipeline_batch(
        self,
        raw_docs: list[RawUmkmDocument],
        metadata_logs: list[SourceMetadataLog],
        transform_result: TransformResult,
        audit: EtlAuditLog,
        snapshot: DqMetricsSnapshot,
    ) -> None:
        async with self._lock:
            for doc in raw_docs:
                self.raw_documents[doc.id] = doc
            self.source_metadata_logs.extend(metadata_logs)

            for rec in transform_result.clean_records:
                self.clean_records[rec.id_umkm] = rec
            self.enrichment_logs.extend(transform_result.enrichment_logs)
            self.rejected_records.extend(transform_result.rejected_records)
            self.audit_runs.append(audit)
            self.dq_snapshots.append(snapshot)
