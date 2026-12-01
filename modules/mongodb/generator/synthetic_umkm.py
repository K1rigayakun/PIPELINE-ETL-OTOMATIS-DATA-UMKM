"""Synthetic UMKM dataset generator for KKI BI 2026 and SIDT-KUMKM prototypes.

Generates >= 40 realistic-structure synthetic records (plus intentional malformed records
for quarantine testing) without scraping or accessing restricted portals. All owner names
are fictitious and every record is explicitly tagged with data_origin="synthetic".
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from modules.mongodb.config import get_mongo_settings

SIDT_URL = "https://satudata.kemenkopukm.go.id/umkm/sidt-simulasi"
KKI_URL = "https://karyakreatifindonesia.co.id/katalog-simulasi"

_FICTITIOUS_OWNERS = [
    "Budi Santoso (Fiktif)",
    "Siti Rahma (Fiktif)",
    "Andi Pratama (Fiktif)",
    "Dewi Lestari (Fiktif)",
    "Rizky Maulana (Fiktif)",
    "Nurhaliza Putri (Fiktif)",
    "Hendra Wijaya (Fiktif)",
    "Maya Kartika (Fiktif)",
    "Fajar Nugroho (Fiktif)",
    "Indah Permata (Fiktif)",
]

_REGIONS = [
    ("Sumatera Utara", "Kota Medan", "Medan Baru", "Babura", 3.5678, 98.6543),
    ("Sumatera Utara", "Kota Medan", "Medan Polonia", "Madras Hulu", 3.5751, 98.6712),
    ("Sumatera Utara", "Kab. Deli Serdang", "Lubuk Pakam", "Petapahan", 3.5532, 98.8761),
    ("Sumatera Utara", "Kab. Toba", "Balige", "Lumban Dolok", 2.3338, 99.0642),
    ("Sumatera Utara", "Kab. Mandailing Natal", "Panyabungan", "Sipolu-polu", 0.8581, 99.5612),
    ("DKI Jakarta", "Kota Jakarta Pusat", "Menteng", "Gondangdia", -6.1865, 106.8341),
    ("Jawa Barat", "Kota Bandung", "Coblong", "Dago", -6.8851, 107.6137),
    ("DI Yogyakarta", "Kab. Bantul", "Kasihan", "Tirtonirmolo", -7.8352, 110.3481),
    ("Jawa Tengah", "Kota Surakarta", "Laweyan", "Sondakan", -7.5689, 110.7995),
    ("Sulawesi Selatan", "Kota Makassar", "Ujung Pandang", "Losari", -5.1432, 119.4071),
]

_KBLI_SECTORS = [
    ("C", "Industri Pengolahan", "Produksi makanan ringan dan olahan kopi"),
    ("G", "Perdagangan Besar dan Eceran", "Perdagangan kain tenun dan kerajinan"),
    ("I", "Penyediaan Akomodasi dan Makan Minum", "Usaha kuliner khas daerah"),
    ("M", "Aktivitas Profesional, Ilmiah dan Teknis", "Desain motif batik dan kriya"),
    ("S", "Aktivitas Jasa Lainnya", "Jasa jahit dan modifikasi busana tradisional"),
]

_SCALE_PP7 = [
    ("Mikro", "< Rp 2 Miliar"),
    ("Kecil", "Rp 2 Miliar - Rp 15 Miliar"),
    ("Menengah", "Rp 15 Miliar - Rp 50 Miliar"),
]

_SCALE_UU20 = [
    ("Mikro", "< Rp 300 Juta"),
    ("Kecil", "Rp 300 Juta - Rp 2,5 Miliar"),
    ("Menengah", "Rp 2,5 Miliar - Rp 50 Miliar"),
]

_KKI_CATEGORIES = ["Wastra", "Kriya", "Fashion", "Kuliner"]
_PHONE_VARIANTS = [
    "0812-3456-7890",
    "+62 813 9876 5432",
    "6281122334455",
    "085212345678",
    "(061) 4512345",
    "-",
    "",
    None,
]


def _make_scale_block(regime: str, idx: int) -> dict[str, str]:
    if regime == "PP 7/2021":
        klas, rng = _SCALE_PP7[idx % len(_SCALE_PP7)]
        return {
            "rezim_regulasi": "PP 7/2021",
            "basis_klasifikasi": "hasil_penjualan_tahunan",
            "klasifikasi": klas,
            "rentang_skala": rng,
        }
    klas, rng = _SCALE_UU20[idx % len(_SCALE_UU20)]
    return {
        "rezim_regulasi": "UU 20/2008",
        "basis_klasifikasi": "omzet_tahunan",
        "klasifikasi": klas,
        "rentang_skala": rng,
    }


def generate_sidt_records(
    base_time: datetime, source_name: str = "sidt_kumkm"
) -> list[dict[str, Any]]:
    """Generate 26 synthetic SIDT-KUMKM records (no phone/email/nominal revenue)."""
    business_names = [
        "UD. Tenun Ulos Sibolga Jaya",
        "CV Kopi Mandailing Toba",
        "Galeri Batik Deli Lestari",
        "Bika Ambon Sejahtera",
        "Keripik Balado Nusantara",
        "Songket Palembang Indah",
        "Kerajinan Rotan Medan Asri",
        "Sambal Andaliman Putra",
        "Anyaman Pandan Kasihan",
        "Kopi Gayo Panyabungan",
        "Tenun Ikat Balige Maju",
        "Kuliner Soto Medan Harmoni",
        "Kriya Kayu Surakarta",
        "Markisa Segar Berastagi",
        "Konveksi Bordir Menteng",
        "Tahu Sumedang Coblong",
        "Minyak Karo Tradisional",
        "Keramik Bantul Kreatif",
        "Kue Lapis Legit Polonia",
        "Sulam Tapis Lampung Jaya",
        "Peyek Teri Babura",
        "Batik Laweyan Klasik",
        "Kopi Toraja Losari",
        "Dodol Pulut Pakam",
    ]
    records: list[dict[str, Any]] = []
    for i, b_name in enumerate(business_names):
        prov, kab, kec, kel, lat, lng = _REGIONS[i % len(_REGIONS)]
        kbli_code, kbli_desc, main_act = _KBLI_SECTORS[i % len(_KBLI_SECTORS)]
        regime = "PP 7/2021" if i % 2 == 0 else "UU 20/2008"
        is_verified = i % 3 != 2
        reliability = "pl_kumkm_verified" if is_verified else "sidt_data_masuk"

        kec_val = "" if i in (4, 15) else kec
        act_val = None if i in (7, 19) else main_act
        coord_val = None if i == 11 else {"lat": round(lat + i * 0.001, 6), "lng": round(lng + i * 0.001, 6)}

        source_id = f"SIDT-{(i % 10) + 1:02d}-{1001 + i}"
        records.append(
            {
                "source_id": source_id,
                "source_name": source_name,
                "source_url": SIDT_URL,
                "source_format": "web_table_sim",
                "extracted_at": (base_time + timedelta(minutes=i)).isoformat(),
                "source_reliability": reliability,
                "data_origin": "synthetic",
                "raw_payload": {
                    "nama_usaha": b_name,
                    "nama_pelaku_usaha": _FICTITIOUS_OWNERS[i % len(_FICTITIOUS_OWNERS)],
                    "status_pendataan": "PL-KUMKM (Terverifikasi)" if is_verified else "Data Masuk",
                    "provinsi": prov,
                    "kabupaten_kota": kab,
                    "kecamatan": kec_val,
                    "kelurahan_desa": kel,
                    "alamat_usaha": f"Jl. Contoh Simulasi No. {10 + i}",
                    "koordinat_peta": coord_val,
                    "sektor_usaha": {
                        "kode_kbli_kategori": kbli_code,
                        "deskripsi_lapangan_usaha": kbli_desc,
                        "kegiatan_utama": act_val,
                    },
                    "skala_usaha": _make_scale_block(regime, i),
                },
            }
        )

    for v_idx, orig_idx in enumerate((5, 15)):
        base_rec = records[orig_idx]
        payload_copy = json.loads(json.dumps(base_rec["raw_payload"]))
        payload_copy["skala_usaha"] = {
            "rezim_regulasi": "PP 7/2021",
            "basis_klasifikasi": "hasil_penjualan_tahunan",
            "klasifikasi": "Menengah" if payload_copy["skala_usaha"]["klasifikasi"] == "Kecil" else "Kecil",
            "rentang_skala": "Rp 15 Miliar - Rp 50 Miliar"
            if payload_copy["skala_usaha"]["klasifikasi"] == "Kecil"
            else "Rp 2 Miliar - Rp 15 Miliar",
        }
        payload_copy["catatan_ekspor"] = "Perbedaan klasifikasi antara tabel web dan ekspor .xlsx (simulasi)"
        records.append(
            {
                "source_id": base_rec["source_id"],
                "source_name": source_name,
                "source_url": f"{SIDT_URL}/export.xlsx",
                "source_format": "xlsx_export_sim",
                "extracted_at": (base_time + timedelta(hours=2, minutes=v_idx)).isoformat(),
                "source_reliability": base_rec["source_reliability"],
                "data_origin": "synthetic",
                "raw_payload": payload_copy,
            }
        )

    return records


def generate_kki_records(
    base_time: datetime, source_name: str = "kki_bi_2026"
) -> list[dict[str, Any]]:
    """Generate 24 synthetic KKI BI 2026 curated catalog records (with edge cases)."""
    brands = [
        ("Tenun Ulos Sibolga Jaya", "Kota Medan", "Sumatera Utara"),
        ("Tenun Ulos Sibolga Jaya ", "Kota Medan", "Sumatera Utara"),
        ("Kopi Mandailing Toba", "Kab. Mandailing Natal", "Sumatera Utara"),
        ("Batik Deli Lestari", "Kota Medan", "Sumatera Utara"),
        ("Songket Berkah Atelier", "Kota Jakarta Pusat", "DKI Jakarta"),
        ("Kriya Bambu Dago", "Kota Bandung", "Jawa Barat"),
        ("Lurik Bantul Heritage", "Kab. Bantul", "DI Yogyakarta"),
        ("Batik Laweyan Klasik", "Kota Surakarta", "Jawa Tengah"),
        ("Markisa Harum Deli", "Kab. Deli Serdang", "Sumatera Utara"),
        ("Ulos Ragidup Balige", "Kab. Toba", "Sumatera Utara"),
        ("Kuliner Rendang Asri", "Kota Medan", "Sumatera Utara"),
        ("Modiste Kebaya Menteng", "Kota Jakarta Pusat", "DKI Jakarta"),
        ("Rotan Cantik Bandung", "Kota Bandung", "Jawa Barat"),
        ("Tenun Sutera Makassar", "Kota Makassar", "Sulawesi Selatan"),
        ("Kopi Arabika Toba", "Kab. Toba", "Sumatera Utara"),
        ("Kriya Kulit Kasihan", "Kab. Bantul", "DI Yogyakarta"),
        ("Kue Bolu Meranti Simulasi", "Kota Medan", "Sumatera Utara"),
        ("Busana Ecoprint Solo", "Kota Surakarta", "Jawa Tengah"),
        ("Aksesoris Perak Pakam", "Kab. Deli Serdang", "Sumatera Utara"),
        ("Teh Rempah Nusantara", "Kota Bandung", "Jawa Barat"),
        ("Selendang Sutra Pinisi", "Kota Makassar", "Sulawesi Selatan"),
        ("Sambal Teri Medan Prima", "Kota Medan", "Sumatera Utara"),
        ("Tas Pandan Pesisir", "Kota Jakarta Pusat", "DKI Jakarta"),
        ("Batik Tulis Nitik", "Kab. Bantul", "DI Yogyakarta"),
    ]
    records: list[dict[str, Any]] = []
    for i, (brand, kota, prov) in enumerate(brands):
        regime = "UU 20/2008" if i % 2 == 0 else "PP 7/2021"
        phone = _PHONE_VARIANTS[i % len(_PHONE_VARIANTS)]
        email = None if i % 4 == 3 else f"kontak.umkm{i + 1:02d}@contoh-fiktif.id"
        cat = _KKI_CATEGORIES[i % len(_KKI_CATEGORIES)]
        source_id = f"KKI-2026-{cat[:3].upper()}-{i + 1:03d}"

        records.append(
            {
                "source_id": source_id,
                "source_name": source_name,
                "source_url": f"{KKI_URL}/{source_id}",
                "source_format": "catalog_pdf_sim",
                "extracted_at": (base_time + timedelta(minutes=30 + i)).isoformat(),
                "source_reliability": "kki_curated_catalog",
                "data_origin": "synthetic",
                "raw_payload": {
                    "nama_brand": brand,
                    "nama_pemilik": _FICTITIOUS_OWNERS[(i + 3) % len(_FICTITIOUS_OWNERS)],
                    "kategori_kurasi": cat,
                    "kota_asal": kota,
                    "provinsi": prov,
                    "kontak_telepon": phone,
                    "email": email,
                    "produk_unggulan": [f"Produk {cat} Unggulan {i + 1}"],
                    "skala_usaha": _make_scale_block(regime, i + 1),
                    "catatan_kurasi": "Sampel katalog kurasi KKI 2026 (data sintetis)",
                },
            }
        )
    return records


def generate_malformed_records(
    base_time: datetime,
    sidt_source_name: str = "sidt_kumkm",
    kki_source_name: str = "kki_bi_2026",
) -> list[dict[str, Any]]:
    """Intentional malformed inputs to verify quarantine & error logging."""
    return [
        {
            "source_id": "",
            "source_name": sidt_source_name,
            "source_url": SIDT_URL,
            "source_format": "web_table_sim",
            "extracted_at": base_time.isoformat(),
            "source_reliability": "sidt_data_masuk",
            "data_origin": "synthetic",
            "raw_payload": {"nama_usaha": "Record Cacat Tanpa ID"},
        },
        {
            "source_id": "KKI-BAD-002",
            "source_name": kki_source_name,
            "source_url": KKI_URL,
            "source_format": "catalog_pdf_sim",
            "extracted_at": base_time.isoformat(),
            "source_reliability": "kki_curated_catalog",
            "data_origin": "synthetic",
            "raw_payload": "bukan-json-object",
        },
        {
            "source_id": "SIDT-BAD-003",
            "source_name": sidt_source_name,
            "source_url": SIDT_URL,
            "source_format": "web_table_sim",
            "extracted_at": "tanggal-tidak-valid",
            "source_reliability": "sidt_data_masuk",
            "data_origin": "synthetic",
            "raw_payload": {"nama_usaha": "Record Cacat Tanggal"},
        },
    ]


def write_synthetic_datasets(output_dir: Path | None = None) -> dict[str, Any]:
    """Generate and persist synthetic JSONL files per source plus quarantine test cases."""
    cfg = get_mongo_settings()
    target_dir = output_dir or cfg.synthetic_data_dir
    target_dir.mkdir(parents=True, exist_ok=True)

    base_time = datetime(2026, 12, 1, 8, 0, 0, tzinfo=timezone.utc)
    sidt_records = generate_sidt_records(base_time, source_name=cfg.source_name_sidt)
    kki_records = generate_kki_records(base_time, source_name=cfg.source_name_kki)
    bad_records = generate_malformed_records(
        base_time,
        sidt_source_name=cfg.source_name_sidt,
        kki_source_name=cfg.source_name_kki,
    )

    sidt_path = target_dir / "sidt_kumkm_synthetic.jsonl"
    kki_path = target_dir / "kki_bi_2026_synthetic.jsonl"

    sidt_all = sidt_records + [bad_records[0], bad_records[2]]
    kki_all = kki_records + [bad_records[1]]

    for path, rows in ((sidt_path, sidt_all), (kki_path, kki_all)):
        with path.open("w", encoding="utf-8") as fh:
            for row in rows:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")

    return {
        "output_dir": str(target_dir),
        "sidt_file": str(sidt_path),
        "sidt_total_rows": len(sidt_all),
        "sidt_valid_rows": len(sidt_records),
        "kki_file": str(kki_path),
        "kki_total_rows": len(kki_all),
        "kki_valid_rows": len(kki_records),
        "malformed_rows_included": len(bad_records),
        "total_valid_documents": len(sidt_records) + len(kki_records),
    }


if __name__ == "__main__":
    print(json.dumps(write_synthetic_datasets(), indent=2, ensure_ascii=False))
