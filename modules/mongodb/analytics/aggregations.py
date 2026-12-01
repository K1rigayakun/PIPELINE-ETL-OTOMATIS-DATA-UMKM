"""MongoDB Aggregation Pipelines for raw UMKM data lake observability & profiling."""

from __future__ import annotations

import json
from typing import Any

from pymongo.database import Database

from modules.mongodb.config import MongoSettings, get_mongo_settings
from modules.mongodb.db.mongo_client import create_mongo_client, get_database


def pipeline_count_per_source_per_batch() -> list[dict[str, Any]]:
    """1. Hitung jumlah dokumen per batch, per source_name, dan source_reliability."""
    return [
        {
            "$group": {
                "_id": {
                    "batch_id": "$batch_id",
                    "source_name": "$source_name",
                    "source_reliability": "$source_reliability",
                },
                "total_documents": {"$sum": 1},
                "valid_envelope_count": {
                    "$sum": {"$cond": [{"$eq": ["$ingest_status", "valid"]}, 1, 0]}
                },
                "partial_envelope_count": {
                    "$sum": {"$cond": [{"$eq": ["$ingest_status", "partial"]}, 1, 0]}
                },
            }
        },
        {
            "$project": {
                "_id": 0,
                "batch_id": "$_id.batch_id",
                "source_name": "$_id.source_name",
                "source_reliability": "$_id.source_reliability",
                "total_documents": 1,
                "valid_envelope_count": 1,
                "partial_envelope_count": 1,
            }
        },
        {"$sort": {"source_name": 1, "batch_id": 1}},
    ]


def _present_expr(field_expr: Any) -> dict[str, Any]:
    return {
        "$cond": [
            {
                "$and": [
                    {"$ne": [field_expr, None]},
                    {"$ne": [field_expr, ""]},
                    {"$ne": [field_expr, "-"]},
                ]
            },
            1,
            0,
        ]
    }


def pipeline_field_completeness() -> list[dict[str, Any]]:
    """2. Hitung tingkat kelengkapan (completeness rate) per field di raw_payload per sumber."""
    return [
        {
            "$project": {
                "source_name": 1,
                "nama_usaha": {"$ifNull": ["$raw_payload.nama_usaha", "$raw_payload.nama_brand"]},
                "nama_pelaku": {
                    "$ifNull": ["$raw_payload.nama_pelaku_usaha", "$raw_payload.nama_pemilik"]
                },
                "provinsi": "$raw_payload.provinsi",
                "kab_kota": {"$ifNull": ["$raw_payload.kabupaten_kota", "$raw_payload.kota_asal"]},
                "kecamatan": "$raw_payload.kecamatan",
                "koordinat_peta": "$raw_payload.koordinat_peta",
                "kontak_telepon": "$raw_payload.kontak_telepon",
                "email": "$raw_payload.email",
                "kegiatan_utama": "$raw_payload.sektor_usaha.kegiatan_utama",
                "skala_usaha": "$raw_payload.skala_usaha.klasifikasi",
            }
        },
        {
            "$group": {
                "_id": "$source_name",
                "total_docs": {"$sum": 1},
                "nama_usaha_filled": {"$sum": _present_expr("$nama_usaha")},
                "nama_pelaku_filled": {"$sum": _present_expr("$nama_pelaku")},
                "provinsi_filled": {"$sum": _present_expr("$provinsi")},
                "kab_kota_filled": {"$sum": _present_expr("$kab_kota")},
                "kecamatan_filled": {"$sum": _present_expr("$kecamatan")},
                "koordinat_filled": {"$sum": _present_expr("$koordinat_peta")},
                "telepon_filled": {"$sum": _present_expr("$kontak_telepon")},
                "email_filled": {"$sum": _present_expr("$email")},
                "kegiatan_utama_filled": {"$sum": _present_expr("$kegiatan_utama")},
                "skala_usaha_filled": {"$sum": _present_expr("$skala_usaha")},
            }
        },
        {
            "$project": {
                "_id": 0,
                "source_name": "$_id",
                "total_docs": 1,
                "completeness_pct": {
                    "nama_usaha": {"$round": [{"$multiply": [{"$divide": ["$nama_usaha_filled", "$total_docs"]}, 100]}, 2]},
                    "nama_pelaku": {"$round": [{"$multiply": [{"$divide": ["$nama_pelaku_filled", "$total_docs"]}, 100]}, 2]},
                    "provinsi": {"$round": [{"$multiply": [{"$divide": ["$provinsi_filled", "$total_docs"]}, 100]}, 2]},
                    "kab_kota": {"$round": [{"$multiply": [{"$divide": ["$kab_kota_filled", "$total_docs"]}, 100]}, 2]},
                    "kecamatan": {"$round": [{"$multiply": [{"$divide": ["$kecamatan_filled", "$total_docs"]}, 100]}, 2]},
                    "koordinat_peta": {"$round": [{"$multiply": [{"$divide": ["$koordinat_filled", "$total_docs"]}, 100]}, 2]},
                    "kontak_telepon": {"$round": [{"$multiply": [{"$divide": ["$telepon_filled", "$total_docs"]}, 100]}, 2]},
                    "email": {"$round": [{"$multiply": [{"$divide": ["$email_filled", "$total_docs"]}, 100]}, 2]},
                    "kegiatan_utama": {"$round": [{"$multiply": [{"$divide": ["$kegiatan_utama_filled", "$total_docs"]}, 100]}, 2]},
                    "skala_usaha": {"$round": [{"$multiply": [{"$divide": ["$skala_usaha_filled", "$total_docs"]}, 100]}, 2]},
                },
            }
        },
        {"$sort": {"source_name": 1}},
    ]


def pipeline_distribution_by_region() -> list[dict[str, Any]]:
    """3. Sebaran UMKM per provinsi & kabupaten/kota dari raw_payload.

    Memisahkan dua metrik secara eksplisit agar tidak membingungkan:
    - total_snapshots: jumlah seluruh dokumen snapshot (termasuk multi-versi entitas yang sama).
    - total_unique_entities: jumlah entitas UMKM unik berdasarkan entity_key yang berbeda.
    """
    return [
        {
            "$project": {
                "entity_key": {"$ifNull": ["$entity_key", {"$concat": ["$source_name", ":", "$source_id"]}]},
                "source_name": 1,
                "provinsi": {"$ifNull": ["$raw_payload.provinsi", "TIDAK_DIKETAHUI"]},
                "kab_kota": {
                    "$ifNull": [
                        "$raw_payload.kabupaten_kota",
                        {"$ifNull": ["$raw_payload.kota_asal", "TIDAK_DIKETAHUI"]},
                    ]
                },
            }
        },
        {
            "$group": {
                "_id": {"provinsi": "$provinsi", "kab_kota": "$kab_kota"},
                "total_snapshots": {"$sum": 1},
                "unique_entities": {"$addToSet": "$entity_key"},
                "sources": {"$addToSet": "$source_name"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "provinsi": "$_id.provinsi",
                "kab_kota": "$_id.kab_kota",
                "total_snapshots": 1,
                "total_unique_entities": {"$size": "$unique_entities"},
                "sources": 1,
            }
        },
        {"$sort": {"total_unique_entities": -1, "total_snapshots": -1, "provinsi": 1, "kab_kota": 1}},
    ]


def pipeline_duplicate_candidates() -> list[dict[str, Any]]:
    """4. Deteksi kandidat duplikat antar-entitas berdasarkan nama ternormalisasi + kota.

    CATATAN PENTING:
    - Pipeline ini HANYA mendeteksi kandidat duplikat (non-destruktif) dan TIDAK melakukan
      penggabungan/merge dokumen secara otomatis; keputusan final ada di layer transformasi.
    - Pemfilteran memakai distinct_entity_count > 1 (jumlah entity_key unik), bukan
      total snapshot, sehingga beberapa versi dari satu UMKM yang sama tidak menghasilkan false positive.
    - Record dengan nama usaha kosong atau null diabaikan agar tidak membentuk grup palsu.
    """
    return [
        {
            "$project": {
                "_id": 1,
                "entity_key": {"$ifNull": ["$entity_key", {"$concat": ["$source_name", ":", "$source_id"]}]},
                "source_name": 1,
                "source_id": 1,
                "raw_name": {"$ifNull": ["$raw_payload.nama_usaha", "$raw_payload.nama_brand"]},
                "city": {
                    "$toLower": {
                        "$trim": {
                            "input": {
                                "$ifNull": [
                                    "$raw_payload.kabupaten_kota",
                                    {"$ifNull": ["$raw_payload.kota_asal", ""]},
                                ]
                            }
                        }
                    }
                },
            }
        },
        {
            "$addFields": {
                "normalized_name": {
                    "$trim": {
                        "input": {
                            "$regexReplace": {
                                "input": {"$toLower": {"$trim": {"input": {"$ifNull": ["$raw_name", ""]}}}},
                                "regex": "^(ud\\.?|cv\\.?|pt\\.?|galeri)\\s+",
                                "replacement": "",
                            }
                        }
                    }
                }
            }
        },
        {"$match": {"normalized_name": {"$ne": ""}}},
        {
            "$group": {
                "_id": {"normalized_name": "$normalized_name", "city": "$city"},
                "total_snapshots": {"$sum": 1},
                "distinct_entities": {"$addToSet": "$entity_key"},
                "candidates": {
                    "$push": {
                        "mongo_id": "$_id",
                        "entity_key": "$entity_key",
                        "source_name": "$source_name",
                        "raw_name": "$raw_name",
                    }
                },
            }
        },
        {"$addFields": {"distinct_entity_count": {"$size": "$distinct_entities"}}},
        {"$match": {"distinct_entity_count": {"$gt": 1}}},
        {
            "$project": {
                "_id": 0,
                "normalized_name": "$_id.normalized_name",
                "city": "$_id.city",
                "distinct_entity_count": 1,
                "total_snapshots": 1,
                "candidates": 1,
            }
        },
        {"$sort": {"distinct_entity_count": -1, "total_snapshots": -1, "normalized_name": 1}},
    ]


def pipeline_scale_regime_distribution() -> list[dict[str, Any]]:
    """5. Distribusi skala usaha lintas dua rezim regulasi (PP 7/2021 vs UU 20/2008)."""
    return [
        {
            "$group": {
                "_id": {
                    "rezim_regulasi": {"$ifNull": ["$raw_payload.skala_usaha.rezim_regulasi", "TIDAK_ADA"]},
                    "klasifikasi": {"$ifNull": ["$raw_payload.skala_usaha.klasifikasi", "TIDAK_ADA"]},
                    "source_name": "$source_name",
                },
                "total_snapshots": {"$sum": 1},
            }
        },
        {
            "$project": {
                "_id": 0,
                "rezim_regulasi": "$_id.rezim_regulasi",
                "klasifikasi": "$_id.klasifikasi",
                "source_name": "$_id.source_name",
                "total_snapshots": 1,
            }
        },
        {"$sort": {"rezim_regulasi": 1, "klasifikasi": 1, "source_name": 1}},
    ]


def pipeline_daily_ingest_stats() -> list[dict[str, Any]]:
    """6. Statistik ingest harian dari koleksi source_metadata_logs."""
    return [
        {
            "$addFields": {
                "_log_ts": {"$ifNull": ["$started_at", "$logged_at"]},
            }
        },
        {
            "$group": {
                "_id": {
                    "ingest_date_utc": {
                        "$dateToString": {"format": "%Y-%m-%d", "date": "$_log_ts"}
                    },
                    "source_name": "$source_name",
                },
                "total_batches": {"$sum": 1},
                "total_read": {"$sum": {"$ifNull": ["$records_read", {"$ifNull": ["$fetched_count", 0]}]}},
                "total_inserted": {"$sum": {"$ifNull": ["$records_inserted", 0]}},
                "total_skipped_duplicate": {"$sum": {"$ifNull": ["$records_skipped_duplicate", 0]}},
                "total_quarantined": {"$sum": {"$ifNull": ["$records_quarantined", 0]}},
                "total_failed": {"$sum": {"$ifNull": ["$records_failed", 0]}},
                "statuses": {"$push": "$status"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "ingest_date_utc": "$_id.ingest_date_utc",
                "source_name": "$_id.source_name",
                "total_batches": 1,
                "total_read": 1,
                "total_inserted": 1,
                "total_skipped_duplicate": 1,
                "total_quarantined": 1,
                "total_failed": 1,
                "statuses": 1,
            }
        },
        {"$sort": {"ingest_date_utc": -1, "source_name": 1}},
    ]


def pipeline_latest_version_per_entity() -> list[dict[str, Any]]:
    """7. Resolusi versi terbaru per entity_key tanpa flag is_latest + deteksi multi-versi."""
    return [
        {"$match": {"entity_key": {"$exists": True}}},
        {"$sort": {"entity_key": 1, "extracted_at": -1, "ingested_at": -1, "_id": -1}},
        {
            "$group": {
                "_id": "$entity_key",
                "version_count": {"$sum": 1},
                "latest_mongo_id": {"$first": "$_id"},
                "latest_source_format": {"$first": "$source_format"},
                "latest_extracted_at": {"$first": "$extracted_at"},
                "all_versions": {
                    "$push": {
                        "mongo_id": "$_id",
                        "source_format": "$source_format",
                        "extracted_at": "$extracted_at",
                        "klasifikasi": "$raw_payload.skala_usaha.klasifikasi",
                    }
                },
            }
        },
        {"$match": {"version_count": {"$gt": 1}}},
        {
            "$project": {
                "_id": 0,
                "entity_key": "$_id",
                "version_count": 1,
                "latest_mongo_id": 1,
                "latest_source_format": 1,
                "latest_extracted_at": 1,
                "all_versions": 1,
            }
        },
        {"$sort": {"version_count": -1, "entity_key": 1}},
    ]


def run_all_aggregations(cfg: MongoSettings | None = None) -> dict[str, Any]:
    """Execute all 7 aggregation pipelines and return structured results."""
    cfg = cfg or get_mongo_settings()
    client = create_mongo_client(cfg)
    try:
        db: Database = get_database(client, cfg)
        raw_col = db[cfg.raw_collection]
        log_col = db[cfg.log_collection]

        return {
            "1_count_per_source_per_batch": list(
                raw_col.aggregate(pipeline_count_per_source_per_batch())
            ),
            "2_field_completeness_pct": list(raw_col.aggregate(pipeline_field_completeness())),
            "3_distribution_by_region": list(raw_col.aggregate(pipeline_distribution_by_region())),
            "4_duplicate_candidates_detection": list(
                raw_col.aggregate(pipeline_duplicate_candidates())
            ),
            "5_scale_regime_distribution": list(
                raw_col.aggregate(pipeline_scale_regime_distribution())
            ),
            "6_daily_ingest_stats": list(log_col.aggregate(pipeline_daily_ingest_stats())),
            "7_multi_version_entities_latest": list(
                raw_col.aggregate(pipeline_latest_version_per_entity())
            ),
        }
    finally:
        client.close()


if __name__ == "__main__":
    print(json.dumps(run_all_aggregations(), indent=2, default=str, ensure_ascii=False))
