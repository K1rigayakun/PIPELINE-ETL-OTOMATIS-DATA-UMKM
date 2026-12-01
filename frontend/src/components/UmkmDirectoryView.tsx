"use client";

import { useEffect, useState } from "react";
import {
  ChevronLeft,
  ChevronRight,
  FileJson,
  MapPin,
  Phone,
  Search,
  ShieldCheck,
  Sparkles,
  X,
} from "lucide-react";
import { apiClient } from "@/lib/api";
import type { UmkmCleanRecord, UmkmDetailResponse } from "@/lib/types";

interface UmkmDirectoryViewProps {
  selectedId: string | null;
  onSelectId: (id: string | null) => void;
  refreshTick: number;
}

const PAGE_SIZE = 20;

const PROVINCE_OPTIONS = [
  "ALL",
  "Aceh",
  "Bali",
  "Bangka Belitung",
  "Banten",
  "Bengkulu",
  "DI Yogyakarta",
  "DKI Jakarta",
  "Gorontalo",
  "Jambi",
  "Jawa Barat",
  "Jawa Tengah",
  "Jawa Timur",
  "Kalimantan Barat",
  "Kalimantan Selatan",
  "Kalimantan Tengah",
  "Kalimantan Timur",
  "Kalimantan Utara",
  "Kepulauan Riau",
  "Lampung",
  "Maluku",
  "Maluku Utara",
  "Nusa Tenggara Barat",
  "Nusa Tenggara Timur",
  "Papua",
  "Papua Barat",
  "Riau",
  "Sulawesi Barat",
  "Sulawesi Selatan",
  "Sulawesi Tengah",
  "Sulawesi Tenggara",
  "Sulawesi Utara",
  "Sumatera Barat",
  "Sumatera Selatan",
  "Sumatera Utara",
];

export function UmkmDirectoryView({
  selectedId,
  onSelectId,
  refreshTick,
}: UmkmDirectoryViewProps) {
  const [records, setRecords] = useState<UmkmCleanRecord[]>([]);
  const [total, setTotal] = useState(0);
  const [search, setSearch] = useState("");
  const [sector, setSector] = useState("ALL");
  const [province, setProvince] = useState("ALL");
  const [page, setPage] = useState(0);
  const [loading, setLoading] = useState(true);
  const [detail, setDetail] = useState<UmkmDetailResponse | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);

  useEffect(() => {
    setPage(0);
  }, [search, sector, province]);

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    apiClient
      .listUmkm({
        search,
        sector,
        province,
        limit: PAGE_SIZE,
        offset: page * PAGE_SIZE,
      })
      .then((res) => {
        if (!cancelled) {
          setRecords(res.items);
          setTotal(res.total);
        }
      })
      .catch(console.error)
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [search, sector, province, page, refreshTick]);

  useEffect(() => {
    if (!selectedId) {
      setDetail(null);
      return;
    }
    let cancelled = false;
    setDetailLoading(true);
    apiClient
      .getUmkmDetail(selectedId)
      .then((res) => {
        if (!cancelled) setDetail(res);
      })
      .catch(console.error)
      .finally(() => {
        if (!cancelled) setDetailLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [selectedId]);

  const sectors = [
    "ALL",
    "Kuliner & F&B",
    "Fashion & Wastra",
    "Kriya & Kerajinan",
    "Agribisnis",
    "Jasa & Lainnya",
  ];
  const totalPages = Math.max(1, Math.ceil(total / PAGE_SIZE));

  return (
    <div className="space-y-6">
      <div className="glass-card p-6">
        <div className="flex flex-col lg:flex-row lg:items-center justify-between gap-4 mb-5">
          <div>
            <h2 className="text-lg font-bold text-[#1B365D]">
              Direktori Golden Record UMKM (PostgreSQL umkm_clean)
            </h2>
            <p className="text-xs text-[#475569] mt-0.5">
              Klik baris UMKM untuk memeriksa riwayat pengayaan field &amp; dokumen provenance asli
              di MongoDB ({total} entitas bersih).
            </p>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <div className="relative">
              <Search className="w-4 h-4 text-[#475569] absolute left-3 top-1/2 -translate-y-1/2" />
              <input
                type="text"
                value={search}
                onChange={(e) => setSearch(e.target.value)}
                placeholder="Cari usaha, pemilik, kota..."
                className="pl-9 pr-3 py-1.5 text-xs sm:text-sm rounded-lg border border-[#D8ECF4] bg-white text-[#1B365D] focus:outline-none focus:border-[#005A9C] w-56"
              />
            </div>

            <select
              value={sector}
              onChange={(e) => setSector(e.target.value)}
              aria-label="Filter sektor UMKM"
              className="px-3 py-1.5 text-xs sm:text-sm rounded-lg border border-[#D8ECF4] bg-white text-[#1B365D] focus:outline-none focus:border-[#005A9C]"
            >
              {sectors.map((s) => (
                <option key={s} value={s}>
                  {s === "ALL" ? "Semua Sektor" : s}
                </option>
              ))}
            </select>

            <select
              value={province}
              onChange={(e) => setProvince(e.target.value)}
              aria-label="Filter provinsi UMKM"
              className="px-3 py-1.5 text-xs sm:text-sm rounded-lg border border-[#D8ECF4] bg-white text-[#1B365D] focus:outline-none focus:border-[#005A9C]"
            >
              {PROVINCE_OPTIONS.map((p) => (
                <option key={p} value={p}>
                  {p === "ALL" ? "Semua Provinsi" : p}
                </option>
              ))}
            </select>
          </div>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse">
            <thead>
              <tr className="border-b border-[#D8ECF4] text-[11px] uppercase tracking-wider text-[#475569]">
                <th className="py-3 pr-3 font-semibold">ID UMKM</th>
                <th className="py-3 px-3 font-semibold">Nama Usaha &amp; Pemilik</th>
                <th className="py-3 px-3 font-semibold">Sektor</th>
                <th className="py-3 px-3 font-semibold">Kota / Provinsi</th>
                <th className="py-3 px-3 font-semibold">Kontak E.164</th>
                <th className="py-3 pl-3 font-semibold text-right">DQ Score</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#EEF6FA] text-xs sm:text-sm">
              {loading ? (
                <tr>
                  <td colSpan={6} className="py-8 text-center text-[#475569]">
                    Memuat direktori UMKM bersih...
                  </td>
                </tr>
              ) : records.length === 0 ? (
                <tr>
                  <td colSpan={6} className="py-8 text-center text-[#475569]">
                    Tidak ada data UMKM yang sesuai filter.
                  </td>
                </tr>
              ) : (
                records.map((rec) => (
                  <tr
                    key={rec.id_umkm}
                    onClick={() => onSelectId(rec.id_umkm)}
                    className={`cursor-pointer transition-colors ${
                      selectedId === rec.id_umkm
                        ? "bg-[#A0E0EF]/25"
                        : "hover:bg-[#F6FAFD]"
                    }`}
                  >
                    <td className="py-3 pr-3 font-mono text-xs font-semibold text-[#005A9C]">
                      {rec.id_umkm}
                    </td>
                    <td className="py-3 px-3">
                      <p className="font-semibold text-[#1B365D]">{rec.nama_usaha}</p>
                      <p className="text-xs text-[#475569]">{rec.nama_pemilik}</p>
                    </td>
                    <td className="py-3 px-3">
                      <span className="px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-[#A0E0EF]/40 text-[#1B365D]">
                        {rec.kategori_sektor}
                      </span>
                    </td>
                    <td className="py-3 px-3 text-[#475569]">
                      {rec.kabupaten_kota}, {rec.provinsi}
                    </td>
                    <td className="py-3 px-3 font-mono text-xs text-[#1B365D]">
                      {rec.nomor_kontak || "-"}
                    </td>
                    <td className="py-3 pl-3 text-right">
                      <span className="inline-flex items-center gap-1.5 font-mono font-bold text-[#005A9C]">
                        {rec.data_quality_score.toFixed(1)}
                      </span>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>

        <div className="flex flex-wrap items-center justify-between gap-3 mt-4 pt-4 border-t border-[#D8ECF4] text-xs text-[#475569]">
          <span>
            Menampilkan {records.length} dari {total} entitas UMKM bersih
          </span>
          <div className="flex items-center gap-2">
            <button
              type="button"
              disabled={page === 0}
              onClick={() => setPage((p) => Math.max(0, p - 1))}
              className="btn-secondary px-3 py-1.5 text-xs gap-1 disabled:opacity-45"
            >
              <ChevronLeft className="w-3.5 h-3.5" />
              <span>Sebelumnya</span>
            </button>
            <span className="font-mono font-semibold text-[#1B365D]">
              Hal {page + 1} / {totalPages}
            </span>
            <button
              type="button"
              disabled={page + 1 >= totalPages}
              onClick={() => setPage((p) => Math.min(totalPages - 1, p + 1))}
              className="btn-secondary px-3 py-1.5 text-xs gap-1 disabled:opacity-45"
            >
              <span>Berikutnya</span>
              <ChevronRight className="w-3.5 h-3.5" />
            </button>
          </div>
        </div>
      </div>

      {selectedId && (
        <div className="glass-card p-6 border-2 border-[#60C1E5]/60">
          <div className="flex items-start justify-between gap-4 mb-5">
            <div>
              <div className="flex items-center gap-2">
                <span className="px-2.5 py-0.5 rounded-full text-xs font-semibold bg-[#005A9C] text-white font-mono">
                  {selectedId}
                </span>
                <span className="text-xs text-[#475569]">
                  Inspeksi Cross-Database: PostgreSQL Golden Record + MongoDB Provenance
                </span>
              </div>
              <h3 className="text-lg font-bold text-[#1B365D] mt-1">
                {detail?.record.nama_usaha || "Memuat detail UMKM..."}
              </h3>
            </div>
            <button
              type="button"
              onClick={() => onSelectId(null)}
              aria-label="Tutup detail UMKM"
              className="p-2 rounded-lg text-[#475569] hover:text-[#1B365D] hover:bg-[#F6FAFD] cursor-pointer"
            >
              <X className="w-5 h-5" />
            </button>
          </div>

          {detailLoading || !detail ? (
            <p className="text-sm text-[#475569]">Mengambil data relasional &amp; dokumen NoSQL...</p>
          ) : (
            <div className="grid lg:grid-cols-2 gap-6">
              <div className="space-y-4">
                <div className="bg-[#F6FAFD] rounded-xl p-4 border border-[#D8ECF4] space-y-2.5 text-xs sm:text-sm">
                  <div className="flex items-center gap-2 font-semibold text-[#1B365D]">
                    <ShieldCheck className="w-4 h-4 text-[#005A9C]" />
                    <span>Profil Bersih (PostgreSQL umkm_clean)</span>
                  </div>
                  <div className="grid grid-cols-2 gap-2 text-xs">
                    <div>
                      <span className="text-[#475569]">Pemilik:</span>
                      <p className="font-semibold text-[#1B365D]">{detail.record.nama_pemilik}</p>
                    </div>
                    <div>
                      <span className="text-[#475569]">Status Kurasi:</span>
                      <p className="font-semibold text-[#005A9C]">{detail.record.status_kurasi_bi}</p>
                    </div>
                    <div className="col-span-2 flex items-start gap-1.5">
                      <MapPin className="w-3.5 h-3.5 text-[#005A9C] mt-0.5 shrink-0" />
                      <span>
                        {detail.record.alamat_lengkap}, {detail.record.kabupaten_kota},{" "}
                        {detail.record.provinsi}
                        {detail.record.latitude && detail.record.longitude
                          ? ` (${detail.record.latitude.toFixed(4)}, ${detail.record.longitude.toFixed(4)})`
                          : ""}
                      </span>
                    </div>
                    <div className="col-span-2 flex items-center gap-1.5 font-mono">
                      <Phone className="w-3.5 h-3.5 text-[#005A9C]" />
                      <span>{detail.record.nomor_kontak || "-"}</span>
                      {detail.record.email ? <span>• {detail.record.email}</span> : null}
                    </div>
                  </div>
                </div>

                <div className="bg-[#F6FAFD] rounded-xl p-4 border border-[#D8ECF4]">
                  <div className="flex items-center gap-2 font-semibold text-sm text-[#1B365D] mb-2.5">
                    <Sparkles className="w-4 h-4 text-[#005A9C]" />
                    <span>Jejak Pengayaan (umkm_enrichment_log)</span>
                  </div>
                  {detail.enrichment_history.length === 0 ? (
                    <p className="text-xs text-[#475569]">
                      Rekaman awal sudah lengkap tanpa pengayaan tambahan.
                    </p>
                  ) : (
                    <div className="space-y-2 max-h-60 overflow-y-auto pr-1">
                      {detail.enrichment_history.map((h) => (
                        <div
                          key={h.id_log}
                          className="bg-white rounded-lg p-3 border border-[#D8ECF4] text-xs"
                        >
                          <div className="flex justify-between font-semibold text-[#1B365D]">
                            <span>{h.field_diperkaya}</span>
                            <span className="text-[#005A9C]">{h.sumber_pengaya}</span>
                          </div>
                          <p className="text-[#475569] mt-1">
                            <span className="line-through mr-2">{h.nilai_lama}</span>
                            <span className="font-semibold text-[#15803D]">{h.nilai_baru}</span>
                          </p>
                        </div>
                      ))}
                    </div>
                  )}
                </div>
              </div>

              <div className="bg-[#1B365D] text-white rounded-xl p-4 flex flex-col justify-between min-w-0">
                <div>
                  <div className="flex items-center justify-between gap-2 mb-3">
                    <div className="flex items-center gap-2 text-sm font-semibold">
                      <FileJson className="w-4 h-4 text-[#A0E0EF] shrink-0" />
                      <span>Dokumen Provenance MongoDB (raw_umkm_documents)</span>
                    </div>
                    <span className="text-[11px] font-mono text-[#A0E0EF] shrink-0">
                      {detail.raw_provenance?.batch_id || "-"}
                    </span>
                  </div>
                  <pre className="text-xs font-mono text-[#A0E0EF] bg-[#0F2442] rounded-lg p-3.5 whitespace-pre-wrap break-all leading-relaxed">
                    {JSON.stringify(detail.raw_provenance, null, 2)}
                  </pre>
                </div>
                <p className="text-[11px] text-[#A0E0EF]/80 mt-3 break-all">
                  Sumber Asli: {detail.raw_provenance?.source_url || detail.record.source_primary}
                </p>
              </div>
            </div>
          )}
        </div>
      )}
    </div>
  );
}
