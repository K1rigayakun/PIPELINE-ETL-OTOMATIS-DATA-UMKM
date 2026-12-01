"use client";

import { ExternalLink, Filter, Search } from "lucide-react";
import type { LiveLogItem } from "@/lib/types";

interface LiveLogTableProps {
  logs: LiveLogItem[];
  statusFilter: string;
  searchQuery: string;
  onStatusFilterChange: (status: string) => void;
  onSearchQueryChange: (q: string) => void;
  onInspectUmkm: (idUmkm: string) => void;
}

const STATUS_BADGES: Record<string, string> = {
  ENRICHED: "bg-[#16A34A]/12 text-[#15803D] border-[#16A34A]/25",
  MERGED: "bg-[#A0E0EF]/50 text-[#1B365D] border-[#60C1E5]/50",
  REJECTED: "bg-[#DC2626]/10 text-[#B91C1C] border-[#DC2626]/25",
  CLEAN: "bg-[#005A9C]/10 text-[#005A9C] border-[#005A9C]/25",
};

function formatTime(iso: string): string {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleTimeString("id-ID", {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  });
}

export function LiveLogTable({
  logs,
  statusFilter,
  searchQuery,
  onStatusFilterChange,
  onSearchQueryChange,
  onInspectUmkm,
}: LiveLogTableProps) {
  const filterOptions = ["ALL", "ENRICHED", "MERGED", "REJECTED"];

  return (
    <div className="glass-card p-6">
      <div className="flex flex-col lg:flex-row lg:items-center justify-between gap-4 mb-5">
        <div>
          <div className="flex flex-wrap items-center gap-2.5">
            <h3 className="text-base sm:text-lg font-semibold text-[#1B365D]">
              Live Stream Log Pengayaan &amp; Validasi Kualitas Data
            </h3>
            <span className="px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-[#A0E0EF]/45 text-[#1B365D] whitespace-nowrap">
              PostgreSQL + MongoDB Provenance
            </span>
          </div>
          <p className="text-xs text-[#475569] mt-0.5">
            Riwayat otomatis normalisasi E.164, fuzzy matching lintas sumber, merge duplikasi, dan
            penolakan anomali.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2 shrink-0">
          <div className="relative">
            <Search className="w-4 h-4 text-[#475569] absolute left-3 top-1/2 -translate-y-1/2" />
            <input
              type="text"
              value={searchQuery}
              onChange={(e) => onSearchQueryChange(e.target.value)}
              placeholder="Cari ID atau nama UMKM..."
              className="pl-9 pr-3 py-1.5 text-xs sm:text-sm rounded-lg border border-[#D8ECF4] bg-white text-[#1B365D] focus:outline-none focus:border-[#005A9C] w-64"
            />
          </div>

          <div className="flex items-center gap-1 bg-[#F6FAFD] p-1 rounded-lg border border-[#D8ECF4]">
            <Filter className="w-3.5 h-3.5 text-[#475569] ml-1.5 mr-0.5" />
            {filterOptions.map((opt) => (
              <button
                key={opt}
                type="button"
                onClick={() => onStatusFilterChange(opt)}
                className={`px-2.5 py-1 rounded-md text-[11px] font-semibold transition-colors cursor-pointer ${
                  statusFilter === opt
                    ? "bg-[#005A9C] text-white"
                    : "text-[#475569] hover:text-[#1B365D]"
                }`}
              >
                {opt}
              </button>
            ))}
          </div>
        </div>
      </div>

      <div className="overflow-x-auto">
        <table className="w-full text-left border-collapse">
          <thead>
            <tr className="border-b border-[#D8ECF4] text-[11px] uppercase tracking-wider text-[#475569]">
              <th className="py-3 pr-3 font-semibold">Waktu</th>
              <th className="py-3 px-3 font-semibold">ID UMKM</th>
              <th className="py-3 px-3 font-semibold">Nama Usaha</th>
              <th className="py-3 px-3 font-semibold">Aksi Transformasi / Pengayaan</th>
              <th className="py-3 px-3 font-semibold">Sumber Pengaya</th>
              <th className="py-3 pl-3 font-semibold text-right">Status</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-[#EEF6FA] text-xs sm:text-sm">
            {logs.length === 0 ? (
              <tr>
                <td colSpan={6} className="py-8 text-center text-[#475569]">
                  Belum ada log yang cocok dengan filter saat ini.
                </td>
              </tr>
            ) : (
              logs.map((row) => (
                <tr key={row.log_id} className="hover:bg-[#F6FAFD]/80 transition-colors">
                  <td className="py-3 pr-3 font-mono tabular-nums text-xs text-[#475569] whitespace-nowrap">
                    {formatTime(row.timestamp)}
                  </td>
                  <td className="py-3 px-3 font-mono text-xs font-semibold text-[#005A9C] whitespace-nowrap">
                    {row.status !== "REJECTED" ? (
                      <button
                        type="button"
                        onClick={() => onInspectUmkm(row.id_umkm)}
                        className="inline-flex items-center gap-1 hover:underline cursor-pointer"
                      >
                        <span>{row.id_umkm}</span>
                        <ExternalLink className="w-3 h-3" />
                      </button>
                    ) : (
                      <span>{row.id_umkm}</span>
                    )}
                  </td>
                  <td className="py-3 px-3 font-semibold text-[#1B365D] whitespace-nowrap">
                    {row.nama_usaha}
                  </td>
                  <td className="py-3 px-3 text-[#475569] max-w-md">{row.action_description}</td>
                  <td className="py-3 px-3 text-[#475569] whitespace-nowrap">
                    {row.source_enricher}
                  </td>
                  <td className="py-3 pl-3 text-right whitespace-nowrap">
                    <span
                      className={`inline-flex items-center px-2.5 py-0.5 rounded-full text-[11px] font-bold border ${
                        STATUS_BADGES[row.status] || STATUS_BADGES.CLEAN
                      }`}
                    >
                      {row.status}
                    </span>
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}
