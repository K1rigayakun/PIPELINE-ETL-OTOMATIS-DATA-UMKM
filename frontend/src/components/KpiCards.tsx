"use client";

import { AlertTriangle, CheckCircle2, Database, Sparkles } from "lucide-react";
import type { DashboardOverview } from "@/lib/types";

interface KpiCardsProps {
  overview: DashboardOverview | null;
}

export function KpiCards({ overview }: KpiCardsProps) {
  const cards = [
    {
      title: "Total UMKM Bersih (PostgreSQL)",
      value: overview ? overview.total_clean_umkm.toLocaleString("id-ID") : "--",
      subtitle: overview
        ? `Dari ${overview.total_raw_documents.toLocaleString("id-ID")} dokumen mentah MongoDB`
        : "Memuat data MongoDB & PostgreSQL...",
      badge: "3NF Warehouse",
      icon: Database,
      iconBg: "bg-[#005A9C]/12 text-[#005A9C]",
      valueColor: "text-[#005A9C]",
      badgeClass: "bg-[#A0E0EF]/45 text-[#1B365D]",
    },
    {
      title: "Rata-Rata Data Quality Score",
      value: overview ? `${overview.avg_dq_score} / 100` : "--",
      subtitle: overview
        ? `+${overview.dq_delta_vs_raw} poin dibanding kelengkapan mentah`
        : "Menghitung peningkatan skor...",
      badge: overview && overview.avg_dq_score >= 90 ? "Target >= 90" : "Audit Aktif",
      icon: CheckCircle2,
      iconBg: "bg-[#16A34A]/12 text-[#15803D]",
      valueColor: "text-[#15803D]",
      badgeClass: "bg-[#16A34A]/12 text-[#15803D]",
    },
    {
      title: "Atribut Diperkaya Lintas Sumber",
      value: overview ? `${overview.enriched_fields_count} Field` : "--",
      subtitle: "Alamat, Kontak E.164, Email & Koordinat GPS",
      badge: "Fuzzy + Nominatim",
      icon: Sparkles,
      iconBg: "bg-[#60C1E5]/25 text-[#1B365D]",
      valueColor: "text-[#1B365D]",
      badgeClass: "bg-[#60C1E5]/25 text-[#1B365D]",
    },
    {
      title: "Duplikat & Anomali Ditolak",
      value: overview ? `${overview.rejected_and_merged_count} Record` : "--",
      subtitle: overview
        ? `${overview.merged_count} digabung (merged) • ${overview.rejected_count} ditolak`
        : "Memuat hasil validasi...",
      badge: "Audit Gate",
      icon: AlertTriangle,
      iconBg: "bg-[#D97706]/12 text-[#B45309]",
      valueColor: "text-[#B45309]",
      badgeClass: "bg-[#D97706]/12 text-[#B45309]",
    },
  ];

  return (
    <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
      {cards.map((card) => {
        const Icon = card.icon;
        return (
          <div key={card.title} className="glass-card glass-card-hover p-5">
            <div className="flex items-start justify-between gap-2 mb-3">
              <div className={`w-10 h-10 rounded-xl flex items-center justify-center ${card.iconBg}`}>
                <Icon className="w-5 h-5" />
              </div>
              <span className={`px-2.5 py-0.5 rounded-full text-[11px] font-semibold ${card.badgeClass}`}>
                {card.badge}
              </span>
            </div>
            <p className="text-xs font-medium text-[#475569] mb-1">{card.title}</p>
            <p className={`text-2xl font-bold font-mono tabular-nums ${card.valueColor}`}>
              {card.value}
            </p>
            <p className="text-xs text-[#475569] mt-1.5">{card.subtitle}</p>
          </div>
        );
      })}
    </div>
  );
}
