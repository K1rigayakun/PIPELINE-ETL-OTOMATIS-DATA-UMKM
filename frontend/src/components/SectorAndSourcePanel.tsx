"use client";

import { MapPin } from "lucide-react";
import { Cell, Pie, PieChart, ResponsiveContainer, Tooltip } from "recharts";
import type { DashboardSectors } from "@/lib/types";

interface SectorAndSourcePanelProps {
  data: DashboardSectors | null;
}

const PALETTE = ["#1B365D", "#005A9C", "#60C1E5", "#38A3D1", "#A0E0EF"];

export function SectorAndSourcePanel({ data }: SectorAndSourcePanelProps) {
  const rawSources = data?.raw_sources || [];
  const sectors = data?.sectors || [];
  const provinces = (data?.provinces || []).slice(0, 5);

  return (
    <div className="space-y-6">
      <div className="glass-card p-6">
        <div className="flex items-center justify-between mb-4">
          <h3 className="text-base font-semibold text-[#1B365D]">Sumber Raw MongoDB</h3>
          <span className="px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-[#A0E0EF]/45 text-[#1B365D]">
            raw_umkm_documents
          </span>
        </div>

        <div className="flex items-center gap-4">
          <div className="w-28 h-28 shrink-0">
            <ResponsiveContainer width="100%" height="100%">
              <PieChart>
                <Pie
                  data={rawSources}
                  dataKey="document_count"
                  nameKey="source_name"
                  innerRadius={30}
                  outerRadius={48}
                  paddingAngle={3}
                >
                  {rawSources.map((entry, idx) => (
                    <Cell key={entry.source_name} fill={PALETTE[idx % PALETTE.length]} />
                  ))}
                </Pie>
                <Tooltip
                  formatter={(value: number) => [`${value} dok`, "Total"]}
                  contentStyle={{
                    borderRadius: "10px",
                    border: "1px solid #A0E0EF",
                    fontSize: "12px",
                  }}
                />
              </PieChart>
            </ResponsiveContainer>
          </div>

          <div className="space-y-2.5 flex-1 min-w-0">
            {rawSources.map((src, idx) => (
              <div key={src.source_name} className="flex items-center justify-between gap-2 text-xs">
                <div className="flex items-center gap-2 min-w-0">
                  <span
                    className="w-2.5 h-2.5 rounded-full shrink-0"
                    style={{ backgroundColor: PALETTE[idx % PALETTE.length] }}
                  />
                  <span className="text-[#475569] truncate" title={src.source_name}>
                    {src.source_name.replace("Bank Indonesia - ", "KKI BI: ")}
                  </span>
                </div>
                <span className="font-semibold text-[#1B365D] font-mono tabular-nums shrink-0">
                  {src.document_count} ({src.percentage}%)
                </span>
              </div>
            ))}
          </div>
        </div>
      </div>

      <div className="glass-card p-6">
        <div className="flex items-center justify-between mb-4">
          <h3 className="text-base font-semibold text-[#1B365D]">Sebaran UMKM per Sektor</h3>
          <span className="px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-[#005A9C]/10 text-[#005A9C]">
            umkm_clean
          </span>
        </div>

        <div className="space-y-3">
          {sectors.map((item, idx) => (
            <div key={item.sector}>
              <div className="flex items-center justify-between text-xs mb-1">
                <span className="font-medium text-[#1B365D]">{item.sector}</span>
                <span className="font-semibold text-[#475569] font-mono tabular-nums">
                  {item.count} ({item.percentage}%)
                </span>
              </div>
              <div className="h-2.5 bg-[#E6F3F9] rounded-full overflow-hidden">
                <div
                  className="h-full rounded-full transition-all duration-500"
                  style={{
                    width: `${Math.max(8, item.percentage)}%`,
                    backgroundColor: PALETTE[idx % PALETTE.length],
                  }}
                />
              </div>
            </div>
          ))}
        </div>

        {provinces.length > 0 && (
          <div className="mt-5 pt-4 border-t border-[#D8ECF4]">
            <div className="flex items-center justify-between mb-2.5">
              <div className="flex items-center gap-1.5 text-xs font-semibold text-[#1B365D]">
                <MapPin className="w-3.5 h-3.5 text-[#005A9C]" />
                <span>Top Provinsi UMKM</span>
              </div>
              <span className="text-[11px] text-[#475569]">
                {data?.provinces.length ?? 0} provinsi
              </span>
            </div>
            <div className="grid grid-cols-1 gap-1.5">
              {provinces.map((prov) => (
                <div
                  key={prov.provinsi}
                  className="flex items-center justify-between text-xs px-2.5 py-1.5 rounded-lg bg-[#F6FAFD]"
                >
                  <span className="text-[#1B365D] font-medium truncate">{prov.provinsi}</span>
                  <span className="font-mono text-[11px] text-[#005A9C] font-semibold shrink-0">
                    {prov.count} UMKM (DQ {prov.avg_dq_score})
                  </span>
                </div>
              ))}
            </div>
          </div>
        )}
      </div>
    </div>
  );
}
