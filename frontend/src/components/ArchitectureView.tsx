"use client";

import { CheckCircle2, Clock3, Database, FileCode2, Layers, Users } from "lucide-react";
import type { ArchitectureSummary } from "@/lib/types";

interface ArchitectureViewProps {
  architecture: ArchitectureSummary | null;
}

export function ArchitectureView({ architecture }: ArchitectureViewProps) {
  if (!architecture) {
    return (
      <div className="glass-card p-8 text-center text-sm text-[#475569]">
        Memuat metadata arsitektur basis data hibrida...
      </div>
    );
  }

  return (
    <div className="space-y-6">
      <div className="grid lg:grid-cols-2 gap-6">
        <div className="glass-card p-6">
          <div className="flex items-center justify-between mb-4">
            <div className="flex items-center gap-2.5">
              <div className="w-9 h-9 rounded-lg bg-[#005A9C]/12 text-[#005A9C] flex items-center justify-center">
                <Database className="w-5 h-5" />
              </div>
              <div>
                <h3 className="text-base font-bold text-[#1B365D]">
                  PostgreSQL 16 (Clean Relational Warehouse)
                </h3>
                <p className="text-xs text-[#475569]">5 tabel 3NF, Foreign Key, &amp; ACID UPSERT</p>
              </div>
            </div>
            <span className="px-2.5 py-0.5 rounded-full text-xs font-semibold bg-[#A0E0EF]/45 text-[#1B365D]">
              umkm_warehouse
            </span>
          </div>

          <div className="space-y-3">
            {architecture.postgres_tables.map((tbl) => (
              <div
                key={tbl.name}
                className="p-3.5 rounded-xl bg-[#F6FAFD] border border-[#D8ECF4] text-xs"
              >
                <div className="flex items-center justify-between mb-1">
                  <span className="font-mono font-bold text-[#005A9C]">{tbl.name}</span>
                  <span className="font-mono text-[11px] text-[#1B365D]">PK: {tbl.pk}</span>
                </div>
                <p className="text-[#475569] mb-2">{tbl.purpose}</p>
                <div className="flex flex-wrap gap-1">
                  {tbl.columns.map((col) => (
                    <span
                      key={col}
                      className="px-2 py-0.5 rounded bg-white border border-[#D8ECF4] font-mono text-[11px] text-[#1B365D]"
                    >
                      {col}
                    </span>
                  ))}
                </div>
              </div>
            ))}
          </div>
        </div>

        <div className="glass-card p-6 flex flex-col justify-between space-y-5">
          <div>
            <div className="flex items-center justify-between mb-4">
              <div className="flex items-center gap-2.5">
                <div className="w-9 h-9 rounded-lg bg-[#1B365D] text-[#A0E0EF] flex items-center justify-center">
                  <Layers className="w-5 h-5" />
                </div>
                <div>
                  <h3 className="text-base font-bold text-[#1B365D]">
                    MongoDB 7 (Raw Data Lake &amp; Provenance)
                  </h3>
                  <p className="text-xs text-[#475569]">
                    Schema-on-read, JSON bersarang &amp; metadata ekstraksi
                  </p>
                </div>
              </div>
              <span className="px-2.5 py-0.5 rounded-full text-xs font-semibold bg-[#1B365D] text-white">
                umkm_datalake
              </span>
            </div>

            <div className="space-y-3">
              {architecture.mongo_collections.map((col) => (
                <div
                  key={col.name}
                  className="p-3.5 rounded-xl bg-[#F6FAFD] border border-[#D8ECF4] text-xs"
                >
                  <div className="flex items-center justify-between mb-1">
                    <span className="font-mono font-bold text-[#1B365D]">{col.name}</span>
                    <span className="text-[11px] text-[#005A9C] font-semibold">NoSQL Collection</span>
                  </div>
                  <p className="text-[#475569] mb-2">{col.purpose}</p>
                  <div className="flex flex-wrap gap-1">
                    {col.sample_fields.map((fld) => (
                      <span
                        key={fld}
                        className="px-2 py-0.5 rounded bg-white border border-[#D8ECF4] font-mono text-[11px] text-[#1B365D]"
                      >
                        {fld}
                      </span>
                    ))}
                  </div>
                </div>
              ))}
            </div>
          </div>

          <div className="p-4 rounded-xl bg-[#1B365D] text-white text-xs space-y-2">
            <div className="flex items-center gap-2 font-semibold text-[#A0E0EF]">
              <FileCode2 className="w-4 h-4" />
              <span>Kontrak Ports &amp; Adapters (Hexagonal Architecture)</span>
            </div>
            <p className="text-white/85 leading-relaxed">
              Seluruh komponen tim terintegrasi melalui Python Protocol di{" "}
              <code className="font-mono text-[#A0E0EF]">backend/app/core/contracts.py</code>{" "}
              sehingga modul PostgreSQL, MongoDB, Kafka/Enrichment, dan QA dapat dikembangkan secara
              paralel tanpa mengubah REST API maupun UI dasbor.
            </p>
          </div>
        </div>
      </div>

      <div className="glass-card p-6">
        <div className="flex items-center gap-2.5 mb-4">
          <Users className="w-5 h-5 text-[#005A9C]" />
          <div>
            <h3 className="text-base font-bold text-[#1B365D]">
              Matriks Pembagian Modul &amp; Kesiapan Integrasi Tim
            </h3>
            <p className="text-xs text-[#475569]">
              Status modul Michael selesai penuh; direktori modul anggota tim lain telah disiapkan
              beserta kontrak antarmukanya.
            </p>
          </div>
        </div>

        <div className="grid md:grid-cols-2 lg:grid-cols-3 gap-4">
          {architecture.team_modules.map((m) => (
            <div
              key={m.nim}
              className={`p-4 rounded-xl border text-xs ${
                m.status === "completed"
                  ? "bg-[#A0E0EF]/20 border-[#005A9C]/35"
                  : "bg-[#F6FAFD] border-[#D8ECF4]"
              }`}
            >
              <div className="flex items-start justify-between gap-2 mb-2">
                <div>
                  <p className="font-bold text-sm text-[#1B365D]">{m.member_name}</p>
                  <p className="font-mono text-[11px] text-[#005A9C]">{m.nim}</p>
                </div>
                {m.status === "completed" ? (
                  <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-full bg-[#16A34A]/15 text-[#15803D] font-bold text-[10px]">
                    <CheckCircle2 className="w-3 h-3" />
                    SELESAI
                  </span>
                ) : (
                  <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-full bg-[#60C1E5]/25 text-[#1B365D] font-semibold text-[10px]">
                    <Clock3 className="w-3 h-3" />
                    INTERFACE READY
                  </span>
                )}
              </div>
              <p className="font-semibold text-[#1B365D] mb-1">{m.role}</p>
              <p className="text-[#475569] leading-relaxed mb-2">{m.summary}</p>
              <code className="block px-2 py-1 rounded bg-white border border-[#D8ECF4] font-mono text-[11px] text-[#005A9C]">
                {m.module_path}
              </code>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}
