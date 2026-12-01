"use client";

import { Clock, Cpu, Gauge, PhoneCall, Radio } from "lucide-react";
import type { DashboardOverview, EtlStatusResponse } from "@/lib/types";

interface HeroHeaderProps {
  overview: DashboardOverview | null;
  etlStatus: EtlStatusResponse | null;
}

export function HeroHeader({ overview, etlStatus }: HeroHeaderProps) {
  return (
    <section className="hero-gradient pt-8 pb-6 border-b border-[#D8ECF4]">
      <div className="max-w-7xl mx-auto px-4 sm:px-6 lg:px-8">
        <div className="flex flex-col lg:flex-row lg:items-center lg:justify-between gap-6">
          <div>
            <div className="inline-flex items-center gap-2 px-3 py-1 rounded-full bg-[#005A9C]/10 text-[#005A9C] text-xs font-semibold mb-3 border border-[#60C1E5]/30">
              <Radio className="w-3.5 h-3.5 text-[#005A9C]" />
              <span>Hybrid DB Analytics: Katalog KKI Bank Indonesia × Portal Satu Data Indonesia</span>
            </div>
            <h1 className="text-2xl sm:text-3xl font-bold text-[#1B365D] leading-tight">
              Monitoring &amp; Audit Kualitas Data UMKM{" "}
              <span className="gradient-text">Real-Time</span>
            </h1>
            <p className="text-sm sm:text-base text-[#475569] mt-1.5 max-w-3xl">
              Pipeline ETL otomatis terorkestrasi untuk ekstraksi multi-sumber, penyimpanan
              provenance MongoDB 7, pembersihan &amp; deduplikasi standar E.164, hingga gudang data
              relasional PostgreSQL 16.
            </p>
          </div>

          <div className="grid grid-cols-2 sm:grid-cols-4 lg:grid-cols-2 gap-3 shrink-0">
            <div className="glass-card px-4 py-2.5 flex items-center gap-3">
              <div className="w-8 h-8 rounded-lg bg-[#A0E0EF]/45 text-[#1B365D] flex items-center justify-center">
                <Clock className="w-4 h-4" />
              </div>
              <div>
                <p className="text-[11px] text-[#475569]">Latensi End-to-End</p>
                <p className="text-sm font-bold text-[#1B365D] font-mono tabular-nums">
                  {overview ? `${overview.avg_latency_ms} ms` : "--"}
                </p>
              </div>
            </div>

            <div className="glass-card px-4 py-2.5 flex items-center gap-3">
              <div className="w-8 h-8 rounded-lg bg-[#60C1E5]/25 text-[#005A9C] flex items-center justify-center">
                <Gauge className="w-4 h-4" />
              </div>
              <div>
                <p className="text-[11px] text-[#475569]">Throughput ETL</p>
                <p className="text-sm font-bold text-[#1B365D] font-mono tabular-nums">
                  {overview ? `${overview.throughput_rps} rec/dtk` : "--"}
                </p>
              </div>
            </div>

            <div className="glass-card px-4 py-2.5 flex items-center gap-3">
              <div className="w-8 h-8 rounded-lg bg-[#005A9C]/12 text-[#005A9C] flex items-center justify-center">
                <PhoneCall className="w-4 h-4" />
              </div>
              <div>
                <p className="text-[11px] text-[#475569]">Validitas +62 E.164</p>
                <p className="text-sm font-bold text-[#1B365D] font-mono tabular-nums">
                  {overview ? `${overview.phone_validity_pct}%` : "--"}
                </p>
              </div>
            </div>

            <div className="glass-card px-4 py-2.5 flex items-center gap-3">
              <div className="w-8 h-8 rounded-lg bg-[#1B365D]/10 text-[#1B365D] flex items-center justify-center">
                <Cpu className="w-4 h-4" />
              </div>
              <div>
                <p className="text-[11px] text-[#475569]">Event Bus</p>
                <p className="text-xs font-bold text-[#1B365D]">
                  {etlStatus?.kafka_mode === "kafka_kraft" ? "Kafka KRaft" : "Async Bus (Kafka Ready)"}
                </p>
              </div>
            </div>
          </div>
        </div>
      </div>
    </section>
  );
}
