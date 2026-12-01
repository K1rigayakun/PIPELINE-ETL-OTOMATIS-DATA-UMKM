"use client";

import { useState } from "react";
import {
  ArrowRight,
  CheckCircle2,
  Database,
  Download,
  Pause,
  Play,
  Radio,
  RefreshCw,
  Scale,
  ServerCog,
  ShieldAlert,
  SlidersHorizontal,
} from "lucide-react";
import { apiClient } from "@/lib/api";
import type {
  AuditRunsResponse,
  EtlStatusResponse,
  ReconciliationReport,
} from "@/lib/types";

interface OrchestratorViewProps {
  etlStatus: EtlStatusResponse | null;
  auditData: AuditRunsResponse | null;
  reconciliation: ReconciliationReport | null;
  isTriggering: boolean;
  onTriggerCustom: (batchSize: number, sourceMode: "mixed" | "kki_bi" | "satu_data") => void;
  onToggleScheduler: (enabled: boolean, intervalSeconds?: number) => void;
  onRefreshReconciliation: () => void;
}

export function OrchestratorView({
  etlStatus,
  auditData,
  reconciliation,
  isTriggering,
  onTriggerCustom,
  onToggleScheduler,
  onRefreshReconciliation,
}: OrchestratorViewProps) {
  const [batchSize, setBatchSize] = useState(6);
  const [sourceMode, setSourceMode] = useState<"mixed" | "kki_bi" | "satu_data">("mixed");
  const [intervalSec, setIntervalSec] = useState(etlStatus?.interval_seconds ?? 15);
  const [reconciling, setReconciling] = useState(false);

  const handleReconcile = async () => {
    setReconciling(true);
    try {
      await onRefreshReconciliation();
    } finally {
      setReconciling(false);
    }
  };

  const pipelineNodes = [
    {
      step: "1. Sumber Publik",
      desc: "KKI Bank Indonesia, Satu Data Indonesia, Nominatim OSM",
      accent: "bg-[#1B365D] text-white",
    },
    {
      step: "2. Extract & Ingest",
      desc: "Provenance Wrapper (URL, Batch ID, Timestamp)",
      accent: "bg-[#005A9C] text-white",
    },
    {
      step: "3. Kafka Broker",
      desc: `Topic ${etlStatus?.kafka_topic_raw || "umkm.raw.events"} + APScheduler`,
      accent: "bg-[#005A9C] text-white",
    },
    {
      step: "4. Transform & Audit",
      desc: "Fuzzy >= 0.65, E.164 +62, Dedup, DQ Score",
      accent: "bg-[#60C1E5] text-[#1B365D]",
    },
    {
      step: "5a. MongoDB Raw",
      desc: "raw_umkm_documents & source_metadata_logs",
      accent: "bg-[#A0E0EF] text-[#1B365D]",
    },
    {
      step: "5b. PostgreSQL 3NF",
      desc: "Idempotent UPSERT + Audit + WS Broadcast",
      accent: "bg-[#1B365D] text-white",
    },
  ];

  return (
    <div className="space-y-6">
      <div className="glass-card p-6">
        <div className="flex flex-wrap items-center justify-between gap-3 mb-5">
          <div>
            <h2 className="text-lg font-bold text-[#1B365D]">
              Alur Orkestrasi Pipeline ETL Hibrida
            </h2>
            <p className="text-xs text-[#475569] mt-0.5">
              Eksekusi terkoordinasi 4 tahapan dari sumber publik hingga pembaruan WebSocket
              real-time.
            </p>
          </div>
          <span className="px-3 py-1 rounded-full text-xs font-semibold bg-[#A0E0EF]/45 text-[#1B365D]">
            Total Batch Dijalankan: {etlStatus?.total_batches_executed ?? 0}
          </span>
        </div>

        <div className="grid grid-cols-1 md:grid-cols-3 lg:grid-cols-6 gap-3">
          {pipelineNodes.map((node, idx) => (
            <div key={node.step} className="relative flex flex-col">
              <div className={`rounded-xl p-4 h-full shadow-sm ${node.accent}`}>
                <div className="flex items-center justify-between mb-1.5">
                  <span className="text-xs font-bold uppercase tracking-wide">{node.step}</span>
                  {idx < pipelineNodes.length - 1 && (
                    <ArrowRight className="w-3.5 h-3.5 opacity-70 hidden lg:block" />
                  )}
                </div>
                <p className="text-xs opacity-90 leading-relaxed">{node.desc}</p>
              </div>
            </div>
          ))}
        </div>
      </div>

      <div className="grid lg:grid-cols-2 gap-6">
        <div className="glass-card p-6 space-y-4">
          <div className="flex items-center gap-2.5">
            <div className="w-9 h-9 rounded-lg bg-[#005A9C]/12 text-[#005A9C] flex items-center justify-center">
              <SlidersHorizontal className="w-5 h-5" />
            </div>
            <div>
              <h3 className="text-base font-bold text-[#1B365D]">
                Kontrol Micro-Batch Manual (Replay / Trigger)
              </h3>
              <p className="text-xs text-[#475569]">
                Jalankan satu micro-batch melalui Kafka/Async Bus untuk demo langsung.
              </p>
            </div>
          </div>

          <div className="grid sm:grid-cols-2 gap-4">
            <div>
              <label className="block text-xs font-semibold text-[#1B365D] mb-1">
                Sumber Ekstraksi
              </label>
              <select
                value={sourceMode}
                onChange={(e) => setSourceMode(e.target.value as "mixed" | "kki_bi" | "satu_data")}
                className="w-full px-3 py-2 text-sm rounded-lg border border-[#D8ECF4] bg-white text-[#1B365D]"
              >
                <option value="mixed">Campuran (KKI BI + Satu Data)</option>
                <option value="kki_bi">Khusus KKI Bank Indonesia</option>
                <option value="satu_data">Khusus Portal Satu Data Indonesia</option>
              </select>
            </div>

            <div>
              <label className="block text-xs font-semibold text-[#1B365D] mb-1">
                Ukuran Batch (1 - 1.500 Record)
              </label>
              <input
                type="number"
                min={1}
                max={1500}
                value={batchSize}
                onChange={(e) => setBatchSize(Math.min(1500, Math.max(1, Number(e.target.value) || 6)))}
                className="w-full px-3 py-2 text-sm rounded-lg border border-[#D8ECF4] bg-white text-[#1B365D] font-mono"
              />
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-2 text-xs">
            <span className="text-[#475569] font-medium">Preset Skala:</span>
            {[6, 50, 200, 600, 1250].map((preset) => (
              <button
                key={preset}
                type="button"
                onClick={() => setBatchSize(preset)}
                className={`px-2.5 py-1 rounded-md border font-mono font-semibold cursor-pointer ${
                  batchSize === preset
                    ? "bg-[#005A9C] text-white border-[#005A9C]"
                    : "bg-[#F6FAFD] text-[#1B365D] border-[#D8ECF4] hover:border-[#005A9C]"
                }`}
              >
                {preset === 600 ? "600 (Uji Skala)" : preset === 1250 ? "1.250 (Penuh)" : preset}
              </button>
            ))}
          </div>

          <button
            type="button"
            onClick={() => onTriggerCustom(batchSize, sourceMode)}
            disabled={isTriggering}
            className="btn-primary w-full py-2.5 text-sm gap-2"
          >
            <Play className="w-4 h-4" />
            <span>{isTriggering ? "Menjalankan Pipeline..." : "Eksekusi Micro-Batch Sekarang"}</span>
          </button>
        </div>

        <div className="glass-card p-6 space-y-4">
          <div className="flex items-center justify-between">
            <div className="flex items-center gap-2.5">
              <div className="w-9 h-9 rounded-lg bg-[#60C1E5]/25 text-[#1B365D] flex items-center justify-center">
                <ServerCog className="w-5 h-5" />
              </div>
              <div>
                <h3 className="text-base font-bold text-[#1B365D]">
                  APScheduler &amp; Telemetry Event Bus
                </h3>
                <p className="text-xs text-[#475569]">
                  Mode Broker: {etlStatus?.kafka_mode === "kafka_kraft" ? "Apache Kafka KRaft" : "In-Memory Event Bus"}
                </p>
              </div>
            </div>
            <span
              className={`px-2.5 py-1 rounded-full text-xs font-bold ${
                etlStatus?.scheduler_enabled
                  ? "bg-[#16A34A]/12 text-[#15803D]"
                  : "bg-[#D97706]/15 text-[#B45309]"
              }`}
            >
              {etlStatus?.scheduler_enabled ? "AKTIF" : "DIJEDA"}
            </span>
          </div>

          <div className="grid grid-cols-3 gap-3 text-xs">
            <div className="bg-[#F6FAFD] rounded-xl p-3 border border-[#D8ECF4]">
              <span className="text-[#475569]">Interval</span>
              <p className="text-base font-bold text-[#1B365D] font-mono">
                {etlStatus?.interval_seconds ?? 15} dtk
              </p>
            </div>
            <div className="bg-[#F6FAFD] rounded-xl p-3 border border-[#D8ECF4]">
              <span className="text-[#475569]">Published</span>
              <p className="text-base font-bold text-[#005A9C] font-mono">
                {etlStatus?.events_published ?? 0}
              </p>
            </div>
            <div className="bg-[#F6FAFD] rounded-xl p-3 border border-[#D8ECF4]">
              <span className="text-[#475569]">Consumed</span>
              <p className="text-base font-bold text-[#15803D] font-mono">
                {etlStatus?.events_consumed ?? 0}
              </p>
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-3">
            <select
              value={intervalSec}
              onChange={(e) => setIntervalSec(Number(e.target.value))}
              aria-label="Interval Scheduler"
              className="px-3 py-2 text-sm rounded-lg border border-[#D8ECF4] bg-white text-[#1B365D]"
            >
              <option value={5}>Setiap 5 detik</option>
              <option value={15}>Setiap 15 detik</option>
              <option value={30}>Setiap 30 detik</option>
              <option value={60}>Setiap 60 detik</option>
            </select>

            <button
              type="button"
              onClick={() => onToggleScheduler(!(etlStatus?.scheduler_enabled ?? true), intervalSec)}
              className="btn-secondary px-4 py-2 text-sm gap-2 flex-1"
            >
              {etlStatus?.scheduler_enabled ? (
                <>
                  <Pause className="w-4 h-4" />
                  <span>Jeda Scheduler</span>
                </>
              ) : (
                <>
                  <Radio className="w-4 h-4" />
                  <span>Aktifkan Scheduler</span>
                </>
              )}
            </button>
          </div>
        </div>
      </div>

      <div className="glass-card p-6">
        <div className="flex flex-wrap items-center justify-between gap-4 mb-4">
          <div className="flex items-center gap-2.5">
            <div className="w-9 h-9 rounded-lg bg-[#1B365D] text-[#A0E0EF] flex items-center justify-center">
              <Scale className="w-5 h-5" />
            </div>
            <div>
              <h3 className="text-base font-bold text-[#1B365D]">
                Rekonsiliasi Lintas Database &amp; Arsip Backup ZIP
              </h3>
              <p className="text-xs text-[#475569]">
                Verifikasi keselarasan MongoDB (raw_umkm_documents) terhadap PostgreSQL (umkm_clean +
                merged + rejected).
              </p>
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <button
              type="button"
              onClick={handleReconcile}
              disabled={reconciling}
              className="btn-secondary px-3.5 py-2 text-xs sm:text-sm gap-2"
            >
              <RefreshCw className={`w-4 h-4 ${reconciling ? "animate-spin" : ""}`} />
              <span>Jalankan Rekonsiliasi</span>
            </button>

            <a
              href={apiClient.getBackupZipUrl()}
              download
              className="btn-primary px-3.5 py-2 text-xs sm:text-sm gap-2"
            >
              <Download className="w-4 h-4" />
              <span>Unduh Backup ZIP</span>
            </a>
          </div>
        </div>

        {reconciliation && (
          <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-6 gap-3 text-xs">
            <div className="bg-[#F6FAFD] rounded-xl p-3 border border-[#D8ECF4]">
              <span className="text-[#475569]">Status Konsistensi</span>
              <p
                className={`text-sm font-bold mt-0.5 ${
                  reconciliation.passed ? "text-[#15803D]" : "text-[#B91C1C]"
                }`}
              >
                {reconciliation.consistency_status}
              </p>
            </div>
            <div className="bg-[#F6FAFD] rounded-xl p-3 border border-[#D8ECF4]">
              <span className="text-[#475569]">Mongo Unik IDs</span>
              <p className="text-base font-bold text-[#1B365D] font-mono">
                {reconciliation.counts.mongo_unique_source_ids}
              </p>
            </div>
            <div className="bg-[#F6FAFD] rounded-xl p-3 border border-[#D8ECF4]">
              <span className="text-[#475569]">PG Clean</span>
              <p className="text-base font-bold text-[#005A9C] font-mono">
                {reconciliation.counts.pg_clean_total}
              </p>
            </div>
            <div className="bg-[#F6FAFD] rounded-xl p-3 border border-[#D8ECF4]">
              <span className="text-[#475569]">PG Merged + Rejected</span>
              <p className="text-base font-bold text-[#1B365D] font-mono">
                {reconciliation.counts.pg_merged_total} + {reconciliation.counts.pg_rejected_total}
              </p>
            </div>
            <div className="bg-[#F6FAFD] rounded-xl p-3 border border-[#D8ECF4]">
              <span className="text-[#475569]">Orphan Mongo / PG</span>
              <p className="text-base font-bold text-[#15803D] font-mono">
                {reconciliation.counts.orphan_in_mongo} / {reconciliation.counts.orphan_in_postgres}
              </p>
            </div>
            <div className="bg-[#F6FAFD] rounded-xl p-3 border border-[#D8ECF4]">
              <span className="text-[#475569]">Batch Mismatch</span>
              <p className="text-base font-bold text-[#15803D] font-mono">
                {reconciliation.counts.batch_mismatch_count}
              </p>
            </div>
          </div>
        )}
      </div>

      <div className="grid lg:grid-cols-2 gap-6">
        <div className="glass-card p-6">
          <div className="flex items-center gap-2 mb-4">
            <Database className="w-4 h-4 text-[#005A9C]" />
            <h3 className="text-base font-bold text-[#1B365D]">
              Riwayat Eksekusi Batch (etl_audit_log)
            </h3>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full text-left border-collapse text-xs">
              <thead>
                <tr className="border-b border-[#D8ECF4] text-[#475569]">
                  <th className="py-2 pr-2">Batch ID</th>
                  <th className="py-2 px-2">Masuk</th>
                  <th className="py-2 px-2">Diperkaya</th>
                  <th className="py-2 px-2">Merged</th>
                  <th className="py-2 px-2">Ditolak</th>
                  <th className="py-2 pl-2 text-right">DQ Avg</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[#EEF6FA]">
                {(auditData?.runs || []).slice(0, 8).map((run) => (
                  <tr key={run.run_id}>
                    <td className="py-2.5 pr-2 font-mono font-semibold text-[#005A9C]">
                      {run.batch_id}
                    </td>
                    <td className="py-2.5 px-2 font-mono">{run.rows_in}</td>
                    <td className="py-2.5 px-2 font-mono text-[#15803D]">{run.rows_enriched}</td>
                    <td className="py-2.5 px-2 font-mono">{run.rows_merged}</td>
                    <td className="py-2.5 px-2 font-mono text-[#B91C1C]">{run.rows_rejected}</td>
                    <td className="py-2.5 pl-2 text-right font-mono font-bold text-[#1B365D]">
                      {run.avg_dq_score}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="glass-card p-6">
          <div className="flex items-center gap-2 mb-4">
            <ShieldAlert className="w-4 h-4 text-[#B91C1C]" />
            <h3 className="text-base font-bold text-[#1B365D]">
              Karantina Anomali (rejected_records)
            </h3>
          </div>
          <div className="space-y-2.5 max-h-72 overflow-y-auto pr-1">
            {(auditData?.rejected_records || []).map((rej) => (
              <div
                key={rej.reject_id}
                className="p-3 rounded-xl bg-[#FEF2F2]/70 border border-[#FECACA] text-xs"
              >
                <div className="flex items-center justify-between font-semibold text-[#991B1B]">
                  <span>
                    {rej.source_id} - {rej.nama_usaha}
                  </span>
                  <span className="font-mono text-[11px]">{rej.failed_rule}</span>
                </div>
                <p className="text-[#7F1D1D] mt-1">{rej.raw_reason}</p>
              </div>
            ))}
            {(!auditData || auditData.rejected_records.length === 0) && (
              <div className="flex items-center gap-2 text-xs text-[#15803D] py-4">
                <CheckCircle2 className="w-4 h-4" />
                <span>Tidak ada record yang ditolak.</span>
              </div>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
