"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { ArchitectureView } from "@/components/ArchitectureView";
import { DqTrendChart } from "@/components/DqTrendChart";
import { HeroHeader } from "@/components/HeroHeader";
import { KpiCards } from "@/components/KpiCards";
import { LiveLogTable } from "@/components/LiveLogTable";
import { Navbar, type DashboardTab } from "@/components/Navbar";
import { OrchestratorView } from "@/components/OrchestratorView";
import { SectorAndSourcePanel } from "@/components/SectorAndSourcePanel";
import { UmkmDirectoryView } from "@/components/UmkmDirectoryView";
import { apiClient, WS_URL } from "@/lib/api";
import type {
  ArchitectureSummary,
  AuditRunsResponse,
  DashboardOverview,
  DashboardSectors,
  DqMetricsSnapshot,
  EtlStatusResponse,
  LiveLogItem,
  ReconciliationReport,
} from "@/lib/types";

export default function HomePage() {
  const [activeTab, setActiveTab] = useState<DashboardTab>("overview");
  const [overview, setOverview] = useState<DashboardOverview | null>(null);
  const [trends, setTrends] = useState<DqMetricsSnapshot[]>([]);
  const [sectors, setSectors] = useState<DashboardSectors | null>(null);
  const [logs, setLogs] = useState<LiveLogItem[]>([]);
  const [etlStatus, setEtlStatus] = useState<EtlStatusResponse | null>(null);
  const [auditData, setAuditData] = useState<AuditRunsResponse | null>(null);
  const [architecture, setArchitecture] = useState<ArchitectureSummary | null>(null);
  const [reconciliation, setReconciliation] = useState<ReconciliationReport | null>(null);

  const [statusFilter, setStatusFilter] = useState("ALL");
  const [searchQuery, setSearchQuery] = useState("");
  const [selectedUmkmId, setSelectedUmkmId] = useState<string | null>(null);

  const [wsConnected, setWsConnected] = useState(false);
  const [isTriggering, setIsTriggering] = useState(false);
  const [bannerMsg, setBannerMsg] = useState<string | null>(null);
  const [refreshTick, setRefreshTick] = useState(0);
  const isPollingRef = useRef(false);

  const loadLiveTelemetry = useCallback(async () => {
    if (isPollingRef.current) return;
    isPollingRef.current = true;
    try {
      const [ov, tr, sec, lg, etl, aud] = await Promise.all([
        apiClient.getOverview(),
        apiClient.getTrends(12),
        apiClient.getSectors(),
        apiClient.getLogs(statusFilter, searchQuery, 40),
        apiClient.getEtlStatus(),
        apiClient.getAuditRuns(15),
      ]);
      setOverview(ov);
      setTrends(tr);
      setSectors(sec);
      setLogs(lg);
      setEtlStatus(etl);
      setAuditData(aud);
    } catch (err) {
      console.error("Gagal memuat data dasbor:", err);
    } finally {
      isPollingRef.current = false;
    }
  }, [statusFilter, searchQuery]);

  const refreshReconciliation = useCallback(async () => {
    try {
      const recon = await apiClient.getReconciliation();
      setReconciliation(recon);
    } catch (err) {
      console.error("Gagal memuat rekonsiliasi lintas DB:", err);
    }
  }, []);

  useEffect(() => {
    apiClient.getArchitecture().then(setArchitecture).catch(console.error);
  }, []);

  useEffect(() => {
    loadLiveTelemetry();
  }, [loadLiveTelemetry, refreshTick]);

  useEffect(() => {
    if (activeTab === "orchestrator") {
      refreshReconciliation();
    }
  }, [activeTab, refreshReconciliation]);

  // Real-time WebSocket stream with automatic REST polling fallback (per Proposal Section F)
  useEffect(() => {
    let ws: WebSocket | null = null;
    let alive = true;

    try {
      ws = new WebSocket(WS_URL);
      ws.onopen = () => {
        if (alive) setWsConnected(true);
      };
      ws.onmessage = (event) => {
        if (!alive) return;
        try {
          const payload = JSON.parse(event.data);
          if (payload.overview) {
            setOverview(payload.overview);
          }
          if (payload.event === "batch_completed") {
            setRefreshTick((n) => n + 1);
          }
        } catch {
          // ignore malformed heartbeat messages
        }
      };
      ws.onclose = () => {
        if (alive) setWsConnected(false);
      };
      ws.onerror = () => {
        if (alive) setWsConnected(false);
      };
    } catch {
      setWsConnected(false);
    }

    const pollTimer = setInterval(() => {
      loadLiveTelemetry();
    }, 4000);

    return () => {
      alive = false;
      clearInterval(pollTimer);
      if (ws && ws.readyState === WebSocket.OPEN) {
        ws.close();
      }
    };
  }, [loadLiveTelemetry]);

  const handleTriggerBatch = async (
    batchSize = 6,
    sourceMode: "mixed" | "kki_bi" | "satu_data" = "mixed"
  ) => {
    setIsTriggering(true);
    try {
      const res = await apiClient.triggerEtlBatch(batchSize, sourceMode);
      setBannerMsg(res.message);
      setRefreshTick((n) => n + 1);
      setTimeout(() => setBannerMsg(null), 5000);
    } catch (err) {
      setBannerMsg(err instanceof Error ? err.message : "Gagal memicu micro-batch");
    } finally {
      setIsTriggering(false);
    }
  };

  const handleToggleScheduler = async (enabled: boolean, intervalSeconds?: number) => {
    try {
      const updated = await apiClient.toggleScheduler(enabled, intervalSeconds);
      setEtlStatus(updated);
      setBannerMsg(
        updated.scheduler_enabled
          ? `APScheduler diaktifkan (interval ${updated.interval_seconds} detik)`
          : "APScheduler dijeda oleh operator"
      );
      setTimeout(() => setBannerMsg(null), 4000);
    } catch (err) {
      console.error(err);
    }
  };

  const handleInspectUmkm = (idUmkm: string) => {
    setSelectedUmkmId(idUmkm);
    setActiveTab("directory");
  };

  return (
    <div className="min-h-screen flex flex-col">
      <Navbar
        activeTab={activeTab}
        onTabChange={setActiveTab}
        wsConnected={wsConnected}
        isTriggering={isTriggering}
        onTriggerBatch={() => handleTriggerBatch(6, "mixed")}
      />

      <HeroHeader overview={overview} etlStatus={etlStatus} />

      <main className="flex-1 max-w-7xl w-full mx-auto px-4 sm:px-6 lg:px-8 py-6 space-y-6">
        {bannerMsg && (
          <div className="px-4 py-2.5 rounded-xl bg-[#1B365D] text-white text-xs sm:text-sm font-medium flex items-center justify-between shadow-sm">
            <span>{bannerMsg}</span>
            <button
              type="button"
              onClick={() => setBannerMsg(null)}
              className="text-[#A0E0EF] hover:text-white text-xs font-semibold cursor-pointer"
            >
              Tutup
            </button>
          </div>
        )}

        {activeTab === "overview" && (
          <div className="space-y-6">
            <KpiCards overview={overview} />
            <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
              <div className="lg:col-span-2">
                <DqTrendChart trends={trends} />
              </div>
              <div>
                <SectorAndSourcePanel data={sectors} />
              </div>
            </div>
            <LiveLogTable
              logs={logs}
              statusFilter={statusFilter}
              searchQuery={searchQuery}
              onStatusFilterChange={setStatusFilter}
              onSearchQueryChange={setSearchQuery}
              onInspectUmkm={handleInspectUmkm}
            />
          </div>
        )}

        {activeTab === "directory" && (
          <UmkmDirectoryView
            selectedId={selectedUmkmId}
            onSelectId={setSelectedUmkmId}
            refreshTick={refreshTick}
          />
        )}

        {activeTab === "orchestrator" && (
          <OrchestratorView
            etlStatus={etlStatus}
            auditData={auditData}
            reconciliation={reconciliation}
            isTriggering={isTriggering}
            onTriggerCustom={handleTriggerBatch}
            onToggleScheduler={handleToggleScheduler}
            onRefreshReconciliation={refreshReconciliation}
          />
        )}

        {activeTab === "architecture" && <ArchitectureView architecture={architecture} />}
      </main>

      <footer className="bg-[#1B365D] text-white mt-10 py-6">
        <div className="max-w-7xl mx-auto px-4 sm:px-6 lg:px-8 flex flex-col sm:flex-row items-center justify-between gap-3 text-xs text-[#A0E0EF]">
          <div>
            <span className="font-semibold text-white">UMKM DataPulse</span> - Capstone Manajemen
            Sistem Basis Data D3 Teknik Informatika USU
          </div>
          <div>
            Arsitektur Basis Data Hibrida &amp; Pipeline ETL Otomatis Data UMKM
          </div>
        </div>
      </footer>
    </div>
  );
}
