import type {
  ArchitectureSummary,
  AuditRunsResponse,
  DashboardOverview,
  DashboardSectors,
  DqMetricsSnapshot,
  EtlStatusResponse,
  HealthResponse,
  LiveLogItem,
  ReconciliationReport,
  UmkmDetailResponse,
  UmkmListResponse,
} from "./types";

const API_BASE =
  process.env.NEXT_PUBLIC_API_BASE_URL?.replace(/\/$/, "") || "http://localhost:8000";

export const WS_URL =
  process.env.NEXT_PUBLIC_WS_URL ||
  API_BASE.replace(/^http/, "ws") + "/ws/live";

async function fetchJson<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_BASE}${path}`, {
    ...init,
    headers: {
      "Content-Type": "application/json",
      ...(init?.headers || {}),
    },
    cache: "no-store",
  });
  if (!res.ok) {
    const body = await res.text();
    throw new Error(`API ${path} gagal (${res.status}): ${body}`);
  }
  return (await res.json()) as T;
}

export const apiClient = {
  getHealth: () => fetchJson<HealthResponse>("/api/v1/health"),
  getOverview: () => fetchJson<DashboardOverview>("/api/v1/dashboard/overview"),
  getTrends: (limit = 12) =>
    fetchJson<DqMetricsSnapshot[]>(`/api/v1/dashboard/trends?limit=${limit}`),
  getSectors: () => fetchJson<DashboardSectors>("/api/v1/dashboard/sectors"),
  getLogs: (status = "ALL", search = "", limit = 40) => {
    const params = new URLSearchParams({ status, search, limit: String(limit) });
    return fetchJson<LiveLogItem[]>(`/api/v1/dashboard/logs?${params.toString()}`);
  },
  listUmkm: (params: {
    search?: string;
    sector?: string;
    province?: string;
    min_dq?: number;
    limit?: number;
    offset?: number;
  }) => {
    const q = new URLSearchParams();
    if (params.search) q.set("search", params.search);
    if (params.sector && params.sector !== "ALL") q.set("sector", params.sector);
    if (params.province && params.province !== "ALL") q.set("province", params.province);
    if (params.min_dq) q.set("min_dq", String(params.min_dq));
    q.set("limit", String(params.limit ?? 50));
    q.set("offset", String(params.offset ?? 0));
    return fetchJson<UmkmListResponse>(`/api/v1/umkm?${q.toString()}`);
  },
  getUmkmDetail: (idUmkm: string) =>
    fetchJson<UmkmDetailResponse>(`/api/v1/umkm/${encodeURIComponent(idUmkm)}`),
  getEtlStatus: () => fetchJson<EtlStatusResponse>("/api/v1/etl/status"),
  triggerEtlBatch: (batchSize = 6, sourceMode: "mixed" | "kki_bi" | "satu_data" = "mixed") =>
    fetchJson<{ message: string }>("/api/v1/etl/trigger", {
      method: "POST",
      body: JSON.stringify({ batch_size: batchSize, source_mode: sourceMode }),
    }),
  toggleScheduler: (enabled: boolean, intervalSeconds?: number) =>
    fetchJson<EtlStatusResponse>("/api/v1/etl/scheduler/toggle", {
      method: "POST",
      body: JSON.stringify({
        enabled,
        ...(intervalSeconds ? { interval_seconds: intervalSeconds } : {}),
      }),
    }),
  getAuditRuns: (limit = 20) =>
    fetchJson<AuditRunsResponse>(`/api/v1/audit/runs?limit=${limit}`),
  getArchitecture: () => fetchJson<ArchitectureSummary>("/api/v1/architecture/summary"),
  getReconciliation: () => fetchJson<ReconciliationReport>("/api/v1/qa/reconcile"),
  getBackupZipUrl: () => `${API_BASE}/api/v1/export/backup`,
};
