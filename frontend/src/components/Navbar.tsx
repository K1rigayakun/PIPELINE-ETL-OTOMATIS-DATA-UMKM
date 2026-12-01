"use client";

import {
  Activity,
  Database,
  GitBranch,
  Layers,
  LayoutDashboard,
  Play,
  RefreshCw,
  Table2,
} from "lucide-react";
import type { StorageMode } from "@/lib/types";

export type DashboardTab = "overview" | "directory" | "orchestrator" | "architecture";

interface NavbarProps {
  activeTab: DashboardTab;
  onTabChange: (tab: DashboardTab) => void;
  wsConnected: boolean;
  storageMode: StorageMode;
  isTriggering: boolean;
  onTriggerBatch: () => void;
}

const NAV_ITEMS: Array<{
  id: DashboardTab;
  label: string;
  icon: typeof LayoutDashboard;
}> = [
  { id: "overview", label: "Overview", icon: LayoutDashboard },
  { id: "directory", label: "Direktori UMKM", icon: Table2 },
  { id: "orchestrator", label: "Orkestrator ETL", icon: GitBranch },
  { id: "architecture", label: "Arsitektur", icon: Layers },
];

export function Navbar({
  activeTab,
  onTabChange,
  wsConnected,
  storageMode,
  isTriggering,
  onTriggerBatch,
}: NavbarProps) {
  return (
    <header className="sticky top-3 z-40 px-4 sm:px-6 lg:px-8">
      <nav className="glass-card max-w-7xl mx-auto px-4 sm:px-6 py-3">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-3">
            <div className="w-10 h-10 rounded-xl gradient-primary flex items-center justify-center shadow-sm">
              <Database className="w-5 h-5 text-white" strokeWidth={2.1} />
            </div>
            <div>
              <div className="flex items-center gap-2">
                <span className="text-lg font-bold tracking-tight text-[#1B365D] font-[var(--font-poppins)]">
                  UMKM DataPulse
                </span>
                <span className="hidden sm:inline-flex items-center px-2 py-0.5 rounded-full text-[11px] font-semibold bg-[#A0E0EF]/45 text-[#1B365D] border border-[#60C1E5]/40">
                  {storageMode === "hybrid" ? "Hybrid DB" : "Sandbox Mode"}
                </span>
              </div>
              <p className="text-xs text-[#475569]">
                PostgreSQL 16 + MongoDB 7 + Kafka ETL Monitor
              </p>
            </div>
          </div>

          <div className="flex items-center gap-1 bg-[#F6FAFD] p-1 rounded-xl border border-[#D8ECF4] overflow-x-auto">
            {NAV_ITEMS.map((item) => {
              const Icon = item.icon;
              const active = activeTab === item.id;
              return (
                <button
                  key={item.id}
                  type="button"
                  onClick={() => onTabChange(item.id)}
                  className={`flex items-center gap-1.5 px-3 py-1.5 rounded-lg text-xs sm:text-sm font-semibold transition-all cursor-pointer whitespace-nowrap ${
                    active
                      ? "bg-[#005A9C] text-white shadow-sm"
                      : "text-[#475569] hover:text-[#1B365D] hover:bg-white"
                  }`}
                >
                  <Icon className="w-4 h-4" />
                  <span>{item.label}</span>
                </button>
              );
            })}
          </div>

          <div className="flex items-center gap-2.5">
            <div
              className="hidden md:inline-flex items-center gap-2 px-3 py-1.5 rounded-full text-xs font-semibold border"
              style={{
                backgroundColor: wsConnected ? "rgba(22, 163, 74, 0.08)" : "rgba(0, 90, 156, 0.08)",
                borderColor: wsConnected ? "rgba(22, 163, 74, 0.25)" : "rgba(0, 90, 156, 0.22)",
                color: wsConnected ? "#15803D" : "#005A9C",
              }}
            >
              <span className="relative flex h-2 w-2">
                <span
                  className="pulse-ring absolute inline-flex h-full w-full rounded-full opacity-75"
                  style={{ backgroundColor: wsConnected ? "#16A34A" : "#60C1E5" }}
                />
                <span
                  className="relative inline-flex rounded-full h-2 w-2"
                  style={{ backgroundColor: wsConnected ? "#16A34A" : "#005A9C" }}
                />
              </span>
              <Activity className="w-3.5 h-3.5" />
              <span>{wsConnected ? "LIVE STREAM" : "POLLING 3 DETIK"}</span>
            </div>

            <button
              type="button"
              onClick={onTriggerBatch}
              disabled={isTriggering}
              className="btn-primary px-4 py-2 text-xs sm:text-sm gap-2"
            >
              {isTriggering ? (
                <RefreshCw className="w-4 h-4 animate-spin" />
              ) : (
                <Play className="w-4 h-4" />
              )}
              <span>{isTriggering ? "Memproses..." : "Picu Micro-Batch"}</span>
            </button>
          </div>
        </div>
      </nav>
    </header>
  );
}
