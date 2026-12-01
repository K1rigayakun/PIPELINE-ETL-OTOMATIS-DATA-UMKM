"use client";

import {
  Area,
  AreaChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import type { DqMetricsSnapshot } from "@/lib/types";

interface DqTrendChartProps {
  trends: DqMetricsSnapshot[];
}

export function DqTrendChart({ trends }: DqTrendChartProps) {
  const chartData = trends.map((t, index) => ({
    label: `B-${String(index + 1).padStart(2, "0")}`,
    batch_id: t.batch_id,
    raw: t.raw_completeness_pct,
    clean: t.avg_dq_score,
    phone: t.phone_validity_pct,
  }));

  const latest = chartData[chartData.length - 1];

  return (
    <div className="glass-card p-6 h-full flex flex-col justify-between">
      <div className="flex flex-wrap items-center justify-between gap-3 mb-5">
        <div>
          <h3 className="text-base sm:text-lg font-semibold text-[#1B365D]">
            Tren Rata-Rata Data Quality Score per Batch
          </h3>
          <p className="text-xs text-[#475569] mt-0.5">
            Perbandingan kelengkapan data mentah (MongoDB) vs golden record sesudah ETL (PostgreSQL)
          </p>
        </div>
        <div className="flex items-center gap-4 text-xs">
          <span className="flex items-center gap-1.5 text-[#475569]">
            <span className="w-3 h-0.5 border-t-2 border-dashed border-[#60C1E5]" />
            Raw ({latest ? `${latest.raw}%` : "--"})
          </span>
          <span className="flex items-center gap-1.5 font-semibold text-[#005A9C]">
            <span className="w-3 h-3 rounded-full bg-[#005A9C]" />
            Sesudah ETL ({latest ? `${latest.clean}` : "--"})
          </span>
        </div>
      </div>

      <div className="h-72 w-full">
        <ResponsiveContainer width="100%" height="100%">
          <AreaChart data={chartData} margin={{ top: 10, right: 12, left: -16, bottom: 0 }}>
            <defs>
              <linearGradient id="cleanDqGradient" x1="0" y1="0" x2="0" y2="1">
                <stop offset="5%" stopColor="#005A9C" stopOpacity={0.28} />
                <stop offset="95%" stopColor="#A0E0EF" stopOpacity={0.03} />
              </linearGradient>
            </defs>
            <CartesianGrid strokeDasharray="4 4" stroke="#E2EEF5" vertical={false} />
            <XAxis
              dataKey="label"
              tick={{ fontSize: 12, fill: "#475569" }}
              axisLine={{ stroke: "#D8ECF4" }}
              tickLine={false}
            />
            <YAxis
              domain={[50, 100]}
              tick={{ fontSize: 12, fill: "#475569" }}
              axisLine={false}
              tickLine={false}
            />
            <Tooltip
              contentStyle={{
                backgroundColor: "rgba(255,255,255,0.96)",
                border: "1px solid #A0E0EF",
                borderRadius: "12px",
                boxShadow: "0 8px 24px rgba(27, 54, 93, 0.12)",
                fontSize: "12px",
              }}
              formatter={(value: number, name: string) => {
                if (name === "clean") return [`${value} / 100`, "Sesudah ETL (DQ Score)"];
                if (name === "raw") return [`${value}%`, "Raw Completeness"];
                return [value, name];
              }}
              labelFormatter={(label, payload) => {
                const batchId = payload?.[0]?.payload?.batch_id;
                return batchId ? `${label} (${batchId})` : String(label);
              }}
            />
            <Area
              type="monotone"
              dataKey="raw"
              stroke="#60C1E5"
              strokeWidth={2.2}
              strokeDasharray="6 4"
              fill="transparent"
            />
            <Area
              type="monotone"
              dataKey="clean"
              stroke="#005A9C"
              strokeWidth={3}
              fill="url(#cleanDqGradient)"
              activeDot={{ r: 5, fill: "#1B365D", stroke: "#A0E0EF", strokeWidth: 2 }}
            />
          </AreaChart>
        </ResponsiveContainer>
      </div>
    </div>
  );
}
