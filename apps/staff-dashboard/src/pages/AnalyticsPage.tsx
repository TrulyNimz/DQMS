import { useQuery } from "@tanstack/react-query";
import type { QueueAnalyticsSummary } from "@dqms/shared-types";
import { api } from "../utils/api";
import { format, subDays } from "date-fns";

function StatCard({
  label,
  value,
  sub,
}: {
  label: string;
  value: string | number;
  sub?: string;
}) {
  return (
    <div className="bg-white rounded-xl border border-gray-200 p-5">
      <p className="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">
        {label}
      </p>
      <p className="text-2xl font-bold text-gray-900">{value}</p>
      {sub && <p className="text-xs text-gray-400 mt-1">{sub}</p>}
    </div>
  );
}

export default function AnalyticsPage() {
  const today = format(new Date(), "yyyy-MM-dd");
  const weekAgo = format(subDays(new Date(), 7), "yyyy-MM-dd");

  const { data: summary, isLoading } = useQuery<QueueAnalyticsSummary>({
    queryKey: ["analytics-summary", today],
    queryFn: () =>
      api.get<QueueAnalyticsSummary>(
        `/analytics/summary?from=${weekAgo}&to=${today}`
      ),
    staleTime: 60_000,
  });

  if (isLoading) {
    return (
      <div className="p-6 text-center text-gray-400">Loading analytics...</div>
    );
  }

  if (!summary) {
    return (
      <div className="p-6 text-center text-gray-400">No data available</div>
    );
  }

  const avgWaitMin = Math.round((summary.avgWaitSeconds ?? 0) / 60);
  const avgServiceMin = Math.round((summary.avgServiceSeconds ?? 0) / 60);

  return (
    <div className="p-6 space-y-6">
      <h1 className="text-xl font-semibold text-gray-900">Analytics</h1>

      <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
        <StatCard
          label="Total Tokens"
          value={summary.totalTokens}
          sub="Last 7 days"
        />
        <StatCard
          label="Served"
          value={summary.servedTokens}
          sub={`${Math.round(
            (summary.servedTokens / (summary.totalTokens || 1)) * 100
          )}% rate`}
        />
        <StatCard
          label="Avg Wait"
          value={`${avgWaitMin}m`}
          sub="Minutes per customer"
        />
        <StatCard
          label="SLA Compliance"
          value={`${summary.slaCompliancePercent ?? 0}%`}
          sub={`${summary.slaBreaches ?? 0} breaches`}
        />
      </div>

      <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
        <StatCard
          label="No-shows"
          value={summary.noShowTokens}
          sub={`${Math.round(
            (summary.noShowTokens / (summary.totalTokens || 1)) * 100
          )}% rate`}
        />
        <StatCard
          label="Avg Service Time"
          value={`${avgServiceMin}m`}
          sub="Per completed token"
        />
        <StatCard
          label="Throughput"
          value={summary.throughputPerHour?.toFixed(1) ?? "—"}
          sub="Tokens per hour"
        />
        <StatCard
          label="Cancelled"
          value={summary.cancelledTokens}
          sub="Abandoned tokens"
        />
      </div>
    </div>
  );
}
