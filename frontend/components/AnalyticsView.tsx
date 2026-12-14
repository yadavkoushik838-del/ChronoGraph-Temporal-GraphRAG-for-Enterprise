"use client";

import React, { useEffect, useState } from "react";
import { BarChart3, Layers, Loader2, Sparkles } from "lucide-react";
import { summarizeScope } from "../lib/api";
import type { AnalyticsData, SummarizeResponse } from "../lib/types";

interface AnalyticsViewProps {
  analytics: AnalyticsData | null;
  initialScope?: {
    targetType: "person" | "technology" | "project" | "period" | "community";
    targetName?: string;
  } | null;
}

export function AnalyticsView({ analytics, initialScope }: AnalyticsViewProps) {
  const [targetType, setTargetType] = useState<
    "person" | "technology" | "project" | "period" | "community"
  >(initialScope?.targetType || "technology");
  const [targetName, setTargetName] = useState(initialScope?.targetName || "GCP");
  const [startDate, setStartDate] = useState("2023-01-01");
  const [endDate, setEndDate] = useState("2024-04-01");
  const [communityId, setCommunityId] = useState<number>(0);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [summary, setSummary] = useState<SummarizeResponse | null>(null);

  useEffect(() => {
    if (initialScope) {
      setTargetType(initialScope.targetType);
      if (initialScope.targetName) setTargetName(initialScope.targetName);
    }
  }, [initialScope]);

  async function handleSummarize() {
    setLoading(true);
    setError("");
    try {
      const res = await summarizeScope({
        target_type: targetType,
        target_name:
          targetType === "period" || targetType === "community" ? undefined : targetName,
        start_date: targetType === "period" ? `${startDate}T00:00:00Z` : undefined,
        end_date: targetType === "period" ? `${endDate}T23:59:59Z` : undefined,
        community_id: targetType === "community" ? communityId : undefined,
      });
      setSummary(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Summarization failed.");
    } finally {
      setLoading(false);
    }
  }

  const relEntries = Object.entries(analytics?.relationships_by_type || {}).sort(
    (a, b) => b[1] - a[1]
  );
  const maxRel = Math.max(1, ...relEntries.map((x) => x[1]));

  return (
    <div className="space-y-6">
      {/* Real Graph Distribution Panels */}
      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        <div className="rounded-2xl border border-navy-700/80 bg-navy-900 p-5">
          <h3 className="flex items-center gap-2 font-display text-sm font-bold uppercase tracking-wider text-slate-300">
            <BarChart3 className="h-4 w-4 text-blue-400" />
            Relationship Distribution
          </h3>
          {relEntries.length === 0 ? (
            <p className="mt-4 text-xs text-slate-400">
              Ingest source records to compute live relationship type metrics.
            </p>
          ) : (
            <div className="mt-4 space-y-2.5">
              {relEntries.map(([rel, count]) => (
                <div key={rel} className="space-y-1">
                  <div className="flex justify-between text-xs">
                    <span className="font-mono text-slate-200">{rel}</span>
                    <span className="font-mono text-slate-400">{count}</span>
                  </div>
                  <div className="h-2 overflow-hidden rounded-full bg-navy-950">
                    <div
                      className="h-full rounded-full bg-gradient-to-r from-blue-600 to-cyan-400"
                      style={{ width: `${Math.max(8, (count / maxRel) * 100)}%` }}
                    />
                  </div>
                </div>
              ))}
            </div>
          )}
        </div>

        <div className="rounded-2xl border border-navy-700/80 bg-navy-900 p-5">
          <h3 className="flex items-center gap-2 font-display text-sm font-bold uppercase tracking-wider text-slate-300">
            <Layers className="h-4 w-4 text-cyan-400" />
            Detected Graph Communities
          </h3>
          {(analytics?.communities || []).length === 0 ? (
            <p className="mt-4 text-xs text-slate-400">
              No connected graph communities detected yet.
            </p>
          ) : (
            <div className="mt-4 space-y-3">
              {(analytics?.communities || []).map((comm) => (
                <div
                  key={comm.community_id}
                  className="rounded-xl border border-navy-700 bg-navy-950/70 p-3"
                >
                  <div className="flex items-center justify-between text-xs">
                    <span className="font-semibold text-blue-300">
                      Community #{comm.community_id}
                    </span>
                    <div className="flex items-center gap-2">
                      <span className="font-mono text-slate-400">{comm.size} entities</span>
                      <button
                        type="button"
                        onClick={() => {
                          setTargetType("community");
                          setCommunityId(comm.community_id);
                        }}
                        className="rounded bg-blue-600/20 px-2 py-0.5 text-[11px] font-medium text-blue-300 hover:bg-blue-600/35"
                      >
                        Select
                      </button>
                    </div>
                  </div>
                  <div className="mt-2 flex flex-wrap gap-1">
                    {comm.members.map((m) => (
                      <span
                        key={m}
                        className="rounded-md bg-navy-800 px-2 py-0.5 text-[11px] text-slate-300"
                      >
                        {m}
                      </span>
                    ))}
                  </div>
                </div>
              ))}
            </div>
          )}
        </div>
      </div>

      {/* Module 9: Graph Community & Entity Summarization Workbench */}
      <div className="rounded-2xl border border-navy-700/80 bg-navy-900 p-6">
        <div className="flex flex-wrap items-center justify-between gap-4 border-b border-navy-800 pb-4">
          <div>
            <h3 className="flex items-center gap-2 font-display text-base font-bold text-white">
              <Sparkles className="h-4 w-4 text-cyan-400" />
              Graph Summarization Workbench
            </h3>
            <p className="mt-1 text-xs text-slate-400">
              Generate citation-backed summaries for a Person, Technology, Project, Time Period,
              or Connected Graph Community.
            </p>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <select
              value={targetType}
              onChange={(e) =>
                setTargetType(
                  e.target.value as "person" | "technology" | "project" | "period" | "community"
                )
              }
              aria-label="Summarization scope"
              className="rounded-xl border border-navy-700 bg-navy-950 px-3 py-2 text-xs text-slate-100"
            >
              <option value="person">Person&apos;s Contributions</option>
              <option value="technology">Technology Evolution</option>
              <option value="project">Project Decision History</option>
              <option value="period">Period Discussions</option>
              <option value="community">Connected Graph Community</option>
            </select>

            {targetType === "period" ? (
              <div className="flex items-center gap-2 text-xs">
                <input
                  type="date"
                  value={startDate}
                  onChange={(e) => setStartDate(e.target.value)}
                  className="rounded-xl border border-navy-700 bg-navy-950 px-2.5 py-2 text-xs text-slate-100"
                />
                <span className="text-slate-400">to</span>
                <input
                  type="date"
                  value={endDate}
                  onChange={(e) => setEndDate(e.target.value)}
                  className="rounded-xl border border-navy-700 bg-navy-950 px-2.5 py-2 text-xs text-slate-100"
                />
              </div>
            ) : targetType === "community" ? (
              <input
                type="number"
                min={0}
                value={communityId}
                onChange={(e) => setCommunityId(Number(e.target.value))}
                placeholder="Community ID"
                className="w-28 rounded-xl border border-navy-700 bg-navy-950 px-3 py-2 text-xs text-slate-100"
              />
            ) : (
              <input
                type="text"
                value={targetName}
                onChange={(e) => setTargetName(e.target.value)}
                placeholder={
                  targetType === "person"
                    ? "e.g. Chen, Alice, Priya"
                    : targetType === "project"
                    ? "e.g. Payments API"
                    : "e.g. GCP, Kubernetes"
                }
                className="rounded-xl border border-navy-700 bg-navy-950 px-3 py-2 text-xs text-slate-100"
              />
            )}

            <button
              type="button"
              onClick={handleSummarize}
              disabled={loading}
              className="inline-flex items-center gap-2 rounded-xl bg-blue-600 px-4 py-2 text-xs font-semibold text-white hover:bg-blue-500 disabled:opacity-50"
            >
              {loading && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
              Generate Summary
            </button>
          </div>
        </div>

        {error && (
          <div className="mt-4 rounded-xl border border-rose-500/40 bg-rose-500/10 p-3 text-xs text-rose-200">
            {error}
          </div>
        )}

        {summary && (
          <div className="mt-5 grid grid-cols-1 gap-6 lg:grid-cols-12">
            <div className="space-y-4 lg:col-span-7">
              <div className="flex items-center justify-between">
                <h4 className="font-display text-sm font-bold text-white">
                  {summary.target_label}
                </h4>
                <span className="rounded-full bg-navy-800 px-2.5 py-0.5 font-mono text-[10px] text-cyan-300">
                  {summary.synthesis_mode}
                </span>
              </div>
              <pre className="whitespace-pre-wrap rounded-xl border border-navy-700 bg-navy-950 p-4 font-sans text-xs leading-relaxed text-slate-200">
                {summary.summary}
              </pre>
              {summary.entities_involved.length > 0 && (
                <div className="flex flex-wrap gap-1.5">
                  {summary.entities_involved.map((e) => (
                    <span
                      key={e}
                      className="rounded-md bg-navy-800 px-2 py-0.5 text-[11px] text-blue-300"
                    >
                      {e}
                    </span>
                  ))}
                </div>
              )}
            </div>

            <div className="space-y-3 lg:col-span-5">
              <h4 className="text-xs font-bold uppercase tracking-wider text-slate-400">
                Underlying Record Citations ({summary.citations.length})
              </h4>
              <div className="max-h-[360px] space-y-2 overflow-y-auto pr-1">
                {summary.citations.map((c) => (
                  <div
                    key={c.source_id}
                    className="rounded-xl border border-navy-700 bg-navy-950/70 p-3 text-xs"
                  >
                    <div className="flex justify-between font-mono text-[10px] text-blue-300">
                      <span>{c.source_id}</span>
                      <span>{c.timestamp.slice(0, 10)}</span>
                    </div>
                    <p className="mt-1 text-slate-300">{c.excerpt}</p>
                  </div>
                ))}
              </div>
            </div>
          </div>
        )}
      </div>
    </div>
  );
}
