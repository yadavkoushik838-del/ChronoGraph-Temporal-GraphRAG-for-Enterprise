"use client";

import React, { useState } from "react";
import {
  Activity,
  ArrowRight,
  Clock,
  Cpu,
  Database,
  FileText,
  GitBranch,
  History,
  MessageSquare,
  Network,
  Sparkles,
  Upload,
} from "lucide-react";
import type { AnalyticsData, HealthStatus, IngestResponse, NavSection } from "../lib/types";
import { ingestSample } from "../lib/api";

interface DashboardViewProps {
  analytics: AnalyticsData | null;
  health: HealthStatus | null;
  loading: boolean;
  onRefresh: () => Promise<void>;
  onNavigate: (tab: NavSection) => void;
  onOpenInvestigation: (sessionId: string) => void;
  onAskSample: (question: string) => void;
}

export function DashboardView({
  analytics,
  health,
  loading,
  onRefresh,
  onNavigate,
  onOpenInvestigation,
  onAskSample,
}: DashboardViewProps) {
  const [ingesting, setIngesting] = useState(false);
  const [ingestFeedback, setIngestFeedback] = useState<string>("");
  const [ingestError, setIngestError] = useState<string>("");

  const totals = analytics?.totals || health?.totals || {
    source_records: 0,
    synthetic_records: 0,
    extracted_entities: 0,
    graph_relationships: 0,
    historical_events: 0,
    communities: 0,
  };
  const syntheticCount = totals.synthetic_records ?? 0;

  async function handleSampleIngest(mode: "heuristic" | "auto") {
    setIngesting(true);
    setIngestError("");
    setIngestFeedback("");
    try {
      const res: IngestResponse = await ingestSample({
        include_all: true,
        extraction_mode: mode,
      });
      setIngestFeedback(
        `Ingested ${res.records_valid} new records (${res.records_duplicates} skipped duplicates), extracted ${res.entities_extracted} entities and ${res.relationships_extracted} temporal relationships (${res.extraction_mode}).`
      );
      await onRefresh();
    } catch (err) {
      setIngestError(err instanceof Error ? err.message : "Ingestion failed");
    } finally {
      setIngesting(false);
    }
  }

  const maxEntityCount = Math.max(
    1,
    ...Object.values(analytics?.entities_by_type || { empty: 1 })
  );
  const maxMonthCount = Math.max(
    1,
    ...(analytics?.monthly_activity || []).map((m) => m.count)
  );

  return (
    <div className="space-y-6">
      {/* Hero / Ingestion Callout */}
      <div className="rounded-2xl border border-navy-700/80 bg-gradient-to-br from-navy-900 via-navy-850 to-navy-900 p-6 shadow-xl">
        <div className="flex flex-col gap-5 lg:flex-row lg:items-center lg:justify-between">
          <div>
            <div className="flex flex-wrap items-center gap-2">
              <div className="inline-flex items-center gap-2 rounded-full border border-blue-400/30 bg-blue-500/10 px-3 py-1 text-xs font-medium text-blue-300">
                <Sparkles className="h-3.5 w-3.5" />
                Enterprise Forensic Intelligence
              </div>
              {syntheticCount > 0 && (
                <div className="inline-flex items-center gap-1.5 rounded-full border border-amber-400/40 bg-amber-500/10 px-3 py-1 text-xs font-semibold text-amber-200">
                  Synthetic Demo Dataset Active ({syntheticCount} of {totals.source_records} records)
                </div>
              )}
            </div>
            <h2 className="mt-3 font-display text-2xl font-bold text-white">
              ChronoGraph Command Center
            </h2>
            <p className="mt-1 max-w-2xl text-sm text-slate-300">
              Trace why architectural decisions happened across Slack threads, GitHub commits &amp; PRs,
              and Jira records with verifiable chronological citations.
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-3">
            <button
              onClick={() => handleSampleIngest("heuristic")}
              disabled={ingesting}
              className="inline-flex items-center gap-2 rounded-xl bg-blue-600 px-4 py-2.5 text-sm font-semibold text-white shadow-lg shadow-blue-600/20 transition hover:bg-blue-500 disabled:opacity-50"
            >
              <Upload className="h-4 w-4" />
              {ingesting ? "Ingesting Corpus..." : "Ingest Sample Corpus"}
            </button>
            {health?.ollama_available && (
              <button
                onClick={() => handleSampleIngest("auto")}
                disabled={ingesting}
                className="inline-flex items-center gap-2 rounded-xl border border-cyan-400/40 bg-cyan-500/10 px-4 py-2.5 text-sm font-semibold text-cyan-200 transition hover:bg-cyan-500/20 disabled:opacity-50"
              >
                <Cpu className="h-4 w-4" />
                Extract via Ollama ({health.ollama_model})
              </button>
            )}
            <button
              onClick={() => onNavigate("chat")}
              className="inline-flex items-center gap-2 rounded-xl border border-navy-600 bg-navy-800 px-4 py-2.5 text-sm font-semibold text-slate-200 transition hover:border-blue-400/50 hover:text-white"
            >
              <MessageSquare className="h-4 w-4" />
              Start Investigation
            </button>
          </div>
        </div>

        {ingestFeedback && (
          <div className="mt-4 rounded-xl border border-emerald-500/30 bg-emerald-500/10 px-4 py-3 text-xs text-emerald-200">
            {ingestFeedback}
          </div>
        )}
        {ingestError && (
          <div className="mt-4 rounded-xl border border-rose-500/30 bg-rose-500/10 px-4 py-3 text-xs text-rose-200">
            {ingestError}
          </div>
        )}
      </div>

      {/* Live KPI Cards (strictly backed by backend data) */}
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        <MetricCard
          label="Total Source Records"
          value={loading ? "—" : String(totals.source_records)}
          sublabel={
            syntheticCount > 0
              ? `${syntheticCount} synthetic sample · ${Math.max(0, totals.source_records - syntheticCount)} live/custom`
              : "Slack, GitHub, Jira records"
          }
          icon={<FileText className="h-5 w-5 text-blue-400" />}
          onClick={() => onNavigate("sources")}
        />
        <MetricCard
          label="Extracted Entities"
          value={loading ? "—" : String(totals.extracted_entities)}
          sublabel="People, Tech, Projects, Decisions"
          icon={<Network className="h-5 w-5 text-cyan-400" />}
          onClick={() => onNavigate("graph")}
        />
        <MetricCard
          label="Graph Relationships"
          value={loading ? "—" : String(totals.graph_relationships)}
          sublabel="Timestamped knowledge triples"
          icon={<GitBranch className="h-5 w-5 text-indigo-400" />}
          onClick={() => onNavigate("graph")}
        />
        <MetricCard
          label="Historical Events"
          value={loading ? "—" : String(totals.historical_events)}
          sublabel="Chronological timeline nodes"
          icon={<History className="h-5 w-5 text-amber-400" />}
          onClick={() => onNavigate("timeline")}
        />
      </div>

      {/* Infrastructure Connectivity + Quick Forensic Queries */}
      <div className="grid grid-cols-1 gap-6 lg:grid-cols-3">
        <div className="rounded-2xl border border-navy-700/80 bg-navy-900 p-5">
          <h3 className="flex items-center gap-2 font-display text-sm font-bold uppercase tracking-wider text-slate-300">
            <Database className="h-4 w-4 text-blue-400" />
            Platform Telemetry
          </h3>
          <div className="mt-4 space-y-3 text-sm">
            <div className="flex items-center justify-between rounded-xl border border-navy-700 bg-navy-950/60 px-3.5 py-2.5">
              <span className="text-slate-300">Neo4j Graph DB</span>
              <span
                className={`rounded-full px-2.5 py-0.5 text-xs font-semibold ${
                  health?.neo4j_available
                    ? "bg-emerald-500/20 text-emerald-300"
                    : "bg-amber-500/20 text-amber-300"
                }`}
              >
                {health?.neo4j_available ? "Connected" : "Demo Graph Mode"}
              </span>
            </div>
            <div className="flex items-center justify-between rounded-xl border border-navy-700 bg-navy-950/60 px-3.5 py-2.5">
              <span className="text-slate-300">Ollama Local LLM</span>
              <span
                className={`rounded-full px-2.5 py-0.5 text-xs font-semibold ${
                  health?.ollama_available
                    ? "bg-emerald-500/20 text-emerald-300"
                    : "bg-slate-600/30 text-slate-300"
                }`}
              >
                {health?.ollama_available
                  ? health.ollama_model || "Ready"
                  : "Heuristic Fallback"}
              </span>
            </div>
            <div className="flex items-center justify-between rounded-xl border border-navy-700 bg-navy-950/60 px-3.5 py-2.5">
              <span className="text-slate-300">Graph Communities</span>
              <span className="font-mono text-xs font-semibold text-blue-300">
                {totals.communities ?? 0} detected
              </span>
            </div>
          </div>
          {!health?.neo4j_available && (
            <p className="mt-3 text-xs leading-relaxed text-amber-200/80">
              Neo4j is not active on localhost; ChronoGraph is running in verified in-memory
              temporal graph mode using your actual ingested records.
            </p>
          )}
        </div>

        {/* Entity Breakdown */}
        <div className="rounded-2xl border border-navy-700/80 bg-navy-900 p-5">
          <h3 className="flex items-center gap-2 font-display text-sm font-bold uppercase tracking-wider text-slate-300">
            <Activity className="h-4 w-4 text-cyan-400" />
            Entity Breakdown
          </h3>
          {Object.keys(analytics?.entities_by_type || {}).length === 0 ? (
            <div className="mt-6 text-xs text-slate-400">
              No entities extracted yet. Click &ldquo;Ingest Sample Corpus&rdquo; above to populate
              the knowledge graph.
            </div>
          ) : (
            <div className="mt-4 space-y-2.5">
              {Object.entries(analytics?.entities_by_type || {})
                .sort((a, b) => b[1] - a[1])
                .map(([type, count]) => (
                  <div key={type} className="space-y-1">
                    <div className="flex justify-between text-xs">
                      <span className="font-medium text-slate-200">{type}</span>
                      <span className="font-mono text-slate-400">{count}</span>
                    </div>
                    <div className="h-1.5 overflow-hidden rounded-full bg-navy-950">
                      <div
                        className="h-full rounded-full bg-gradient-to-r from-blue-500 to-cyan-400"
                        style={{ width: `${Math.max(6, (count / maxEntityCount) * 100)}%` }}
                      />
                    </div>
                  </div>
                ))}
            </div>
          )}
        </div>

        {/* Monthly Temporal Density */}
        <div className="rounded-2xl border border-navy-700/80 bg-navy-900 p-5">
          <h3 className="flex items-center gap-2 font-display text-sm font-bold uppercase tracking-wider text-slate-300">
            <Clock className="h-4 w-4 text-indigo-400" />
            Chronological Record Density
          </h3>
          {(analytics?.monthly_activity || []).length === 0 ? (
            <div className="mt-6 text-xs text-slate-400">
              Timeline density appears once records with normalized timestamps are ingested.
            </div>
          ) : (
            <div className="mt-4 space-y-2">
              {(analytics?.monthly_activity || []).slice(-8).map((item) => (
                <div key={item.month} className="flex items-center gap-3 text-xs">
                  <span className="w-16 font-mono text-slate-400">{item.month}</span>
                  <div className="flex-1 overflow-hidden rounded-full bg-navy-950 h-2">
                    <div
                      className="h-full rounded-full bg-indigo-500"
                      style={{ width: `${Math.max(8, (item.count / maxMonthCount) * 100)}%` }}
                    />
                  </div>
                  <span className="w-5 text-right font-mono text-slate-300">{item.count}</span>
                </div>
              ))}
            </div>
          )}
        </div>
      </div>

      {/* Recent Ingestion Activity + Latest Investigations */}
      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        <div className="rounded-2xl border border-navy-700/80 bg-navy-900 p-5">
          <div className="flex items-center justify-between">
            <h3 className="font-display text-sm font-bold uppercase tracking-wider text-slate-300">
              Recent Ingestion Activity
            </h3>
            <button
              onClick={() => onNavigate("sources")}
              className="text-xs font-medium text-blue-400 hover:text-blue-300"
            >
              Browse sources →
            </button>
          </div>
          {(analytics?.recent_ingestions || []).length === 0 ? (
            <p className="mt-4 text-xs text-slate-400">
              No ingestion runs recorded in this workspace yet.
            </p>
          ) : (
            <div className="mt-3 divide-y divide-navy-800">
              {(analytics?.recent_ingestions || []).slice(0, 5).map((run, i) => (
                <div key={String(run.run_id || i)} className="flex items-center justify-between py-2.5 text-xs">
                  <div>
                    <div className="font-semibold text-slate-200">
                      {String(run.dataset_name || "batch")}
                    </div>
                    <div className="text-slate-400">
                      {String(run.extraction_mode || "")} ·{" "}
                      {run.completed_at ? String(run.completed_at).slice(0, 19).replace("T", " ") : ""}
                    </div>
                  </div>
                  <div className="text-right font-mono text-blue-300">
                    +{String(run.records_valid ?? 0)} records
                    <div className="text-[11px] text-slate-400">
                      {String(run.relationships_extracted ?? 0)} rels
                    </div>
                  </div>
                </div>
              ))}
            </div>
          )}
        </div>

        <div className="rounded-2xl border border-navy-700/80 bg-navy-900 p-5">
          <div className="flex items-center justify-between">
            <h3 className="font-display text-sm font-bold uppercase tracking-wider text-slate-300">
              Latest Investigations
            </h3>
            <button
              onClick={() => onNavigate("chat")}
              className="text-xs font-medium text-blue-400 hover:text-blue-300"
            >
              Open AI Chat →
            </button>
          </div>
          {(analytics?.latest_investigations || []).length === 0 ? (
            <div className="mt-4 space-y-2">
              <p className="text-xs text-slate-400">
                No questions asked yet. Try a forensic prompt:
              </p>
              <div className="flex flex-col gap-2">
                {[
                  "Why did the company migrate from AWS to GCP?",
                  "Who proposed the migration and what concerns were raised?",
                  "What happened before and after the decision?",
                ].map((q) => (
                  <button
                    key={q}
                    onClick={() => onAskSample(q)}
                    className="flex items-center justify-between rounded-xl border border-navy-700 bg-navy-950/70 px-3 py-2 text-left text-xs text-slate-200 transition hover:border-blue-500/50"
                  >
                    <span>{q}</span>
                    <ArrowRight className="h-3.5 w-3.5 text-blue-400" />
                  </button>
                ))}
              </div>
            </div>
          ) : (
            <div className="mt-3 divide-y divide-navy-800">
              {(analytics?.latest_investigations || []).slice(0, 5).map((inv, idx) => (
                <button
                  key={`${inv.session_id}-${idx}`}
                  onClick={() => onOpenInvestigation(inv.session_id)}
                  className="flex w-full items-center justify-between py-2.5 text-left text-xs transition hover:bg-navy-850/60"
                >
                  <div className="pr-3">
                    <div className="font-medium text-slate-100 line-clamp-1">{inv.question}</div>
                    <div className="text-slate-400">
                      {inv.evidence_count} citations · {inv.synthesis_mode}
                    </div>
                  </div>
                  <ArrowRight className="h-4 w-4 shrink-0 text-blue-400" />
                </button>
              ))}
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

function MetricCard({
  label,
  value,
  sublabel,
  icon,
  onClick,
}: {
  label: string;
  value: string;
  sublabel: string;
  icon: React.ReactNode;
  onClick: () => void;
}) {
  return (
    <button
      onClick={onClick}
      className="group rounded-2xl border border-navy-700/80 bg-navy-900 p-5 text-left transition hover:border-blue-500/50 hover:bg-navy-850"
    >
      <div className="flex items-center justify-between">
        <span className="text-xs font-semibold uppercase tracking-wider text-slate-400">
          {label}
        </span>
        <div className="rounded-xl bg-navy-950 p-2">{icon}</div>
      </div>
      <div className="mt-3 font-display text-3xl font-extrabold text-white">{value}</div>
      <div className="mt-1 text-xs text-slate-400 group-hover:text-slate-300">{sublabel}</div>
    </button>
  );
}
