"use client";

import React, { useCallback, useEffect, useState } from "react";
import {
  Activity,
  CheckCircle2,
  Cpu,
  FlaskConical,
  Gauge,
  Play,
  RefreshCw,
  ShieldCheck,
} from "lucide-react";
import {
  fetchAIGatewayStatus,
  fetchAIUsage,
  fetchEvaluationDatasets,
  fetchEvaluationRunDetail,
  fetchEvaluationRuns,
  runEvaluationSuite,
  updateAIQuota,
} from "../lib/api";
import type {
  AIGatewayStatusDTO,
  AIUsageEventDTO,
  EvaluationDatasetCatalogItem,
  EvaluationRunDTO,
} from "../lib/types";

export function EvaluationsAIView() {
  const [gwStatus, setGwStatus] = useState<AIGatewayStatusDTO | null>(null);
  const [events, setEvents] = useState<AIUsageEventDTO[]>([]);
  const [datasets, setDatasets] = useState<EvaluationDatasetCatalogItem[]>([]);
  const [runs, setRuns] = useState<EvaluationRunDTO[]>([]);
  const [selectedRun, setSelectedRun] = useState<EvaluationRunDTO | null>(null);

  const [selectedDataset, setSelectedDataset] = useState("chronograph_core_forensics_v1");
  const [retrievalMode, setRetrievalMode] = useState<"hybrid" | "graph" | "vector">("hybrid");
  const [synthesisMode, setSynthesisMode] = useState<
    "auto" | "ollama" | "openai_compatible" | "heuristic"
  >("heuristic");
  const [useActiveGraph, setUseActiveGraph] = useState(false);

  const [dailyReqLimit, setDailyReqLimit] = useState(1000);
  const [dailyTokLimit, setDailyTokLimit] = useState(500000);
  const [monthlyTokLimit, setMonthlyTokLimit] = useState(10000000);
  const [hardLimit, setHardLimit] = useState(true);

  const [loading, setLoading] = useState(true);
  const [probing, setProbing] = useState(false);
  const [runningEval, setRunningEval] = useState(false);
  const [savingQuota, setSavingQuota] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  const loadAll = useCallback(async (probe = false, signal?: AbortSignal) => {
    setLoading(true);
    try {
      const [statusRes, usageRes, dsRes, runsRes] = await Promise.all([
        fetchAIGatewayStatus(probe, signal),
        fetchAIUsage(50, signal),
        fetchEvaluationDatasets(signal),
        fetchEvaluationRuns(signal),
      ]);
      if (signal?.aborted) return;
      setGwStatus(statusRes);
      setDailyReqLimit(statusRes.quota.daily_request_limit);
      setDailyTokLimit(statusRes.quota.daily_token_limit);
      setMonthlyTokLimit(statusRes.quota.monthly_token_limit);
      setHardLimit(statusRes.quota.enforce_hard_limit);

      setEvents(usageRes.events);
      setDatasets(dsRes.datasets);
      setRuns(runsRes.runs);
      if (runsRes.runs.length > 0) {
        const latestDetail = await fetchEvaluationRunDetail(
          runsRes.runs[0].eval_run_id,
          signal
        );
        if (!signal?.aborted) setSelectedRun(latestDetail);
      }
      setError(null);
    } catch (err) {
      if ((err as { name?: string })?.name === "AbortError") return;
      setError((err as Error).message || "Failed to load AI gateway and evaluations telemetry.");
    } finally {
      if (!signal?.aborted) setLoading(false);
    }
  }, []);

  useEffect(() => {
    const ctrl = new AbortController();
    loadAll(false, ctrl.signal);
    return () => ctrl.abort();
  }, [loadAll]);

  const handleProbe = async () => {
    setProbing(true);
    setError(null);
    try {
      const statusRes = await fetchAIGatewayStatus(true);
      setGwStatus(statusRes);
      setNotice("Live-probed AI providers and updated circuit states.");
    } catch (err) {
      setError((err as Error).message || "Failed to probe AI providers.");
    } finally {
      setProbing(false);
    }
  };

  const handleSaveQuota = async (e: React.FormEvent) => {
    e.preventDefault();
    setSavingQuota(true);
    setError(null);
    setNotice(null);
    try {
      const res = await updateAIQuota({
        daily_request_limit: dailyReqLimit,
        daily_token_limit: dailyTokLimit,
        monthly_token_limit: monthlyTokLimit,
        enforce_hard_limit: hardLimit,
      });
      setGwStatus((prev) =>
        prev ? { ...prev, quota: res.quota, usage: res.usage } : prev
      );
      setNotice("Saved tenant AI gateway quota limits.");
    } catch (err) {
      setError((err as Error).message || "Failed to save AI quota.");
    } finally {
      setSavingQuota(false);
    }
  };

  const handleRunEval = async () => {
    setRunningEval(true);
    setError(null);
    setNotice(null);
    try {
      const result = await runEvaluationSuite({
        dataset_name: selectedDataset,
        retrieval_mode: retrievalMode,
        synthesis_mode: synthesisMode,
        use_active_graph: useActiveGraph,
      });
      setSelectedRun(result);
      setRuns((prev) => [result, ...prev.filter((r) => r.eval_run_id !== result.eval_run_id)]);
      setNotice(
        `Evaluation ${result.eval_run_id} completed: ${result.passed_count}/${result.case_count} passed.`
      );
    } catch (err) {
      setError((err as Error).message || "Failed to execute evaluation suite.");
    } finally {
      setRunningEval(false);
    }
  };

  const handleSelectRun = async (evalRunId: string) => {
    setError(null);
    try {
      const d = await fetchEvaluationRunDetail(evalRunId);
      setSelectedRun(d);
    } catch (err) {
      setError((err as Error).message || "Unable to fetch evaluation run report.");
    }
  };

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-2xl border border-navy-700/80 bg-navy-900 p-4">
        <div>
          <h2 className="flex items-center gap-2 font-display text-lg font-bold text-white">
            <FlaskConical className="h-5 w-5 text-cyan-400" />
            AI Gateway, Quotas & GraphRAG Evaluation
          </h2>
          <p className="text-xs text-slate-400">
            Provider routing, circuit breaker health, tenant token metering, and reproducible GraphRAG benchmarks.
          </p>
        </div>
        <button
          type="button"
          onClick={handleProbe}
          disabled={probing}
          className="inline-flex items-center gap-1.5 rounded-lg border border-blue-500/40 bg-blue-500/10 px-3 py-1.5 text-xs font-medium text-blue-300 hover:bg-blue-500/20 disabled:opacity-40"
        >
          <RefreshCw className={`h-3.5 w-3.5 ${probing ? "animate-spin" : ""}`} />
          {probing ? "Probing..." : "Probe Providers"}
        </button>
      </div>

      {error && (
        <div className="rounded-xl border border-rose-500/40 bg-rose-500/10 px-4 py-2.5 text-xs text-rose-200">
          {error}
        </div>
      )}
      {notice && (
        <div className="flex items-center gap-2 rounded-xl border border-emerald-500/40 bg-emerald-500/10 px-4 py-2.5 text-xs text-emerald-200">
          <CheckCircle2 className="h-4 w-4 text-emerald-400" />
          {notice}
        </div>
      )}

      {/* AI Gateway Providers, Metering & Quotas */}
      <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
        <section className="space-y-4 rounded-2xl border border-navy-700/80 bg-navy-900 p-4 xl:col-span-7">
          <div className="flex items-center justify-between">
            <h3 className="flex items-center gap-2 font-display text-sm font-bold text-white">
              <Cpu className="h-4 w-4 text-cyan-400" />
              Provider Health & Circuit Breakers
            </h3>
            {gwStatus && (
              <span className="text-[11px] text-slate-400">
                Default: <span className="font-mono text-cyan-300">{gwStatus.default_provider}</span>
              </span>
            )}
          </div>

          {loading && !gwStatus ? (
            <p className="py-6 text-xs text-slate-400">Loading AI gateway status...</p>
          ) : gwStatus ? (
            <>
              <div className="grid gap-3 md:grid-cols-2">
                {Object.entries(gwStatus.providers).map(([name, info]) => {
                  const cb = gwStatus.circuit_breakers[name];
                  return (
                    <div
                      key={name}
                      className="rounded-xl border border-navy-700 bg-navy-950/70 p-3 text-xs"
                    >
                      <div className="flex items-center justify-between">
                        <span className="font-mono font-bold text-white">{name}</span>
                        <span
                          className={`rounded-full px-2 py-0.5 text-[10px] font-semibold uppercase ${
                            info.ready
                              ? "bg-emerald-500/15 text-emerald-300"
                              : info.configured
                              ? "bg-amber-500/15 text-amber-300"
                              : "bg-slate-700/40 text-slate-400"
                          }`}
                        >
                          {info.ready ? "ready" : info.configured ? "degraded" : "unconfigured"}
                        </span>
                      </div>
                      <div className="mt-2 space-y-1 text-[11px] text-slate-400">
                        <div>Model: {info.model || "n/a"}</div>
                        <div>
                          Circuit:{" "}
                          <span className="font-mono text-slate-200">
                            {cb?.state || "closed"}
                          </span>{" "}
                          (failures: {cb?.failure_count || 0}/{cb?.failure_threshold || 3})
                        </div>
                      </div>
                    </div>
                  );
                })}
              </div>

              {/* Usage Telemetry Summary */}
              <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
                {[
                  { label: "Today Requests", val: gwStatus.usage.today.requests },
                  { label: "Fallbacks", val: gwStatus.usage.totals.fallbacks },
                  { label: "Total Tokens", val: gwStatus.usage.totals.total_tokens },
                  { label: "Avg Latency", val: `${gwStatus.usage.totals.avg_latency_ms} ms` },
                ].map((m) => (
                  <div
                    key={m.label}
                    className="rounded-xl border border-navy-700 bg-navy-950/60 p-3"
                  >
                    <div className="text-[11px] text-slate-400">{m.label}</div>
                    <div className="mt-1 font-display text-lg font-bold text-white">
                      {m.val}
                    </div>
                  </div>
                ))}
              </div>
            </>
          ) : null}
        </section>

        {/* Quota Governance */}
        <section className="rounded-2xl border border-navy-700/80 bg-navy-900 p-4 xl:col-span-5">
          <h3 className="flex items-center gap-2 font-display text-sm font-bold text-white">
            <ShieldCheck className="h-4 w-4 text-emerald-400" />
            Workspace AI Quota Policy
          </h3>
          <form onSubmit={handleSaveQuota} className="mt-3 space-y-3 text-xs">
            <div className="grid grid-cols-2 gap-3">
              <label className="space-y-1 text-slate-300">
                <span>Daily Request Limit</span>
                <input
                  type="number"
                  min={1}
                  value={dailyReqLimit}
                  onChange={(e) => setDailyReqLimit(Number(e.target.value))}
                  className="w-full rounded-lg border border-navy-700 bg-navy-950 px-3 py-1.5 text-slate-100"
                />
              </label>
              <label className="space-y-1 text-slate-300">
                <span>Daily Token Limit</span>
                <input
                  type="number"
                  min={100}
                  value={dailyTokLimit}
                  onChange={(e) => setDailyTokLimit(Number(e.target.value))}
                  className="w-full rounded-lg border border-navy-700 bg-navy-950 px-3 py-1.5 text-slate-100"
                />
              </label>
            </div>
            <label className="block space-y-1 text-slate-300">
              <span>Monthly Token Limit</span>
              <input
                type="number"
                min={1000}
                value={monthlyTokLimit}
                onChange={(e) => setMonthlyTokLimit(Number(e.target.value))}
                className="w-full rounded-lg border border-navy-700 bg-navy-950 px-3 py-1.5 text-slate-100"
              />
            </label>
            <div className="flex items-center justify-between pt-1">
              <label className="flex items-center gap-2 text-slate-300">
                <input
                  type="checkbox"
                  checked={hardLimit}
                  onChange={(e) => setHardLimit(e.target.checked)}
                />
                Enforce Hard Quota (HTTP 429)
              </label>
              <button
                type="submit"
                disabled={savingQuota}
                className="rounded-lg bg-blue-600 px-3.5 py-1.5 font-semibold text-white hover:bg-blue-500 disabled:opacity-40"
              >
                {savingQuota ? "Saving..." : "Save Quota"}
              </button>
            </div>
          </form>

          {events.length > 0 && (
            <div className="mt-4 border-t border-navy-800 pt-3">
              <div className="mb-2 flex items-center gap-1.5 text-[11px] font-semibold text-slate-400">
                <Activity className="h-3.5 w-3.5 text-cyan-400" />
                Recent AI Operations ({events.length})
              </div>
              <div className="max-h-28 space-y-1 overflow-y-auto text-[11px]">
                {events.slice(0, 6).map((ev) => (
                  <div
                    key={ev.event_id}
                    className="flex items-center justify-between rounded bg-navy-950/60 px-2 py-1 text-slate-300"
                  >
                    <span className="font-mono">
                      {ev.operation} · {ev.provider}
                    </span>
                    <span className="text-slate-400">
                      {ev.total_tokens} tok · {ev.latency_ms}ms
                    </span>
                  </div>
                ))}
              </div>
            </div>
          )}
        </section>
      </div>

      {/* GraphRAG Evaluation Runner & Reports */}
      <section className="space-y-4 rounded-2xl border border-navy-700/80 bg-navy-900 p-4">
        <div className="flex flex-wrap items-center justify-between gap-3 border-b border-navy-800 pb-3">
          <div>
            <h3 className="flex items-center gap-2 font-display text-sm font-bold text-white">
              <Gauge className="h-4 w-4 text-cyan-400" />
              Reproducible GraphRAG Benchmark Suite
            </h3>
            <p className="text-[11px] text-slate-400">
              Measures retrieval recall, MRR, bitemporal correctness, citation grounding, faithfulness, and OOS hallucination resistance.
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-2 text-xs">
            <select
              aria-label="Evaluation Dataset"
              value={selectedDataset}
              onChange={(e) => setSelectedDataset(e.target.value)}
              className="rounded-lg border border-navy-700 bg-navy-950 px-2.5 py-1.5 text-slate-100"
            >
              {datasets.length === 0 ? (
                <option value="chronograph_core_forensics_v1">
                  chronograph_core_forensics_v1
                </option>
              ) : (
                datasets.map((d) => (
                  <option key={d.dataset_name} value={d.dataset_name}>
                    {d.dataset_name} ({d.case_count} cases)
                  </option>
                ))
              )}
            </select>
            <select
              aria-label="Retrieval Mode"
              value={retrievalMode}
              onChange={(e) =>
                setRetrievalMode(e.target.value as "hybrid" | "graph" | "vector")
              }
              className="rounded-lg border border-navy-700 bg-navy-950 px-2.5 py-1.5 text-slate-100"
            >
              <option value="hybrid">hybrid</option>
              <option value="graph">graph</option>
              <option value="vector">vector</option>
            </select>
            <select
              aria-label="Synthesis Mode"
              value={synthesisMode}
              onChange={(e) =>
                setSynthesisMode(
                  e.target.value as "auto" | "ollama" | "openai_compatible" | "heuristic"
                )
              }
              className="rounded-lg border border-navy-700 bg-navy-950 px-2.5 py-1.5 text-slate-100"
            >
              <option value="heuristic">heuristic (deterministic)</option>
              <option value="auto">auto (gateway)</option>
              <option value="ollama">ollama</option>
              <option value="openai_compatible">openai_compatible</option>
            </select>
            <label className="flex items-center gap-1.5 text-[11px] text-slate-300">
              <input
                type="checkbox"
                checked={useActiveGraph}
                onChange={(e) => setUseActiveGraph(e.target.checked)}
              />
              Active Graph
            </label>
            <button
              type="button"
              onClick={handleRunEval}
              disabled={runningEval}
              className="inline-flex items-center gap-1.5 rounded-lg bg-blue-600 px-3.5 py-1.5 font-semibold text-white hover:bg-blue-500 disabled:opacity-40"
            >
              <Play className="h-3.5 w-3.5" />
              {runningEval ? "Evaluating..." : "Run Evaluation"}
            </button>
          </div>
        </div>

        {selectedRun ? (
          <div className="space-y-4">
            <div className="grid grid-cols-2 gap-3 sm:grid-cols-4 lg:grid-cols-8">
              {[
                { label: "Pass Rate", val: `${Math.round(selectedRun.metrics.pass_rate * 100)}%` },
                { label: "Recall", val: `${Math.round(selectedRun.metrics.mean_recall * 100)}%` },
                { label: "MRR", val: selectedRun.metrics.mean_mrr.toFixed(2) },
                { label: "Temporal Acc", val: `${Math.round(selectedRun.metrics.temporal_accuracy * 100)}%` },
                { label: "Citation Prec", val: `${Math.round(selectedRun.metrics.citation_precision * 100)}%` },
                { label: "Faithfulness", val: `${Math.round(selectedRun.metrics.mean_faithfulness * 100)}%` },
                { label: "Halluc. Guard", val: `${Math.round(selectedRun.metrics.hallucination_resistance * 100)}%` },
                { label: "p95 Latency", val: `${selectedRun.metrics.p95_latency_ms} ms` },
              ].map((stat) => (
                <div
                  key={stat.label}
                  className="rounded-xl border border-navy-700 bg-navy-950/70 p-3"
                >
                  <div className="text-[10px] uppercase tracking-wider text-slate-400">
                    {stat.label}
                  </div>
                  <div className="mt-1 font-display text-base font-bold text-cyan-300">
                    {stat.val}
                  </div>
                </div>
              ))}
            </div>

            {selectedRun.results && selectedRun.results.length > 0 && (
              <div className="overflow-x-auto rounded-xl border border-navy-700">
                <table className="w-full text-left text-xs">
                  <thead className="bg-navy-950 text-[11px] uppercase text-slate-400">
                    <tr>
                      <th className="px-3 py-2">Case</th>
                      <th className="px-3 py-2">Category</th>
                      <th className="px-3 py-2">Result</th>
                      <th className="px-3 py-2">Recall</th>
                      <th className="px-3 py-2">Temporal</th>
                      <th className="px-3 py-2">Citations</th>
                      <th className="px-3 py-2">Faithful</th>
                      <th className="px-3 py-2">Latency</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-navy-800 bg-navy-900/60">
                    {selectedRun.results.map((c) => (
                      <tr key={c.case_id} className="hover:bg-navy-800/40">
                        <td className="px-3 py-2 font-mono text-[11px] text-slate-200">
                          {c.case_id}
                        </td>
                        <td className="px-3 py-2 text-slate-400">{c.category}</td>
                        <td className="px-3 py-2">
                          <span
                            className={`rounded-full px-2 py-0.5 text-[10px] font-semibold uppercase ${
                              c.passed
                                ? "bg-emerald-500/15 text-emerald-300"
                                : "bg-rose-500/15 text-rose-300"
                            }`}
                          >
                            {c.passed ? "pass" : "fail"}
                          </span>
                        </td>
                        <td className="px-3 py-2 text-slate-200">{c.recall.toFixed(2)}</td>
                        <td className="px-3 py-2 text-slate-200">
                          {c.temporal_correct ? "valid" : "mismatch"}
                        </td>
                        <td className="px-3 py-2 text-slate-200">
                          {c.citation_precision.toFixed(2)}
                        </td>
                        <td className="px-3 py-2 text-slate-200">{c.faithfulness.toFixed(2)}</td>
                        <td className="px-3 py-2 text-slate-400">{c.total_ms.toFixed(1)} ms</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </div>
        ) : (
          <p className="py-6 text-center text-xs text-slate-500">
            No evaluation runs recorded in this workspace yet. Select a dataset and click Run Evaluation.
          </p>
        )}

        {runs.length > 0 && (
          <div className="border-t border-navy-800 pt-3">
            <div className="mb-2 text-[11px] font-semibold uppercase tracking-wider text-slate-400">
              Saved Evaluation Runs
            </div>
            <div className="flex flex-wrap gap-2">
              {runs.slice(0, 8).map((r) => (
                <button
                  key={r.eval_run_id}
                  type="button"
                  onClick={() => handleSelectRun(r.eval_run_id)}
                  className={`rounded-lg border px-2.5 py-1 text-[11px] transition ${
                    selectedRun?.eval_run_id === r.eval_run_id
                      ? "border-blue-500 bg-blue-500/15 text-blue-200"
                      : "border-navy-700 bg-navy-950/60 text-slate-300 hover:border-blue-500/40"
                  }`}
                >
                  {r.dataset_name} · {r.passed_count}/{r.case_count} ({r.synthesis_mode})
                </button>
              ))}
            </div>
          </div>
        )}
      </section>
    </div>
  );
}
