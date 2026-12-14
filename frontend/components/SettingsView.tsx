"use client";

import React, { useEffect, useState } from "react";
import { CheckCircle2, Cpu, Database, RefreshCw, ShieldCheck, XCircle } from "lucide-react";
import { fetchSettings, testConnections, updateSettings } from "../lib/api";
import type { SettingsPayload } from "../lib/types";

interface SettingsViewProps {
  onStatusUpdated?: () => void;
}

export function SettingsView({ onStatusUpdated }: SettingsViewProps) {
  const [data, setData] = useState<SettingsPayload | null>(null);
  const [loading, setLoading] = useState(true);
  const [testing, setTesting] = useState(false);
  const [saving, setSaving] = useState(false);
  const [message, setMessage] = useState("");
  const [error, setError] = useState("");

  async function load() {
    setLoading(true);
    try {
      const res = await fetchSettings();
      setData(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load settings.");
    } finally {
      setLoading(false);
    }
  }

  useEffect(() => {
    load();
  }, []);

  async function handleTestConnections() {
    setTesting(true);
    setMessage("");
    setError("");
    try {
      await testConnections();
      await load();
      onStatusUpdated?.();
      setMessage("Connectivity probe completed.");
    } catch (err) {
      setError(err instanceof Error ? err.message : "Connection test failed.");
    } finally {
      setTesting(false);
    }
  }

  async function handleUpdate(patch: {
    ollama_model?: string;
    extraction_mode?: "auto" | "ollama" | "heuristic";
    synthesis_mode?: "auto" | "ollama" | "heuristic";
  }) {
    setSaving(true);
    setMessage("");
    try {
      const updated = await updateSettings(patch);
      setData(updated);
      onStatusUpdated?.();
      setMessage("Runtime AI settings updated.");
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to update settings.");
    } finally {
      setSaving(false);
    }
  }

  if (loading || !data) {
    return (
      <div className="rounded-2xl border border-navy-700 bg-navy-900 p-8 text-xs text-slate-400">
        {error || "Loading system configuration..."}
      </div>
    );
  }

  return (
    <div className="space-y-6">
      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        {/* Service Health */}
        <div className="rounded-2xl border border-navy-700/80 bg-navy-900 p-6">
          <div className="flex items-center justify-between">
            <h3 className="flex items-center gap-2 font-display text-base font-bold text-white">
              <Database className="h-4 w-4 text-blue-400" />
              Service Connectivity
            </h3>
            <button
              type="button"
              onClick={handleTestConnections}
              disabled={testing}
              className="inline-flex items-center gap-1.5 rounded-xl border border-navy-600 bg-navy-800 px-3 py-1.5 text-xs font-semibold text-slate-200 hover:border-blue-400"
            >
              <RefreshCw className={`h-3.5 w-3.5 ${testing ? "animate-spin" : ""}`} />
              Test Connections
            </button>
          </div>

          <div className="mt-4 space-y-3 text-xs">
            <div className="rounded-xl border border-navy-700 bg-navy-950 p-3.5">
              <div className="flex items-center justify-between">
                <span className="font-semibold text-slate-200">Neo4j Temporal Graph</span>
                {data.status.neo4j_available ? (
                  <span className="inline-flex items-center gap-1 text-emerald-300">
                    <CheckCircle2 className="h-3.5 w-3.5" /> Connected
                  </span>
                ) : (
                  <span className="inline-flex items-center gap-1 text-amber-300">
                    <XCircle className="h-3.5 w-3.5" /> Offline (Demo Graph Active)
                  </span>
                )}
              </div>
              {data.status.neo4j_error && (
                <p className="mt-1.5 font-mono text-[11px] text-slate-400">
                  {data.status.neo4j_error}
                </p>
              )}
            </div>

            <div className="rounded-xl border border-navy-700 bg-navy-950 p-3.5">
              <div className="flex items-center justify-between">
                <span className="font-semibold text-slate-200">Ollama Local Inference</span>
                {data.status.ollama_available ? (
                  <span className="inline-flex items-center gap-1 text-emerald-300">
                    <CheckCircle2 className="h-3.5 w-3.5" />{" "}
                    {data.status.active_ollama_model || "Ready"}
                  </span>
                ) : (
                  <span className="inline-flex items-center gap-1 text-amber-300">
                    <XCircle className="h-3.5 w-3.5" /> Offline (Heuristic Fallback)
                  </span>
                )}
              </div>
              {data.status.available_ollama_models.length > 0 && (
                <div className="mt-2 flex flex-wrap gap-1.5">
                  {data.status.available_ollama_models.map((m) => (
                    <span
                      key={m}
                      className="rounded-md bg-navy-800 px-2 py-0.5 font-mono text-[10px] text-cyan-300"
                    >
                      {m}
                    </span>
                  ))}
                </div>
              )}
            </div>
          </div>
        </div>

        {/* AI Runtime Controls */}
        <div className="rounded-2xl border border-navy-700/80 bg-navy-900 p-6 space-y-4">
          <h3 className="flex items-center gap-2 font-display text-base font-bold text-white">
            <Cpu className="h-4 w-4 text-cyan-400" />
            AI Pipeline Controls
          </h3>

          <div className="space-y-3 text-xs">
            <div>
              <label className="block font-semibold text-slate-300">
                Active Ollama Model
              </label>
              <select
                value={data.config.ollama_model}
                disabled={saving}
                onChange={(e) => handleUpdate({ ollama_model: e.target.value })}
                className="mt-1.5 w-full rounded-xl border border-navy-700 bg-navy-950 px-3 py-2 text-xs text-slate-100"
              >
                {Array.from(
                  new Set([
                    data.config.ollama_model,
                    ...data.status.available_ollama_models,
                  ])
                ).map((m) => (
                  <option key={m} value={m}>
                    {m}
                  </option>
                ))}
              </select>
            </div>

            <div className="grid grid-cols-2 gap-3">
              <div>
                <label className="block font-semibold text-slate-300">
                  Extraction Mode
                </label>
                <select
                  value={data.config.extraction_mode}
                  disabled={saving}
                  onChange={(e) =>
                    handleUpdate({
                      extraction_mode: e.target.value as "auto" | "ollama" | "heuristic",
                    })
                  }
                  className="mt-1.5 w-full rounded-xl border border-navy-700 bg-navy-950 px-3 py-2 text-xs text-slate-100"
                >
                  <option value="auto">Auto (Ollama → Heuristic)</option>
                  <option value="ollama">Ollama LlamaIndex</option>
                  <option value="heuristic">Deterministic Heuristic</option>
                </select>
              </div>
              <div>
                <label className="block font-semibold text-slate-300">
                  Synthesis Mode
                </label>
                <select
                  value={data.config.synthesis_mode}
                  disabled={saving}
                  onChange={(e) =>
                    handleUpdate({
                      synthesis_mode: e.target.value as "auto" | "ollama" | "heuristic",
                    })
                  }
                  className="mt-1.5 w-full rounded-xl border border-navy-700 bg-navy-950 px-3 py-2 text-xs text-slate-100"
                >
                  <option value="auto">Auto (Ollama → Grounded)</option>
                  <option value="ollama">Ollama Local LLM</option>
                  <option value="heuristic">Deterministic Grounded</option>
                </select>
              </div>
            </div>
          </div>

          {message && (
            <div className="rounded-xl border border-emerald-500/30 bg-emerald-500/10 p-2.5 text-xs text-emerald-200">
              {message}
            </div>
          )}
        </div>
      </div>

      {/* Masked Safe Config */}
      <div className="rounded-2xl border border-navy-700/80 bg-navy-900 p-6">
        <h3 className="flex items-center gap-2 font-display text-sm font-bold uppercase tracking-wider text-slate-300">
          <ShieldCheck className="h-4 w-4 text-emerald-400" />
          Environment Configuration (Credentials Redacted)
        </h3>
        <div className="mt-4 grid grid-cols-1 gap-3 text-xs sm:grid-cols-2 lg:grid-cols-3">
          <InfoRow label="Neo4j URI" value={data.config.neo4j_uri} />
          <InfoRow label="Neo4j Username" value={data.config.neo4j_username} />
          <InfoRow
            label="Neo4j Password"
            value={data.config.neo4j_password_configured ? "•••••••• (configured)" : "not set"}
          />
          <InfoRow label="Ollama Base URL" value={data.config.ollama_base_url} />
          <InfoRow label="App Environment" value={data.config.app_env} />
          <InfoRow label="Data Directory" value={data.config.data_dir} />
        </div>
      </div>
    </div>
  );
}

function InfoRow({ label, value }: { label: string; value: string }) {
  return (
    <div className="rounded-xl border border-navy-800 bg-navy-950/70 p-3">
      <div className="text-[10px] font-semibold uppercase tracking-wider text-slate-400">
        {label}
      </div>
      <div className="mt-1 truncate font-mono text-xs text-slate-200" title={value}>
        {value}
      </div>
    </div>
  );
}
