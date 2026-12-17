"use client";

import React, { useEffect, useRef, useState } from "react";
import {
  AlertTriangle,
  CheckCircle2,
  Cpu,
  Database,
  KeyRound,
  PlugZap,
  RefreshCw,
  ShieldCheck,
  XCircle,
} from "lucide-react";
import {
  fetchConnectors,
  fetchSettings,
  getStoredApiKey,
  isAbortError,
  setStoredApiKey,
  syncConnector,
  testConnections,
  testConnector,
  updateSettings,
} from "../lib/api";
import type {
  ConnectorProvider,
  ConnectorStatus,
  SettingsPayload,
} from "../lib/types";

interface SettingsViewProps {
  onStatusUpdated?: () => void;
}

const CONNECTOR_LABELS: Record<ConnectorProvider, string> = {
  slack: "Slack Web API",
  github: "GitHub REST API",
  jira: "Jira Cloud / Data Center",
};

const CONNECTOR_ENV_HINTS: Record<ConnectorProvider, string> = {
  slack: "Set SLACK_BOT_TOKEN & SLACK_CHANNEL_IDS in backend environment.",
  github: "Set GITHUB_TOKEN & GITHUB_REPOS in backend environment.",
  jira: "Set JIRA_BASE_URL, JIRA_API_TOKEN & JIRA_PROJECT_KEYS in environment.",
};

export function SettingsView({ onStatusUpdated }: SettingsViewProps) {
  const [data, setData] = useState<SettingsPayload | null>(null);
  const [connectors, setConnectors] = useState<ConnectorStatus[]>([]);
  const [connectorBusy, setConnectorBusy] = useState<Record<string, boolean>>({});
  const [connectorNotice, setConnectorNotice] = useState<
    Record<string, { ok: boolean; text: string }>
  >({});
  const [apiKeyInput, setApiKeyInput] = useState<string>(() => getStoredApiKey());
  const [loading, setLoading] = useState(true);
  const [testing, setTesting] = useState(false);
  const [saving, setSaving] = useState(false);
  const [message, setMessage] = useState("");
  const [error, setError] = useState("");
  const loadAbortRef = useRef<AbortController | null>(null);

  async function load(signal?: AbortSignal) {
    setLoading(true);
    setError("");
    try {
      const [res, connRes] = await Promise.all([
        fetchSettings(signal),
        fetchConnectors(signal).catch((err) => {
          if (isAbortError(err)) throw err;
          return { connectors: [] };
        }),
      ]);
      if (signal?.aborted) return;
      setData(res);
      setConnectors(connRes?.connectors || []);
    } catch (err) {
      if (isAbortError(err) || signal?.aborted) return;
      setError(err instanceof Error ? err.message : "Failed to load settings.");
    } finally {
      if (!signal?.aborted) setLoading(false);
    }
  }

  useEffect(() => {
    const controller = new AbortController();
    loadAbortRef.current = controller;
    load(controller.signal);
    return () => {
      controller.abort();
      if (loadAbortRef.current === controller) {
        loadAbortRef.current = null;
      }
    };
  }, []);

  async function handleTestConnections() {
    setTesting(true);
    setMessage("");
    setError("");
    try {
      await testConnections();
      await load(loadAbortRef.current?.signal);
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
    setError("");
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

  async function handleTestConnector(provider: ConnectorProvider) {
    setConnectorBusy((prev) => ({ ...prev, [`test:${provider}`]: true }));
    setConnectorNotice((prev) => {
      const next = { ...prev };
      delete next[provider];
      return next;
    });
    try {
      const res = await testConnector(provider);
      setConnectorNotice((prev) => ({
        ...prev,
        [provider]: {
          ok: Boolean(res.ok),
          text: res.ok
            ? `Verified connection (${String(
                res.login || res.bot_user || res.workspace || res.user || res.account || res.team || "authenticated"
              )}).`
            : res.error || "Connection test failed.",
        },
      }));
      await load(loadAbortRef.current?.signal);
    } catch (err) {
      setConnectorNotice((prev) => ({
        ...prev,
        [provider]: {
          ok: false,
          text: err instanceof Error ? err.message : "Connection test failed.",
        },
      }));
    } finally {
      setConnectorBusy((prev) => ({ ...prev, [`test:${provider}`]: false }));
    }
  }

  async function handleSyncConnector(provider: ConnectorProvider) {
    setConnectorBusy((prev) => ({ ...prev, [`sync:${provider}`]: true }));
    setConnectorNotice((prev) => {
      const next = { ...prev };
      delete next[provider];
      return next;
    });
    try {
      const useLlmForSync = data ? data.config.extraction_mode !== "heuristic" : false;
      const res = await syncConnector(provider, { use_llm_extraction: useLlmForSync });
      const updatedPart = res.records_updated ? `, ${res.records_updated} updated` : "";
      setConnectorNotice((prev) => ({
        ...prev,
        [provider]: {
          ok: true,
          text: `Synced ${res.records_valid} new${updatedPart} (${res.records_duplicates} duplicates), extracted ${res.entities_extracted} entities & ${res.relationships_extracted} relationships.${res.warnings?.length ? ` Note: ${res.warnings[0]}` : ""}`,
        },
      }));
      await load(loadAbortRef.current?.signal);
      onStatusUpdated?.();
    } catch (err) {
      setConnectorNotice((prev) => ({
        ...prev,
        [provider]: {
          ok: false,
          text: err instanceof Error ? err.message : "Connector sync failed.",
        },
      }));
    } finally {
      setConnectorBusy((prev) => ({ ...prev, [`sync:${provider}`]: false }));
    }
  }

  function handleSaveSessionApiKey(value: string) {
    setApiKeyInput(value);
    setStoredApiKey(value);
    setMessage(value.trim() ? "Session API key stored in browser sessionStorage." : "Session API key cleared.");
  }

  if (loading) {
    return (
      <div className="rounded-2xl border border-navy-700 bg-navy-900 p-8 text-xs text-slate-400">
        Loading system configuration...
      </div>
    );
  }

  if (!data) {
    return (
      <div className="space-y-4">
        <div className="flex items-center justify-between gap-3 rounded-2xl border border-rose-500/40 bg-rose-500/10 p-4 text-xs text-rose-200">
          <div className="flex items-center gap-2">
            <AlertTriangle className="h-4 w-4 shrink-0 text-rose-300" />
            <span>{error || "Failed to load settings."}</span>
          </div>
          <button
            type="button"
            onClick={() => {
              loadAbortRef.current?.abort();
              const controller = new AbortController();
              loadAbortRef.current = controller;
              load(controller.signal).then(() => onStatusUpdated?.());
            }}
            className="rounded-lg border border-rose-400/40 bg-navy-900 px-3 py-1 font-semibold text-slate-100 hover:border-blue-400"
          >
            Retry
          </button>
        </div>

        <div className="rounded-2xl border border-navy-700/80 bg-navy-900 p-5 text-xs">
          <label
            htmlFor="chronograph-api-key"
            className="flex items-center gap-1.5 font-semibold text-slate-200"
          >
            <KeyRound className="h-3.5 w-3.5 text-cyan-400" />
            Session X-API-Key Header
            <span className="font-normal text-slate-400">
              (Required when CHRONOGRAPH_API_KEY is enabled on the backend)
            </span>
          </label>
          <div className="mt-2 flex flex-wrap gap-2">
            <input
              id="chronograph-api-key"
              type="password"
              value={apiKeyInput}
              onChange={(e) => handleSaveSessionApiKey(e.target.value)}
              placeholder="Enter X-API-Key to authenticate..."
              className="min-w-[240px] flex-1 rounded-xl border border-navy-700 bg-navy-950 px-3 py-1.5 text-xs text-slate-100 placeholder:text-slate-500"
            />
            {apiKeyInput && (
              <button
                type="button"
                onClick={() => handleSaveSessionApiKey("")}
                className="rounded-xl border border-navy-700 bg-navy-950 px-3 py-1.5 text-xs font-semibold text-slate-300 hover:border-rose-400 hover:text-rose-200"
              >
                Clear Key
              </button>
            )}
          </div>
        </div>
      </div>
    );
  }

  return (
    <div className="space-y-6">
      {error && (
        <div className="flex items-center gap-2 rounded-xl border border-rose-500/40 bg-rose-500/10 p-3 text-xs text-rose-200">
          <AlertTriangle className="h-4 w-4 shrink-0 text-rose-300" />
          <span>{error}</span>
        </div>
      )}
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
          <InfoRow
            label="API Key Auth"
            value={
              data.config.api_auth_enabled
                ? "Enabled (X-API-Key required for writes)"
                : "Open (local dev mode)"
            }
          />
          <InfoRow
            label="Rate Limit"
            value={`${data.config.rate_limit_requests_per_minute ?? 120} req / min`}
          />
        </div>

        {/* Optional client session API key */}
        <div className="mt-4 rounded-xl border border-navy-800 bg-navy-950/70 p-3.5 text-xs">
          <label
            htmlFor="chronograph-api-key"
            className="flex items-center gap-1.5 font-semibold text-slate-200"
          >
            <KeyRound className="h-3.5 w-3.5 text-cyan-400" />
            Session X-API-Key Header
            <span className="font-normal text-slate-400">
              (Stored in sessionStorage only when CHRONOGRAPH_API_KEY is enabled)
            </span>
          </label>
          <div className="mt-2 flex flex-wrap gap-2">
            <input
              id="chronograph-api-key"
              type="password"
              value={apiKeyInput}
              onChange={(e) => handleSaveSessionApiKey(e.target.value)}
              placeholder={
                data.config.api_auth_enabled
                  ? "Enter X-API-Key for authenticated mutations..."
                  : "Optional (backend API auth disabled)"
              }
              className="min-w-[240px] flex-1 rounded-xl border border-navy-700 bg-navy-900 px-3 py-1.5 text-xs text-slate-100 placeholder:text-slate-500"
            />
            {apiKeyInput && (
              <button
                type="button"
                onClick={() => handleSaveSessionApiKey("")}
                className="rounded-xl border border-navy-700 bg-navy-900 px-3 py-1.5 text-xs font-semibold text-slate-300 hover:border-rose-400 hover:text-rose-200"
              >
                Clear Key
              </button>
            )}
          </div>
        </div>
      </div>

      {/* Enterprise SaaS Connectors */}
      <div className="rounded-2xl border border-navy-700/80 bg-navy-900 p-6">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h3 className="flex items-center gap-2 font-display text-base font-bold text-white">
              <PlugZap className="h-4 w-4 text-blue-400" />
              Enterprise SaaS Connectors
            </h3>
            <p className="mt-1 text-xs text-slate-400">
              Live incremental connectors read credentials strictly from backend environment variables
              (`.env`). Unconfigured providers never fabricate records.
            </p>
          </div>
        </div>

        {connectors.length === 0 ? (
          <div className="mt-4 rounded-xl border border-navy-800 bg-navy-950/70 p-4 text-xs text-slate-400">
            Connector status unavailable. Check backend connectivity or `/api/connectors`.
          </div>
        ) : (
          <div className="mt-4 grid grid-cols-1 gap-4 lg:grid-cols-3">
            {connectors.map((conn) => {
              const testingConn = Boolean(connectorBusy[`test:${conn.provider}`]);
              const syncingConn = Boolean(connectorBusy[`sync:${conn.provider}`]);
              const notice = connectorNotice[conn.provider];
              const targets =
                conn.channels_configured ||
                conn.repos_configured ||
                conn.projects_configured ||
                [];
              return (
                <div
                  key={conn.provider}
                  className="flex flex-col justify-between rounded-xl border border-navy-700 bg-navy-950 p-4 text-xs"
                >
                  <div>
                    <div className="flex items-center justify-between gap-2">
                      <span className="font-display text-sm font-bold text-white">
                        {CONNECTOR_LABELS[conn.provider] || conn.provider}
                      </span>
                      {conn.configured ? (
                        <span className="inline-flex items-center gap-1 rounded-full border border-emerald-500/30 bg-emerald-500/10 px-2 py-0.5 text-[10px] font-semibold text-emerald-300">
                          <CheckCircle2 className="h-3 w-3" /> Configured
                        </span>
                      ) : (
                        <span className="inline-flex items-center gap-1 rounded-full border border-amber-500/30 bg-amber-500/10 px-2 py-0.5 text-[10px] font-semibold text-amber-300">
                          <XCircle className="h-3 w-3" /> Credentials Missing
                        </span>
                      )}
                    </div>

                    <div className="mt-2.5 space-y-1 text-[11px] text-slate-400">
                      {!conn.configured && (
                        <p className="text-slate-400">
                          {CONNECTOR_ENV_HINTS[conn.provider]}
                        </p>
                      )}
                      {conn.workspace_name && (
                        <div>
                          Workspace:{" "}
                          <span className="font-mono text-slate-200">{conn.workspace_name}</span>
                        </div>
                      )}
                      {conn.base_url && (
                        <div className="truncate">
                          Base URL:{" "}
                          <span className="font-mono text-slate-200">{conn.base_url}</span>
                        </div>
                      )}
                      {targets.length > 0 && (
                        <div className="flex flex-wrap gap-1 pt-1">
                          {targets.map((t) => (
                            <span
                              key={t}
                              className="rounded bg-navy-800 px-1.5 py-0.5 font-mono text-[10px] text-cyan-300"
                            >
                              {t}
                            </span>
                          ))}
                        </div>
                      )}
                      <div>
                        Last sync:{" "}
                        <span className="font-mono text-slate-300">
                          {conn.last_sync_at || "Never"}
                        </span>
                      </div>
                      {conn.cursor && (
                        <div className="truncate">
                          Cursor:{" "}
                          <span className="font-mono text-slate-300">{conn.cursor}</span>
                        </div>
                      )}
                      {conn.target_cursors && Object.keys(conn.target_cursors).length > 0 && (
                        <div className="truncate">
                          Target cursors:{" "}
                          <span className="font-mono text-slate-300">
                            {Object.keys(conn.target_cursors).length} tracked
                          </span>
                        </div>
                      )}
                      {conn.last_error && (
                        <div className="text-rose-300">Error: {conn.last_error}</div>
                      )}
                    </div>

                    {notice && (
                      <div
                        className={`mt-3 rounded-lg border p-2 text-[11px] ${
                          notice.ok
                            ? "border-emerald-500/30 bg-emerald-500/10 text-emerald-200"
                            : "border-rose-500/30 bg-rose-500/10 text-rose-200"
                        }`}
                      >
                        {notice.text}
                      </div>
                    )}
                  </div>

                  <div className="mt-4 flex items-center gap-2">
                    <button
                      type="button"
                      onClick={() => handleTestConnector(conn.provider)}
                      disabled={testingConn || syncingConn}
                      className="flex-1 rounded-lg border border-navy-600 bg-navy-800 px-2.5 py-1.5 font-semibold text-slate-200 hover:border-blue-400 disabled:opacity-50"
                    >
                      {testingConn ? "Testing..." : "Test Auth"}
                    </button>
                    <button
                      type="button"
                      onClick={() => handleSyncConnector(conn.provider)}
                      disabled={!conn.configured || testingConn || syncingConn}
                      className="flex-1 rounded-lg border border-blue-500/40 bg-blue-600/20 px-2.5 py-1.5 font-semibold text-blue-200 hover:bg-blue-600/30 disabled:cursor-not-allowed disabled:opacity-40"
                    >
                      {syncingConn ? "Syncing..." : "Incremental Sync"}
                    </button>
                  </div>
                </div>
              );
            })}
          </div>
        )}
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
