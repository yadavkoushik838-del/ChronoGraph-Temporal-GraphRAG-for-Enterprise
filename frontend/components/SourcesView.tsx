"use client";

import React, { useCallback, useEffect, useRef, useState } from "react";
import {
  AlertTriangle,
  CheckCircle2,
  ExternalLink,
  FileJson,
  FileText,
  Plus,
  Search,
  Upload,
} from "lucide-react";
import { fetchSourceById, fetchSources, ingestRecords, isAbortError, uploadRecordsFile } from "../lib/api";
import type { IngestResponse, TimelineEvent } from "../lib/types";

interface SourcesViewProps {
  initialSourceId?: string | null;
  onIngested?: () => void;
}

function isSafeHttpUrl(value?: string | null): boolean {
  return Boolean(value && /^https?:\/\//i.test(value.trim()));
}

const SAMPLE_JSON_TEMPLATE = `[
  {
    "id": "slack-custom-01",
    "source": "slack",
    "author": "Alex",
    "team": "Platform Team",
    "channel": "#platform-architecture",
    "timestamp": "2024-04-10T11:30:00Z",
    "text": "Alex proposed adopting OpenTelemetry tracing across Payments API on GKE."
  }
]`;

export function SourcesView({ initialSourceId, onIngested }: SourcesViewProps) {
  const [sources, setSources] = useState<TimelineEvent[]>([]);
  const [sourceType, setSourceType] = useState("");
  const [search, setSearch] = useState("");
  const [debouncedSearch, setDebouncedSearch] = useState("");
  const [selected, setSelected] = useState<TimelineEvent | null>(null);
  const [loading, setLoading] = useState(false);
  const [loadError, setLoadError] = useState("");

  const [showImport, setShowImport] = useState(false);
  const [jsonInput, setJsonInput] = useState(SAMPLE_JSON_TEMPLATE);
  const [useLlm, setUseLlm] = useState(true);
  const [importing, setImporting] = useState(false);
  const [importResult, setImportResult] = useState<IngestResponse | null>(null);
  const [importError, setImportError] = useState("");

  const listAbortRef = useRef<AbortController | null>(null);

  useEffect(() => {
    const timer = setTimeout(() => setDebouncedSearch(search), 250);
    return () => clearTimeout(timer);
  }, [search]);

  const loadSources = useCallback(async () => {
    listAbortRef.current?.abort();
    const controller = new AbortController();
    listAbortRef.current = controller;

    setLoading(true);
    setLoadError("");
    try {
      const res = await fetchSources(
        {
          source_type: sourceType || undefined,
          search: debouncedSearch.trim() || undefined,
        },
        controller.signal
      );
      if (controller.signal.aborted) return;
      setSources(res.sources);
      setSelected((prev) => {
        if (prev && res.sources.some((s) => s.source_id === prev.source_id)) {
          return prev;
        }
        return res.sources.length > 0 ? res.sources[0] : null;
      });
    } catch (err) {
      if (isAbortError(err)) return;
      setLoadError(err instanceof Error ? err.message : "Failed to load source archive.");
    } finally {
      if (!controller.signal.aborted) {
        setLoading(false);
      }
    }
  }, [sourceType, debouncedSearch]);

  useEffect(() => {
    loadSources();
    return () => listAbortRef.current?.abort();
  }, [loadSources]);

  useEffect(() => {
    if (!initialSourceId) return;
    const controller = new AbortController();
    fetchSourceById(initialSourceId, controller.signal)
      .then((rec) => {
        if (!controller.signal.aborted) setSelected(rec);
      })
      .catch((err) => {
        if (isAbortError(err)) return;
        setSources((prevSources) => {
          const match = prevSources.find((s) => s.source_id === initialSourceId);
          if (match) setSelected(match);
          return prevSources;
        });
      });
    return () => controller.abort();
  }, [initialSourceId]);

  async function handleJsonImport() {
    setImporting(true);
    setImportError("");
    setImportResult(null);
    try {
      const parsed = JSON.parse(jsonInput);
      const arr = Array.isArray(parsed) ? parsed : [parsed];
      const res = await ingestRecords(arr, useLlm);
      setImportResult(res);
      await loadSources();
      onIngested?.();
    } catch (err) {
      setImportError(err instanceof Error ? err.message : "Failed to ingest JSON.");
    } finally {
      setImporting(false);
    }
  }

  async function handleFileUpload(e: React.ChangeEvent<HTMLInputElement>) {
    const file = e.target.files?.[0];
    if (!file) return;
    setImporting(true);
    setImportError("");
    setImportResult(null);
    try {
      const res = await uploadRecordsFile(file, useLlm ? "auto" : "heuristic");
      setImportResult(res);
      await loadSources();
      onIngested?.();
    } catch (err) {
      setImportError(err instanceof Error ? err.message : "Upload failed.");
    } finally {
      setImporting(false);
    }
  }

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-2xl border border-navy-700/80 bg-navy-900 p-4">
        <div className="flex flex-wrap items-center gap-2">
          {["", "slack", "github", "jira", "document"].map((st) => (
            <button
              key={st || "all"}
              type="button"
              onClick={() => setSourceType(st)}
              className={`rounded-xl px-3 py-1.5 text-xs font-semibold capitalize transition ${
                sourceType === st
                  ? "bg-blue-600 text-white"
                  : "border border-navy-700 bg-navy-950 text-slate-300 hover:border-navy-600"
              }`}
            >
              {st || "All Sources"}
            </button>
          ))}
        </div>

        <div className="flex flex-wrap items-center gap-3">
          <div className="relative">
            <Search className="pointer-events-none absolute left-3 top-2.5 h-3.5 w-3.5 text-slate-400" />
            <input
              type="text"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="Search records..."
              className="rounded-xl border border-navy-700 bg-navy-950 py-1.5 pl-8 pr-3 text-xs text-slate-100 placeholder-slate-500 focus:border-blue-500 focus:outline-none"
            />
          </div>
          <button
            type="button"
            onClick={() => setShowImport((v) => !v)}
            className="inline-flex items-center gap-1.5 rounded-xl bg-blue-600 px-3.5 py-2 text-xs font-semibold text-white hover:bg-blue-500"
          >
            <Plus className="h-3.5 w-3.5" />
            Ingest Custom Records
          </button>
        </div>
      </div>

      {showImport && (
        <div className="rounded-2xl border border-blue-500/40 bg-navy-900 p-5 space-y-4">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div>
              <h3 className="flex items-center gap-2 font-display text-sm font-bold text-white">
                <FileJson className="h-4 w-4 text-cyan-400" />
                Ingest Slack, GitHub, or Jira JSON Records
              </h3>
              <p className="text-xs text-slate-400">
                Records undergo schema validation, UTC timestamp normalization, SHA-256
                deduplication, and knowledge-graph extraction.
              </p>
            </div>
            <label className="inline-flex cursor-pointer items-center gap-2 rounded-xl border border-navy-600 bg-navy-800 px-3 py-2 text-xs font-semibold text-slate-200 hover:border-blue-400">
              <Upload className="h-3.5 w-3.5" />
              Upload .json File
              <input
                type="file"
                accept=".json"
                onChange={handleFileUpload}
                className="hidden"
              />
            </label>
          </div>

          <textarea
            rows={7}
            value={jsonInput}
            onChange={(e) => setJsonInput(e.target.value)}
            className="w-full rounded-xl border border-navy-700 bg-navy-950 p-3 font-mono text-xs text-slate-200 focus:border-blue-500 focus:outline-none"
          />

          <div className="flex flex-wrap items-center justify-between gap-3">
            <label className="flex items-center gap-2 text-xs text-slate-300">
              <input
                type="checkbox"
                checked={useLlm}
                onChange={(e) => setUseLlm(e.target.checked)}
                className="rounded border-navy-600 bg-navy-950"
              />
              Use LlamaIndex + Ollama structured extraction when available
            </label>
            <button
              type="button"
              onClick={handleJsonImport}
              disabled={importing}
              className="rounded-xl bg-blue-600 px-4 py-2 text-xs font-semibold text-white hover:bg-blue-500 disabled:opacity-50"
            >
              {importing ? "Validating & Extracting..." : "Run Ingestion Pipeline"}
            </button>
          </div>

          {importError && (
            <div className="rounded-xl border border-rose-500/40 bg-rose-500/10 p-3 text-xs text-rose-200">
              {importError}
            </div>
          )}
          {importResult && (
            <div className="flex items-center gap-2 rounded-xl border border-emerald-500/30 bg-emerald-500/10 p-3 text-xs text-emerald-200">
              <CheckCircle2 className="h-4 w-4 shrink-0" />
              Run {importResult.run_id}: {importResult.records_valid} ingested,{" "}
              {importResult.records_duplicates} duplicates skipped,{" "}
              {importResult.records_failed} invalid ({importResult.entities_extracted} entities,{" "}
              {importResult.relationships_extracted} relationships).
            </div>
          )}
        </div>
      )}

      {/* Source Table + Detail */}
      {loadError && (
        <div className="flex items-center gap-2 rounded-xl border border-rose-500/40 bg-rose-500/10 p-3 text-xs text-rose-200">
          <AlertTriangle className="h-4 w-4 shrink-0" />
          <span>{loadError}</span>
        </div>
      )}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-12">
        <div className="max-h-[560px] overflow-y-auto rounded-2xl border border-navy-700/80 bg-navy-900 p-3 lg:col-span-7">
          {loading ? (
            <div className="py-12 text-center text-xs text-slate-400">Loading archive...</div>
          ) : sources.length === 0 ? (
            <div className="py-12 text-center text-xs text-slate-400">
              No records ingested yet. Load the sample corpus or upload custom JSON above.
            </div>
          ) : (
            <div className="divide-y divide-navy-800">
              {sources.map((src) => (
                <button
                  key={src.source_id}
                  type="button"
                  onClick={() => setSelected(src)}
                  className={`w-full p-3 text-left transition ${
                    selected?.source_id === src.source_id
                      ? "rounded-xl bg-navy-850"
                      : "hover:bg-navy-950/60"
                  }`}
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-mono text-xs font-bold text-blue-300">
                      {src.source_id}
                    </span>
                    <div className="flex items-center gap-2 text-[10px] text-slate-400">
                      <span className="rounded bg-navy-800 px-1.5 py-0.5 uppercase text-slate-300">
                        {src.source_type}
                      </span>
                      <span className="font-mono">{src.timestamp.slice(0, 10)}</span>
                    </div>
                  </div>
                  <p className="mt-1.5 line-clamp-2 text-xs text-slate-300">{src.text}</p>
                </button>
              ))}
            </div>
          )}
        </div>

        <aside className="rounded-2xl border border-navy-700/80 bg-navy-900 p-5 lg:col-span-5">
          {!selected ? (
            <div className="flex h-full items-center justify-center text-xs text-slate-500">
              Select a source record to inspect raw payload and extracted facts.
            </div>
          ) : (
            <div className="space-y-4">
              <div className="flex items-center justify-between border-b border-navy-800 pb-3">
                <div className="flex items-center gap-2">
                  <FileText className="h-4 w-4 text-blue-400" />
                  <span className="font-mono text-sm font-bold text-white">
                    {selected.source_id}
                  </span>
                  {selected.synthetic && (
                    <span className="rounded-md border border-amber-400/30 bg-amber-500/10 px-1.5 py-0.5 text-[10px] font-medium text-amber-300">
                      Synthetic Sample
                    </span>
                  )}
                </div>
                <span className="rounded-full border border-navy-600 bg-navy-950 px-2.5 py-0.5 text-[10px] uppercase text-cyan-300">
                  {selected.source_name || selected.source_type}
                </span>
              </div>

              <div className="grid grid-cols-2 gap-2 text-xs">
                <div className="rounded-xl bg-navy-950 p-2.5">
                  <div className="text-[10px] text-slate-400">Author</div>
                  <div className="mt-0.5 font-medium text-slate-100">
                    {selected.author || "Unattributed"}
                  </div>
                </div>
                <div className="rounded-xl bg-navy-950 p-2.5">
                  <div className="text-[10px] text-slate-400">UTC Timestamp</div>
                  <div className="mt-0.5 font-mono text-slate-100">{selected.timestamp}</div>
                </div>
                {selected.original_ref && (
                  <div className="col-span-2 rounded-xl bg-navy-950 p-2.5">
                    <div className="text-[10px] text-slate-400">Original Reference</div>
                    {isSafeHttpUrl(selected.original_ref) ? (
                      <a
                        href={selected.original_ref}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="mt-0.5 inline-flex max-w-full items-center gap-1 truncate font-mono text-cyan-300 hover:underline"
                      >
                        <span className="truncate">{selected.original_ref}</span>
                        <ExternalLink className="h-3 w-3 shrink-0" />
                      </a>
                    ) : (
                      <div className="mt-0.5 truncate font-mono text-slate-200">
                        {selected.original_ref}
                      </div>
                    )}
                  </div>
                )}
              </div>

              <div className="rounded-xl border border-navy-700 bg-navy-950 p-3 text-xs leading-relaxed text-slate-200">
                {selected.text}
              </div>

              <div>
                <div className="text-[11px] font-bold uppercase tracking-wider text-slate-400">
                  Extracted Entities
                </div>
                <div className="mt-2 flex flex-wrap gap-1.5">
                  {selected.entities.map((e) => (
                    <span
                      key={e}
                      className="rounded-md bg-navy-800 px-2 py-0.5 text-xs text-blue-300"
                    >
                      {e}
                    </span>
                  ))}
                </div>
              </div>
            </div>
          )}
        </aside>
      </div>
    </div>
  );
}
