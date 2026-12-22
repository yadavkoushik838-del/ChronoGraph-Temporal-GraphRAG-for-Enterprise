"use client";

import React, { useCallback, useEffect, useState } from "react";
import {
  Briefcase,
  CalendarClock,
  CheckCircle2,
  ExternalLink,
  GitFork,
  MessageSquarePlus,
  Play,
  Plus,
  RefreshCw,
  Trash2,
} from "lucide-react";
import {
  addInvestigationNote,
  createInvestigation,
  deleteInvestigation,
  fetchInvestigationById,
  fetchInvestigations,
  runInvestigationQuery,
  updateInvestigation,
} from "../lib/api";
import type {
  InvestigationDetailDTO,
  InvestigationNoteType,
  InvestigationSeverity,
  InvestigationStatus,
  InvestigationSummaryDTO,
} from "../lib/types";

interface InvestigationsViewProps {
  onOpenSource?: (sourceId: string) => void;
  onOpenGraph?: (searchQuery?: string) => void;
}

const STATUS_BADGE: Record<InvestigationStatus, string> = {
  open: "border-cyan-500/40 bg-cyan-500/10 text-cyan-300",
  in_review: "border-amber-500/40 bg-amber-500/10 text-amber-300",
  resolved: "border-emerald-500/40 bg-emerald-500/10 text-emerald-300",
  archived: "border-slate-600/50 bg-slate-700/20 text-slate-400",
};

const SEVERITY_BADGE: Record<InvestigationSeverity, string> = {
  low: "text-slate-300 bg-navy-800 border-navy-600",
  medium: "text-blue-300 bg-blue-500/10 border-blue-500/30",
  high: "text-amber-300 bg-amber-500/10 border-amber-500/30",
  critical: "text-rose-300 bg-rose-500/10 border-rose-500/40",
};

export function InvestigationsView({
  onOpenSource,
  onOpenGraph,
}: InvestigationsViewProps) {
  const [items, setItems] = useState<InvestigationSummaryDTO[]>([]);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [detail, setDetail] = useState<InvestigationDetailDTO | null>(null);
  const [statusFilter, setStatusFilter] = useState<string>("");
  const [activeTab, setActiveTab] = useState<"findings" | "timeline" | "notes">("findings");

  const [loadingList, setLoadingList] = useState(true);
  const [loadingDetail, setLoadingDetail] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [actionMsg, setActionMsg] = useState<string | null>(null);

  const [showCreate, setShowCreate] = useState(false);
  const [newTitle, setNewTitle] = useState("");
  const [newQuestion, setNewQuestion] = useState("");
  const [newDescription, setNewDescription] = useState("");
  const [newSeverity, setNewSeverity] = useState<InvestigationSeverity>("medium");
  const [newAsOf, setNewAsOf] = useState("");
  const [newAutoQuery, setNewAutoQuery] = useState(true);
  const [submitting, setSubmitting] = useState(false);

  const [rerunAsOf, setRerunAsOf] = useState("");
  const [rerunning, setRerunning] = useState(false);

  const [noteType, setNoteType] = useState<InvestigationNoteType>("finding");
  const [noteBody, setNoteBody] = useState("");
  const [noteCited, setNoteCited] = useState("");
  const [addingNote, setAddingNote] = useState(false);

  const loadList = useCallback(
    async (signal?: AbortSignal) => {
      setLoadingList(true);
      try {
        const res = await fetchInvestigations(
          statusFilter ? { status: statusFilter } : undefined,
          signal
        );
        if (signal?.aborted) return;
        setItems(res.investigations);
        setSelectedId((prev) => {
          if (prev && res.investigations.some((i) => i.investigation_id === prev)) {
            return prev;
          }
          return res.investigations[0]?.investigation_id || null;
        });
        setError(null);
      } catch (err) {
        if ((err as { name?: string })?.name === "AbortError") return;
        setError((err as Error).message || "Failed to load investigations.");
      } finally {
        if (!signal?.aborted) setLoadingList(false);
      }
    },
    [statusFilter]
  );

  useEffect(() => {
    const ctrl = new AbortController();
    loadList(ctrl.signal);
    return () => ctrl.abort();
  }, [loadList]);

  useEffect(() => {
    if (!selectedId) {
      setDetail(null);
      return;
    }
    const ctrl = new AbortController();
    setLoadingDetail(true);
    fetchInvestigationById(selectedId, ctrl.signal)
      .then((res) => {
        if (ctrl.signal.aborted) return;
        setDetail(res);
        setRerunAsOf(res.as_of || "");
        setError(null);
      })
      .catch((err) => {
        if ((err as { name?: string })?.name === "AbortError") return;
        setError((err as Error).message || "Unable to fetch investigation details.");
      })
      .finally(() => {
        if (!ctrl.signal.aborted) setLoadingDetail(false);
      });
    return () => ctrl.abort();
  }, [selectedId]);

  const handleCreate = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!newTitle.trim()) return;
    setSubmitting(true);
    setError(null);
    setActionMsg(null);
    try {
      const created = await createInvestigation({
        title: newTitle.trim(),
        question: newQuestion.trim(),
        description: newDescription.trim(),
        severity: newSeverity,
        as_of: newAsOf.trim() || null,
        auto_populate_from_query: Boolean(newAutoQuery && newQuestion.trim()),
      });
      setNewTitle("");
      setNewQuestion("");
      setNewDescription("");
      setNewAsOf("");
      setShowCreate(false);
      setActionMsg(`Created investigation ${created.investigation_id}.`);
      await loadList();
      setSelectedId(created.investigation_id);
      setDetail(created);
    } catch (err) {
      setError((err as Error).message || "Failed to create investigation.");
    } finally {
      setSubmitting(false);
    }
  };

  const handleUpdateField = async (patch: {
    status?: InvestigationStatus;
    severity?: InvestigationSeverity;
  }) => {
    if (!detail) return;
    setError(null);
    try {
      const updated = await updateInvestigation(detail.investigation_id, {
        ...patch,
        expected_version: detail.version,
      });
      setDetail(updated);
      setActionMsg(`Updated ${updated.investigation_id} (v${updated.version}).`);
      await loadList();
    } catch (err) {
      setError((err as Error).message || "Failed to update investigation.");
    }
  };

  const handleRerunQuery = async () => {
    if (!detail) return;
    setRerunning(true);
    setError(null);
    setActionMsg(null);
    try {
      const res = await runInvestigationQuery(detail.investigation_id, {
        as_of: rerunAsOf.trim() || null,
        retrieval_mode: "hybrid",
        save_snapshot: true,
      });
      setDetail(res.investigation);
      setActionMsg(
        `Refreshed snapshot v${res.investigation.version} (${res.investigation.evidence_count} evidence records).`
      );
      await loadList();
    } catch (err) {
      setError((err as Error).message || "Failed to execute investigation query.");
    } finally {
      setRerunning(false);
    }
  };

  const handleAddNote = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!detail || !noteBody.trim()) return;
    setAddingNote(true);
    setError(null);
    try {
      const cited = noteCited
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean);
      const createdNote = await addInvestigationNote(detail.investigation_id, {
        note_type: noteType,
        body: noteBody.trim(),
        cited_source_ids: cited,
      });
      setDetail((prev) =>
        prev
          ? {
              ...prev,
              note_count: prev.note_count + 1,
              notes: [...prev.notes, createdNote],
            }
          : prev
      );
      setNoteBody("");
      setNoteCited("");
      setActionMsg("Added collaboration note.");
    } catch (err) {
      setError((err as Error).message || "Failed to add note.");
    } finally {
      setAddingNote(false);
    }
  };

  const handleDelete = async () => {
    if (!detail) return;
    setError(null);
    try {
      await deleteInvestigation(detail.investigation_id);
      setActionMsg(`Deleted investigation ${detail.investigation_id}.`);
      setDetail(null);
      setSelectedId(null);
      await loadList();
    } catch (err) {
      setError((err as Error).message || "Failed to delete investigation.");
    }
  };

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-2xl border border-navy-700/80 bg-navy-900 p-4">
        <div>
          <h2 className="flex items-center gap-2 font-display text-lg font-bold text-white">
            <Briefcase className="h-5 w-5 text-cyan-400" />
            Enterprise Investigation Workspace
          </h2>
          <p className="text-xs text-slate-400">
            Tenant-partitioned forensic cases, saved snapshots, temporal re-execution, and analyst collaboration notes.
          </p>
        </div>
        <div className="flex items-center gap-2">
          <button
            type="button"
            onClick={() => loadList()}
            className="inline-flex items-center gap-1.5 rounded-lg border border-navy-600 bg-navy-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:border-blue-500"
          >
            <RefreshCw className="h-3.5 w-3.5" />
            Refresh
          </button>
          <button
            type="button"
            onClick={() => setShowCreate((v) => !v)}
            className="inline-flex items-center gap-1.5 rounded-lg bg-blue-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-blue-500"
          >
            <Plus className="h-3.5 w-3.5" />
            New Investigation
          </button>
        </div>
      </div>

      {error && (
        <div className="rounded-xl border border-rose-500/40 bg-rose-500/10 px-4 py-2.5 text-xs text-rose-200">
          {error}
        </div>
      )}
      {actionMsg && (
        <div className="flex items-center gap-2 rounded-xl border border-emerald-500/40 bg-emerald-500/10 px-4 py-2.5 text-xs text-emerald-200">
          <CheckCircle2 className="h-4 w-4 text-emerald-400" />
          {actionMsg}
        </div>
      )}

      {showCreate && (
        <form
          onSubmit={handleCreate}
          className="space-y-3 rounded-2xl border border-blue-500/40 bg-navy-900 p-4"
        >
          <h3 className="font-display text-sm font-bold text-white">Create Forensic Case</h3>
          <div className="grid gap-3 md:grid-cols-2">
            <input
              type="text"
              required
              value={newTitle}
              onChange={(e) => setNewTitle(e.target.value)}
              placeholder="Investigation title (e.g., AWS to GCP KMS Parity Review)"
              className="rounded-lg border border-navy-700 bg-navy-950 px-3 py-2 text-xs text-slate-100 placeholder-slate-500 focus:border-blue-500 focus:outline-none"
            />
            <div className="flex gap-2">
              <select
                value={newSeverity}
                onChange={(e) => setNewSeverity(e.target.value as InvestigationSeverity)}
                className="rounded-lg border border-navy-700 bg-navy-950 px-3 py-2 text-xs text-slate-100 focus:outline-none"
              >
                <option value="low">Severity: Low</option>
                <option value="medium">Severity: Medium</option>
                <option value="high">Severity: High</option>
                <option value="critical">Severity: Critical</option>
              </select>
              <input
                type="text"
                value={newAsOf}
                onChange={(e) => setNewAsOf(e.target.value)}
                placeholder="Optional as_of (YYYY-MM-DD)"
                className="flex-1 rounded-lg border border-navy-700 bg-navy-950 px-3 py-2 text-xs text-slate-100 placeholder-slate-500 focus:outline-none"
              />
            </div>
          </div>
          <input
            type="text"
            value={newQuestion}
            onChange={(e) => setNewQuestion(e.target.value)}
            placeholder="Forensic question (if provided, can auto-populate GraphRAG evidence)"
            className="w-full rounded-lg border border-navy-700 bg-navy-950 px-3 py-2 text-xs text-slate-100 placeholder-slate-500 focus:border-blue-500 focus:outline-none"
          />
          <textarea
            rows={2}
            value={newDescription}
            onChange={(e) => setNewDescription(e.target.value)}
            placeholder="Investigation scope, hypothesis, or context..."
            className="w-full rounded-lg border border-navy-700 bg-navy-950 px-3 py-2 text-xs text-slate-100 placeholder-slate-500 focus:border-blue-500 focus:outline-none"
          />
          <div className="flex items-center justify-between">
            <label className="flex items-center gap-2 text-xs text-slate-300">
              <input
                type="checkbox"
                checked={newAutoQuery}
                onChange={(e) => setNewAutoQuery(e.target.checked)}
                className="rounded border-navy-600 bg-navy-950"
              />
              Auto-populate evidence & citations via Temporal GraphRAG
            </label>
            <div className="flex gap-2">
              <button
                type="button"
                onClick={() => setShowCreate(false)}
                className="rounded-lg border border-navy-600 px-3 py-1.5 text-xs text-slate-300"
              >
                Cancel
              </button>
              <button
                type="submit"
                disabled={submitting || !newTitle.trim()}
                className="rounded-lg bg-blue-600 px-4 py-1.5 text-xs font-semibold text-white hover:bg-blue-500 disabled:opacity-40"
              >
                {submitting ? "Creating..." : "Create Case"}
              </button>
            </div>
          </div>
        </form>
      )}

      <div className="grid grid-cols-1 gap-4 lg:grid-cols-12">
        {/* Left List */}
        <aside className="rounded-2xl border border-navy-700/80 bg-navy-900 p-4 lg:col-span-4">
          <div className="flex flex-wrap gap-1 border-b border-navy-800 pb-3">
            {["", "open", "in_review", "resolved", "archived"].map((st) => (
              <button
                key={st || "all"}
                type="button"
                onClick={() => setStatusFilter(st)}
                className={`rounded-md px-2.5 py-1 text-[11px] font-medium transition ${
                  statusFilter === st
                    ? "bg-blue-600 text-white"
                    : "bg-navy-800 text-slate-300 hover:bg-navy-700"
                }`}
              >
                {st || "All"}
              </button>
            ))}
          </div>

          <div className="mt-3 max-h-[560px] space-y-2 overflow-y-auto pr-1">
            {loadingList ? (
              <p className="py-8 text-center text-xs text-slate-400">Loading cases...</p>
            ) : items.length === 0 ? (
              <p className="py-8 text-center text-xs text-slate-500">
                No investigations saved in this workspace yet.
              </p>
            ) : (
              items.map((inv) => (
                <button
                  key={inv.investigation_id}
                  type="button"
                  onClick={() => setSelectedId(inv.investigation_id)}
                  className={`w-full rounded-xl border p-3 text-left transition ${
                    selectedId === inv.investigation_id
                      ? "border-blue-500 bg-blue-500/10"
                      : "border-navy-700 bg-navy-950/70 hover:border-blue-500/40"
                  }`}
                >
                  <div className="flex items-start justify-between gap-2">
                    <span className="line-clamp-1 text-xs font-semibold text-white">
                      {inv.title}
                    </span>
                    <span
                      className={`shrink-0 rounded-full border px-2 py-0.5 text-[10px] uppercase ${
                        STATUS_BADGE[inv.status] || STATUS_BADGE.open
                      }`}
                    >
                      {inv.status}
                    </span>
                  </div>
                  {inv.question && (
                    <p className="mt-1 line-clamp-2 text-[11px] text-slate-400">
                      {inv.question}
                    </p>
                  )}
                  <div className="mt-2 flex flex-wrap items-center gap-2 text-[10px] text-slate-400">
                    <span
                      className={`rounded border px-1.5 py-0.5 uppercase ${
                        SEVERITY_BADGE[inv.severity] || SEVERITY_BADGE.medium
                      }`}
                    >
                      {inv.severity}
                    </span>
                    <span>v{inv.version}</span>
                    <span>{inv.citation_count} citations</span>
                    <span>{inv.note_count} notes</span>
                  </div>
                </button>
              ))
            )}
          </div>
        </aside>

        {/* Right Detail */}
        <section className="rounded-2xl border border-navy-700/80 bg-navy-900 p-5 lg:col-span-8">
          {!selectedId || !detail ? (
            <div className="py-16 text-center text-xs text-slate-500">
              {loadingDetail ? "Loading investigation detail..." : "Select an investigation to inspect evidence, timeline, and collaboration notes."}
            </div>
          ) : (
            <div className="space-y-4">
              <div className="flex flex-wrap items-start justify-between gap-3 border-b border-navy-800 pb-4">
                <div>
                  <div className="flex items-center gap-2">
                    <span className="font-mono text-[11px] text-cyan-300">
                      {detail.investigation_id}
                    </span>
                    <span className="rounded bg-navy-800 px-1.5 py-0.5 text-[10px] text-slate-300">
                      v{detail.version}
                    </span>
                  </div>
                  <h3 className="mt-1 font-display text-base font-bold text-white">
                    {detail.title}
                  </h3>
                  {detail.description && (
                    <p className="mt-1 text-xs text-slate-400">{detail.description}</p>
                  )}
                </div>

                <div className="flex flex-wrap items-center gap-2">
                  <select
                    aria-label="Investigation Status"
                    value={detail.status}
                    onChange={(e) =>
                      handleUpdateField({ status: e.target.value as InvestigationStatus })
                    }
                    className="rounded-lg border border-navy-700 bg-navy-950 px-2.5 py-1.5 text-xs text-slate-100"
                  >
                    <option value="open">Open</option>
                    <option value="in_review">In Review</option>
                    <option value="resolved">Resolved</option>
                    <option value="archived">Archived</option>
                  </select>
                  <select
                    aria-label="Investigation Severity"
                    value={detail.severity}
                    onChange={(e) =>
                      handleUpdateField({ severity: e.target.value as InvestigationSeverity })
                    }
                    className="rounded-lg border border-navy-700 bg-navy-950 px-2.5 py-1.5 text-xs text-slate-100"
                  >
                    <option value="low">Low</option>
                    <option value="medium">Medium</option>
                    <option value="high">High</option>
                    <option value="critical">Critical</option>
                  </select>
                  {onOpenGraph && detail.subgraph?.nodes?.length > 0 && (
                    <button
                      type="button"
                      onClick={() => onOpenGraph(detail.subgraph.nodes[0]?.label || "")}
                      className="inline-flex items-center gap-1 rounded-lg border border-blue-500/40 bg-blue-500/10 px-2.5 py-1.5 text-xs text-blue-300 hover:bg-blue-500/20"
                    >
                      <GitFork className="h-3.5 w-3.5" />
                      Graph
                    </button>
                  )}
                  <button
                    type="button"
                    onClick={handleDelete}
                    title="Delete Investigation"
                    className="rounded-lg border border-rose-500/40 bg-rose-500/10 p-1.5 text-rose-300 hover:bg-rose-500/20"
                  >
                    <Trash2 className="h-3.5 w-3.5" />
                  </button>
                </div>
              </div>

              {/* Re-run Temporal Query Bar */}
              {detail.question && (
                <div className="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-navy-700 bg-navy-950/70 p-3">
                  <div className="text-xs text-slate-200">
                    <span className="font-semibold text-cyan-300">Query:</span> {detail.question}
                  </div>
                  <div className="flex items-center gap-2">
                    <input
                      type="text"
                      value={rerunAsOf}
                      onChange={(e) => setRerunAsOf(e.target.value)}
                      placeholder="as_of YYYY-MM-DD"
                      className="w-36 rounded-lg border border-navy-700 bg-navy-900 px-2.5 py-1 text-xs text-slate-100 placeholder-slate-500"
                    />
                    <button
                      type="button"
                      disabled={rerunning}
                      onClick={handleRerunQuery}
                      className="inline-flex items-center gap-1 rounded-lg bg-blue-600 px-3 py-1 text-xs font-semibold text-white hover:bg-blue-500 disabled:opacity-40"
                    >
                      <Play className="h-3 w-3" />
                      {rerunning ? "Running..." : "Re-run Query"}
                    </button>
                  </div>
                </div>
              )}

              {/* Sub-tabs */}
              <div className="flex gap-2 border-b border-navy-800 pb-2">
                {[
                  { id: "findings", label: `Findings & Citations (${detail.citations.length})` },
                  { id: "timeline", label: `Evidence & Timeline (${detail.timeline_events.length})` },
                  { id: "notes", label: `Collaboration Notes (${detail.notes.length})` },
                ].map((t) => (
                  <button
                    key={t.id}
                    type="button"
                    onClick={() => setActiveTab(t.id as "findings" | "timeline" | "notes")}
                    className={`rounded-lg px-3 py-1.5 text-xs font-medium ${
                      activeTab === t.id
                        ? "bg-blue-600/20 text-blue-300 ring-1 ring-blue-500/40"
                        : "text-slate-400 hover:bg-navy-800 hover:text-slate-200"
                    }`}
                  >
                    {t.label}
                  </button>
                ))}
              </div>

              {activeTab === "findings" && (
                <div className="space-y-4">
                  <div className="rounded-xl border border-navy-700 bg-navy-950/70 p-4">
                    <div className="mb-2 flex items-center justify-between text-[11px] text-slate-400">
                      <span>Saved Forensic Snapshot</span>
                      {detail.synthesis_mode && (
                        <span className="rounded bg-navy-800 px-2 py-0.5 font-mono text-[10px] text-cyan-300">
                          {detail.synthesis_mode}
                        </span>
                      )}
                    </div>
                    <pre className="whitespace-pre-wrap font-sans text-xs leading-relaxed text-slate-200">
                      {detail.answer_snapshot || "No AI synthesis snapshot recorded yet. Use Re-run Query above."}
                    </pre>
                  </div>

                  {detail.citations.length > 0 && (
                    <div className="space-y-2">
                      <h4 className="text-xs font-semibold uppercase tracking-wider text-slate-400">
                        Verified Source Citations
                      </h4>
                      {detail.citations.map((c) => (
                        <div
                          key={c.source_id}
                          className="flex items-start justify-between gap-3 rounded-xl border border-navy-700 bg-navy-950/60 p-3 text-xs"
                        >
                          <div>
                            <div className="flex items-center gap-2">
                              <span className="font-mono font-bold text-blue-300">
                                {c.source_id}
                              </span>
                              <span className="rounded bg-navy-800 px-1.5 py-0.5 text-[10px] uppercase text-slate-300">
                                {c.source_type}
                              </span>
                              <span className="text-[11px] text-slate-400">
                                {c.timestamp?.slice(0, 10)}
                              </span>
                            </div>
                            <p className="mt-1 text-slate-300">{c.excerpt}</p>
                          </div>
                          {onOpenSource && (
                            <button
                              type="button"
                              onClick={() => onOpenSource(c.source_id)}
                              className="shrink-0 rounded-md border border-navy-600 p-1.5 text-blue-300 hover:border-blue-400"
                              title="Open Source Record"
                            >
                              <ExternalLink className="h-3.5 w-3.5" />
                            </button>
                          )}
                        </div>
                      ))}
                    </div>
                  )}
                </div>
              )}

              {activeTab === "timeline" && (
                <div className="space-y-3">
                  <div className="rounded-xl border border-navy-700 bg-navy-950/70 p-3 text-xs text-slate-300">
                    Subgraph Context: <span className="font-semibold text-white">{detail.subgraph?.nodes?.length || 0}</span> nodes,{" "}
                    <span className="font-semibold text-white">{detail.subgraph?.edges?.length || 0}</span> edges,{" "}
                    <span className="font-semibold text-white">{detail.conflicts?.length || 0}</span> detected conflicts/corrections.
                  </div>
                  {detail.timeline_events.length === 0 ? (
                    <p className="py-6 text-center text-xs text-slate-500">
                      No timeline events captured in this investigation snapshot.
                    </p>
                  ) : (
                    detail.timeline_events.map((ev, idx) => (
                      <div
                        key={`${ev.source_id || idx}`}
                        className="rounded-xl border border-navy-700 bg-navy-950/60 p-3 text-xs"
                      >
                        <div className="flex items-center justify-between gap-2">
                          <span className="inline-flex items-center gap-1.5 font-mono font-semibold text-blue-300">
                            <CalendarClock className="h-3.5 w-3.5 text-cyan-400" />
                            {ev.timestamp?.slice(0, 19).replace("T", " ")} — {ev.source_id}
                          </span>
                          <span className="rounded bg-navy-800 px-2 py-0.5 text-[10px] uppercase text-slate-300">
                            {ev.source_type}
                          </span>
                        </div>
                        <p className="mt-1.5 text-slate-300">{ev.summary}</p>
                      </div>
                    ))
                  )}
                </div>
              )}

              {activeTab === "notes" && (
                <div className="space-y-4">
                  <form
                    onSubmit={handleAddNote}
                    className="space-y-2 rounded-xl border border-navy-700 bg-navy-950/70 p-3"
                  >
                    <div className="flex flex-wrap gap-2">
                      <select
                        value={noteType}
                        onChange={(e) => setNoteType(e.target.value as InvestigationNoteType)}
                        className="rounded-lg border border-navy-700 bg-navy-900 px-2.5 py-1.5 text-xs text-slate-100"
                      >
                        <option value="finding">Finding</option>
                        <option value="hypothesis">Hypothesis</option>
                        <option value="comment">Comment</option>
                        <option value="handoff">Handoff</option>
                      </select>
                      <input
                        type="text"
                        value={noteCited}
                        onChange={(e) => setNoteCited(e.target.value)}
                        placeholder="Cited source IDs (comma separated)"
                        className="flex-1 rounded-lg border border-navy-700 bg-navy-900 px-3 py-1.5 text-xs text-slate-100 placeholder-slate-500"
                      />
                    </div>
                    <div className="flex gap-2">
                      <textarea
                        rows={2}
                        required
                        value={noteBody}
                        onChange={(e) => setNoteBody(e.target.value)}
                        placeholder="Document finding, alternative hypothesis, or analyst handoff note..."
                        className="flex-1 rounded-lg border border-navy-700 bg-navy-900 px-3 py-2 text-xs text-slate-100 placeholder-slate-500"
                      />
                      <button
                        type="submit"
                        disabled={addingNote || !noteBody.trim()}
                        className="inline-flex items-center gap-1.5 self-end rounded-lg bg-blue-600 px-3.5 py-2 text-xs font-semibold text-white hover:bg-blue-500 disabled:opacity-40"
                      >
                        <MessageSquarePlus className="h-3.5 w-3.5" />
                        {addingNote ? "Saving..." : "Add Note"}
                      </button>
                    </div>
                  </form>

                  <div className="space-y-2">
                    {detail.notes.length === 0 ? (
                      <p className="py-6 text-center text-xs text-slate-500">
                        No analyst notes added yet.
                      </p>
                    ) : (
                      detail.notes.map((n) => (
                        <div
                          key={n.note_id}
                          className="rounded-xl border border-navy-700 bg-navy-950/60 p-3 text-xs"
                        >
                          <div className="flex items-center justify-between gap-2 text-[11px] text-slate-400">
                            <span className="font-semibold uppercase text-cyan-300">
                              {n.note_type}
                            </span>
                            <span>
                              {n.author_user_id || "analyst"} · {n.created_at}
                            </span>
                          </div>
                          <p className="mt-1.5 text-slate-200">{n.body}</p>
                          {n.cited_source_ids.length > 0 && (
                            <div className="mt-2 flex flex-wrap gap-1.5">
                              {n.cited_source_ids.map((sid) => (
                                <button
                                  key={sid}
                                  type="button"
                                  onClick={() => onOpenSource?.(sid)}
                                  className="rounded bg-blue-500/15 px-2 py-0.5 font-mono text-[10px] text-blue-300 hover:bg-blue-500/25"
                                >
                                  [{sid}]
                                </button>
                              ))}
                            </div>
                          )}
                        </div>
                      ))
                    )}
                  </div>
                </div>
              )}
            </div>
          )}
        </section>
      </div>
    </div>
  );
}
