"use client";

import React, { useCallback, useEffect, useRef, useState } from "react";
import {
  Calendar,
  Clock,
  FileCode2,
  Filter,
  MessageSquare,
  Search,
  Sparkles,
  User,
} from "lucide-react";
import { fetchTimeline, isAbortError } from "../lib/api";
import type { TimelineEvent } from "../lib/types";

interface TimelineViewProps {
  onInvestigateEvent?: (question: string) => void;
  onJumpToGraph?: (entity: string) => void;
}

export function TimelineView({
  onInvestigateEvent,
  onJumpToGraph,
}: TimelineViewProps) {
  const [events, setEvents] = useState<TimelineEvent[]>([]);
  const [selected, setSelected] = useState<TimelineEvent | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  const [startDate, setStartDate] = useState("");
  const [endDate, setEndDate] = useState("");
  const [person, setPerson] = useState("");
  const [technology, setTechnology] = useState("");
  const [eventType, setEventType] = useState("");
  const [sourceType, setSourceType] = useState("");
  const [search, setSearch] = useState("");

  const [debouncedText, setDebouncedText] = useState({ person: "", technology: "", search: "" });
  const abortRef = useRef<AbortController | null>(null);

  useEffect(() => {
    const timer = setTimeout(() => setDebouncedText({ person, technology, search }), 250);
    return () => clearTimeout(timer);
  }, [person, technology, search]);

  const loadTimeline = useCallback(async () => {
    abortRef.current?.abort();
    const controller = new AbortController();
    abortRef.current = controller;

    setLoading(true);
    setError("");
    try {
      const res = await fetchTimeline(
        {
          start_date: startDate ? `${startDate}T00:00:00Z` : undefined,
          end_date: endDate ? `${endDate}T23:59:59Z` : undefined,
          person: debouncedText.person,
          technology: debouncedText.technology,
          event_type: eventType,
          source_type: sourceType,
          search: debouncedText.search,
        },
        controller.signal
      );
      if (controller.signal.aborted) return;
      setEvents(res.events);
      if (res.events.length > 0) {
        setSelected((prev) =>
          prev && res.events.some((e) => e.source_id === prev.source_id)
            ? prev
            : res.events[0]
        );
      } else {
        setSelected(null);
      }
    } catch (err) {
      if (isAbortError(err)) return;
      setError(err instanceof Error ? err.message : "Failed to load timeline.");
    } finally {
      if (!controller.signal.aborted) {
        setLoading(false);
      }
    }
  }, [startDate, endDate, debouncedText, eventType, sourceType]);

  useEffect(() => {
    loadTimeline();
    return () => abortRef.current?.abort();
  }, [loadTimeline]);

  return (
    <div className="space-y-4">
      {/* Filter Bar */}
      <div className="rounded-2xl border border-navy-700/80 bg-navy-900 p-4">
        <div className="grid grid-cols-1 gap-3 md:grid-cols-2 lg:grid-cols-6">
          <div className="relative lg:col-span-2">
            <Search className="pointer-events-none absolute left-3 top-2.5 h-4 w-4 text-slate-400" />
            <input
              type="text"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="Search events, IDs, or text..."
              className="w-full rounded-xl border border-navy-700 bg-navy-950 py-2 pl-9 pr-3 text-xs text-slate-100 placeholder-slate-500 focus:border-blue-500 focus:outline-none"
            />
          </div>
          <input
            type="text"
            value={person}
            onChange={(e) => setPerson(e.target.value)}
            placeholder="Person (e.g. Alice, Chen)"
            className="rounded-xl border border-navy-700 bg-navy-950 px-3 py-2 text-xs text-slate-100 placeholder-slate-500 focus:border-blue-500 focus:outline-none"
          />
          <input
            type="text"
            value={technology}
            onChange={(e) => setTechnology(e.target.value)}
            placeholder="Technology (e.g. GCP, AWS)"
            className="rounded-xl border border-navy-700 bg-navy-950 px-3 py-2 text-xs text-slate-100 placeholder-slate-500 focus:border-blue-500 focus:outline-none"
          />
          <select
            value={sourceType}
            onChange={(e) => setSourceType(e.target.value)}
            aria-label="Filter by source type"
            className="rounded-xl border border-navy-700 bg-navy-950 px-3 py-2 text-xs text-slate-200"
          >
            <option value="">All Sources</option>
            <option value="slack">Slack</option>
            <option value="github">GitHub</option>
            <option value="jira">Jira</option>
            <option value="document">Document</option>
          </select>
          <select
            value={eventType}
            onChange={(e) => setEventType(e.target.value)}
            aria-label="Filter by event type"
            className="rounded-xl border border-navy-700 bg-navy-950 px-3 py-2 text-xs text-slate-200"
          >
            <option value="">All Event Types</option>
            <option value="RAISED_CONCERN">RAISED_CONCERN</option>
            <option value="ADVOCATED_FOR">ADVOCATED_FOR</option>
            <option value="ARGUED_AGAINST">ARGUED_AGAINST</option>
            <option value="DECIDED">DECIDED</option>
            <option value="COMMITTED_CODE">COMMITTED_CODE</option>
            <option value="IMPLEMENTED">IMPLEMENTED</option>
            <option value="RESOLVED">RESOLVED</option>
            <option value="EVALUATED">EVALUATED</option>
          </select>
        </div>

        <div className="mt-3 flex flex-wrap items-center justify-between gap-3 text-xs text-slate-400">
          <div className="flex flex-wrap items-center gap-2">
            <Calendar className="h-3.5 w-3.5" />
            <span>Date Range:</span>
            <input
              type="date"
              value={startDate}
              onChange={(e) => setStartDate(e.target.value)}
              className="rounded-lg border border-navy-700 bg-navy-950 px-2 py-1 text-xs text-slate-200"
            />
            <span>to</span>
            <input
              type="date"
              value={endDate}
              onChange={(e) => setEndDate(e.target.value)}
              className="rounded-lg border border-navy-700 bg-navy-950 px-2 py-1 text-xs text-slate-200"
            />
            {(startDate || endDate || person || technology || eventType || sourceType || search) && (
              <button
                type="button"
                onClick={() => {
                  setStartDate("");
                  setEndDate("");
                  setPerson("");
                  setTechnology("");
                  setEventType("");
                  setSourceType("");
                  setSearch("");
                }}
                className="ml-2 text-blue-400 hover:underline"
              >
                Reset
              </button>
            )}
          </div>
          <div className="flex items-center gap-2">
            <Filter className="h-3.5 w-3.5" />
            <span>
              Showing <strong className="text-slate-200">{events.length}</strong> chronological
              events
            </span>
          </div>
        </div>
      </div>

      {error && (
        <div className="rounded-xl border border-rose-500/40 bg-rose-500/10 p-3 text-xs text-rose-200">
          {error}
        </div>
      )}

      {/* Split View: Chronological Feed + Selected Event Evidence Inspector */}
      <div className="grid grid-cols-1 gap-6 lg:grid-cols-12">
        <div className="max-h-[620px] overflow-y-auto rounded-2xl border border-navy-700/80 bg-navy-900 p-5 lg:col-span-7">
          {loading ? (
            <div className="py-12 text-center text-xs text-slate-400">
              Loading chronological timeline...
            </div>
          ) : events.length === 0 ? (
            <div className="py-12 text-center text-xs text-slate-400">
              No historical events match your current filters. Ingest the sample corpus on the
              Dashboard or adjust filters.
            </div>
          ) : (
            <div className="relative border-l border-navy-700 pl-6 space-y-5">
              {events.map((ev) => {
                const isSelected = selected?.source_id === ev.source_id;
                return (
                  <article
                    key={ev.source_id}
                    onClick={() => setSelected(ev)}
                    className={`relative cursor-pointer rounded-xl border p-4 transition ${
                      isSelected
                        ? "border-blue-500 bg-navy-850 shadow-lg shadow-blue-950/50"
                        : "border-navy-700/80 bg-navy-950/60 hover:border-navy-600"
                    }`}
                  >
                    <span
                      className={`absolute -left-[31px] top-5 h-3 w-3 rounded-full border-2 border-navy-900 ${
                        isSelected ? "bg-cyan-400 ring-4 ring-cyan-400/20" : "bg-blue-500"
                      }`}
                    />
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex items-center gap-2 text-xs">
                        <Clock className="h-3.5 w-3.5 text-blue-400" />
                        <time className="font-mono font-semibold text-blue-300">
                          {ev.timestamp.slice(0, 10)}
                        </time>
                        <span className="rounded-md bg-navy-800 px-2 py-0.5 font-mono text-[10px] text-slate-300">
                          {ev.source_id}
                        </span>
                      </div>
                      <div className="flex items-center gap-1.5">
                        <span className="rounded-full border border-navy-600 bg-navy-900 px-2 py-0.5 text-[10px] font-semibold uppercase text-slate-300">
                          {ev.source_type}
                        </span>
                        <span className="rounded-full bg-indigo-500/20 px-2 py-0.5 font-mono text-[10px] text-indigo-300">
                          {ev.event_type}
                        </span>
                      </div>
                    </div>
                    <p className="mt-2.5 text-sm leading-relaxed text-slate-200">{ev.text}</p>
                    <div className="mt-3 flex flex-wrap gap-1.5">
                      {ev.people.map((p) => (
                        <span
                          key={p}
                          className="inline-flex items-center gap-1 rounded-md bg-sky-500/15 px-2 py-0.5 text-[10px] text-sky-300"
                        >
                          <User className="h-2.5 w-2.5" />
                          {p}
                        </span>
                      ))}
                      {ev.technologies.map((t) => (
                        <span
                          key={t}
                          className="rounded-md bg-cyan-500/15 px-2 py-0.5 text-[10px] text-cyan-300"
                        >
                          {t}
                        </span>
                      ))}
                    </div>
                  </article>
                );
              })}
            </div>
          )}
        </div>

        {/* Event Inspector */}
        <aside className="rounded-2xl border border-navy-700/80 bg-navy-900 p-5 lg:col-span-5">
          {!selected ? (
            <div className="flex h-full items-center justify-center text-xs text-slate-500">
              Select a chronological event to inspect evidence and extracted graph entities.
            </div>
          ) : (
            <div className="space-y-4">
              <div className="border-b border-navy-800 pb-3">
                <div className="flex items-center justify-between">
                  <span className="font-mono text-xs font-bold text-cyan-300">
                    {selected.source_id}
                  </span>
                  <span className="text-xs text-slate-400">
                    {new Date(selected.timestamp).toUTCString()}
                  </span>
                </div>
                <h3 className="mt-1.5 font-display text-base font-bold text-white">
                  {selected.title}
                </h3>
              </div>

              <div className="rounded-xl border border-navy-700 bg-navy-950 p-3.5 text-sm leading-relaxed text-slate-200">
                {selected.text}
              </div>

              <div>
                <h4 className="text-[11px] font-bold uppercase tracking-wider text-slate-400">
                  Graph Entities ({selected.entities.length})
                </h4>
                <div className="mt-2 flex flex-wrap gap-1.5">
                  {selected.entities.map((ent) => (
                    <button
                      key={ent}
                      type="button"
                      onClick={() => onJumpToGraph?.(ent)}
                      className="rounded-lg border border-navy-700 bg-navy-950 px-2.5 py-1 text-xs text-blue-300 hover:border-blue-400"
                    >
                      {ent}
                    </button>
                  ))}
                </div>
              </div>

              <div>
                <h4 className="text-[11px] font-bold uppercase tracking-wider text-slate-400">
                  Extracted Temporal Relationships ({selected.relationships.length})
                </h4>
                <div className="mt-2 max-h-[210px] space-y-2 overflow-y-auto pr-1">
                  {selected.relationships.map((rel, idx) => (
                    <div
                      key={idx}
                      className="rounded-xl border border-navy-800 bg-navy-950/70 px-3 py-2 text-xs"
                    >
                      <span className="font-semibold text-slate-100">
                        {rel.source_name || rel.source}
                      </span>{" "}
                      <span className="font-mono text-[11px] text-cyan-300">
                        {rel.relation}
                      </span>{" "}
                      <span className="font-semibold text-slate-100">
                        {rel.target_name || rel.target}
                      </span>
                    </div>
                  ))}
                </div>
              </div>

              {onInvestigateEvent && (
                <div className="flex gap-2 pt-2">
                  <button
                    type="button"
                    onClick={() =>
                      onInvestigateEvent(
                        `Explain the context and impact of record ${selected.source_id} (${selected.timestamp.slice(0, 10)})`
                      )
                    }
                    className="inline-flex flex-1 items-center justify-center gap-2 rounded-xl bg-blue-600 px-3 py-2 text-xs font-semibold text-white hover:bg-blue-500"
                  >
                    <MessageSquare className="h-3.5 w-3.5" />
                    Investigate Event in Chat
                  </button>
                  {selected.entities[0] && onJumpToGraph && (
                    <button
                      type="button"
                      onClick={() => onJumpToGraph(selected.entities[0])}
                      className="inline-flex items-center gap-1.5 rounded-xl border border-navy-600 bg-navy-800 px-3 py-2 text-xs font-semibold text-slate-200 hover:border-blue-400"
                    >
                      <Sparkles className="h-3.5 w-3.5" />
                      Graph
                    </button>
                  )}
                </div>
              )}

              {selected.metadata && Object.keys(selected.metadata).length > 0 && (
                <div className="rounded-xl border border-navy-800 bg-navy-950/60 p-3">
                  <div className="flex items-center gap-1.5 text-[11px] font-semibold text-slate-400">
                    <FileCode2 className="h-3.5 w-3.5" />
                    Source Metadata
                  </div>
                  <pre className="mt-1.5 overflow-x-auto font-mono text-[11px] text-slate-300">
                    {JSON.stringify(selected.metadata, null, 2)}
                  </pre>
                </div>
              )}
            </div>
          )}
        </aside>
      </div>
    </div>
  );
}
