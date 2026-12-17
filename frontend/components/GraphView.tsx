"use client";

import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Background,
  Controls,
  MiniMap,
  ReactFlow,
  type Edge,
  type Node,
  useEdgesState,
  useNodesState,
} from "@xyflow/react";
import {
  Calendar,
  Filter,
  GitBranch,
  Loader2,
  MessageSquare,
  RefreshCw,
  Search,
  Sparkles,
  X,
} from "lucide-react";
import { EntityNode } from "./EntityNode";
import { buildReactFlowElements } from "../lib/graphLayout";
import { fetchGraph, fetchGraphNode, isAbortError } from "../lib/api";
import type { GraphEdgeDTO, GraphNodeDTO, NodeDetailsResponse } from "../lib/types";

interface GraphViewProps {
  initialSearch?: string;
  onAskAboutEntity?: (question: string) => void;
  onSummarizeEntity?: (type: "person" | "technology" | "project", name: string) => void;
  onOpenSource?: (sourceId: string) => void;
}

const ENTITY_TYPES = [
  "Person",
  "Team",
  "Organization",
  "Technology",
  "Project",
  "Decision",
  "Event",
  "Problem",
];
const RELATION_TYPES = [
  "PROPOSED",
  "ADVOCATED_FOR",
  "ARGUED_AGAINST",
  "RAISED_CONCERN",
  "WORKED_ON",
  "COMMITTED_CODE",
  "IMPLEMENTED",
  "DECIDED",
  "DEPENDS_ON",
  "REPLACED",
  "CAUSED",
  "PARTICIPATED_IN",
  "RESOLVED",
  "EVALUATED",
  "DISCUSSED",
];

const nodeTypes = { entityNode: EntityNode };

export function GraphView({
  initialSearch = "",
  onAskAboutEntity,
  onSummarizeEntity,
  onOpenSource,
}: GraphViewProps) {
  const [rawNodes, setRawNodes] = useState<GraphNodeDTO[]>([]);
  const [rawEdges, setRawEdges] = useState<GraphEdgeDTO[]>([]);
  const [nodes, setNodes, onNodesChange] = useNodesState<Node>([]);
  const [edges, setEdges, onEdgesChange] = useEdgesState<Edge>([]);

  const [search, setSearch] = useState(initialSearch);
  const [debouncedSearch, setDebouncedSearch] = useState(initialSearch);
  const [selectedEntityTypes, setSelectedEntityTypes] = useState<string[]>([]);
  const [relationFilter, setRelationFilter] = useState("");
  const [startDate, setStartDate] = useState("");
  const [endDate, setEndDate] = useState("");

  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [demoMode, setDemoMode] = useState(false);

  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(null);
  const [nodeDetails, setNodeDetails] = useState<NodeDetailsResponse | null>(null);
  const [loadingDetails, setLoadingDetails] = useState(false);
  const [detailsError, setDetailsError] = useState("");

  const graphAbortRef = useRef<AbortController | null>(null);
  const nodeAbortRef = useRef<AbortController | null>(null);

  useEffect(() => {
    const timer = setTimeout(() => setDebouncedSearch(search), 250);
    return () => clearTimeout(timer);
  }, [search]);

  const loadGraph = useCallback(async () => {
    graphAbortRef.current?.abort();
    const controller = new AbortController();
    graphAbortRef.current = controller;

    setLoading(true);
    setError("");
    try {
      const res = await fetchGraph(
        {
          entity_types: selectedEntityTypes.length ? selectedEntityTypes : undefined,
          relation_types: relationFilter ? [relationFilter] : undefined,
          search: debouncedSearch.trim() || undefined,
          start_date: startDate ? `${startDate}T00:00:00Z` : undefined,
          end_date: endDate ? `${endDate}T23:59:59Z` : undefined,
        },
        controller.signal
      );
      if (!controller.signal.aborted) {
        setRawNodes(res.nodes);
        setRawEdges(res.edges);
        setDemoMode(res.demo_mode);
      }
    } catch (err) {
      if (isAbortError(err)) return;
      setError(err instanceof Error ? err.message : "Failed to load knowledge graph.");
    } finally {
      if (!controller.signal.aborted) {
        setLoading(false);
      }
    }
  }, [selectedEntityTypes, relationFilter, debouncedSearch, startDate, endDate]);

  useEffect(() => {
    loadGraph();
    return () => graphAbortRef.current?.abort();
  }, [loadGraph]);

  useEffect(() => {
    return () => nodeAbortRef.current?.abort();
  }, []);

  useEffect(() => {
    if (initialSearch) {
      setSearch(initialSearch);
      setDebouncedSearch(initialSearch);
    }
  }, [initialSearch]);

  const highlightIds = useMemo(() => {
    const set = new Set<string>();
    if (!selectedNodeId) return set;
    set.add(selectedNodeId);
    for (const edge of rawEdges) {
      if (edge.source === selectedNodeId) set.add(edge.target);
      if (edge.target === selectedNodeId) set.add(edge.source);
    }
    return set;
  }, [selectedNodeId, rawEdges]);

  useEffect(() => {
    const { nodes: rfNodes, edges: rfEdges } = buildReactFlowElements(
      rawNodes,
      rawEdges,
      selectedNodeId,
      highlightIds
    );
    setNodes(rfNodes);
    setEdges(rfEdges);
  }, [rawNodes, rawEdges, selectedNodeId, highlightIds, setNodes, setEdges]);

  async function handleNodeClick(_evt: React.MouseEvent, node: Node) {
    nodeAbortRef.current?.abort();
    const controller = new AbortController();
    nodeAbortRef.current = controller;

    setSelectedNodeId(node.id);
    setLoadingDetails(true);
    setDetailsError("");
    try {
      const detail = await fetchGraphNode(node.id, controller.signal);
      if (!controller.signal.aborted) {
        setNodeDetails(detail);
      }
    } catch (err) {
      if (isAbortError(err)) return;
      setNodeDetails(null);
      setDetailsError(err instanceof Error ? err.message : "Failed to load node details.");
    } finally {
      if (!controller.signal.aborted) {
        setLoadingDetails(false);
      }
    }
  }

  function toggleEntityType(t: string) {
    setSelectedEntityTypes((prev) =>
      prev.includes(t) ? prev.filter((item) => item !== t) : [...prev, t]
    );
  }

  return (
    <div className="space-y-4">
      {/* Filter Controls */}
      <div className="rounded-2xl border border-navy-700/80 bg-navy-900 p-4">
        <div className="flex flex-wrap items-center gap-3">
          <div className="relative flex-1 min-w-[200px]">
            <Search className="pointer-events-none absolute left-3 top-2.5 h-4 w-4 text-slate-400" />
            <input
              type="text"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="Filter nodes or evidence (e.g., GCP, Alice, Payments API)..."
              className="w-full rounded-xl border border-navy-700 bg-navy-950 py-2 pl-9 pr-3 text-xs text-slate-100 placeholder-slate-500 focus:border-blue-500 focus:outline-none"
            />
          </div>

          <select
            value={relationFilter}
            onChange={(e) => setRelationFilter(e.target.value)}
            aria-label="Filter by relationship type"
            className="rounded-xl border border-navy-700 bg-navy-950 px-3 py-2 text-xs text-slate-200 focus:border-blue-500 focus:outline-none"
          >
            <option value="">All Relationship Types</option>
            {RELATION_TYPES.map((rt) => (
              <option key={rt} value={rt}>
                {rt}
              </option>
            ))}
          </select>

          <div className="flex items-center gap-2 text-xs text-slate-300">
            <Calendar className="h-3.5 w-3.5 text-slate-400" />
            <input
              type="date"
              value={startDate}
              onChange={(e) => setStartDate(e.target.value)}
              aria-label="Graph start date"
              className="rounded-lg border border-navy-700 bg-navy-950 px-2 py-1.5 text-xs text-slate-200"
            />
            <span className="text-slate-500">to</span>
            <input
              type="date"
              value={endDate}
              onChange={(e) => setEndDate(e.target.value)}
              aria-label="Graph end date"
              className="rounded-lg border border-navy-700 bg-navy-950 px-2 py-1.5 text-xs text-slate-200"
            />
          </div>

          <button
            type="button"
            onClick={loadGraph}
            className="inline-flex items-center gap-1.5 rounded-xl border border-navy-600 bg-navy-800 px-3 py-2 text-xs font-semibold text-slate-200 hover:border-blue-400"
          >
            <RefreshCw className={`h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`} />
            Refresh
          </button>
        </div>

        <div className="mt-3 flex flex-wrap items-center justify-between gap-2">
          <div className="flex flex-wrap items-center gap-1.5">
            <span className="mr-1 inline-flex items-center gap-1 text-[11px] text-slate-400">
              <Filter className="h-3 w-3" /> Entity Types:
            </span>
            {ENTITY_TYPES.map((t) => {
              const active = selectedEntityTypes.includes(t);
              return (
                <button
                  key={t}
                  type="button"
                  onClick={() => toggleEntityType(t)}
                  className={`rounded-full border px-2.5 py-0.5 text-[11px] font-medium transition ${
                    active
                      ? "border-blue-400 bg-blue-500/20 text-blue-200"
                      : "border-navy-700 bg-navy-950 text-slate-400 hover:border-navy-600 hover:text-slate-200"
                  }`}
                >
                  {t}
                </button>
              );
            })}
            {(selectedEntityTypes.length > 0 || relationFilter || search || startDate || endDate) && (
              <button
                type="button"
                onClick={() => {
                  setSelectedEntityTypes([]);
                  setRelationFilter("");
                  setSearch("");
                  setStartDate("");
                  setEndDate("");
                }}
                className="ml-2 text-[11px] text-blue-400 hover:underline"
              >
                Clear filters
              </button>
            )}
          </div>
          <div className="flex items-center gap-3 text-[11px] text-slate-400">
            <span>
              <strong className="text-slate-200">{rawNodes.length}</strong> nodes ·{" "}
              <strong className="text-slate-200">{rawEdges.length}</strong> temporal edges
            </span>
            <span
              className={`rounded-full px-2 py-0.5 text-[10px] font-semibold ${
                demoMode
                  ? "bg-amber-500/15 text-amber-300"
                  : "bg-emerald-500/15 text-emerald-300"
              }`}
            >
              {demoMode ? "Demo Graph Mirror" : "Neo4j Live"}
            </span>
          </div>
        </div>
      </div>

      {error && (
        <div className="rounded-xl border border-rose-500/40 bg-rose-500/10 p-3 text-xs text-rose-200">
          {error}
        </div>
      )}

      {/* Main Graph Canvas + Node Details Drawer */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-12">
        <div
          className={`relative h-[610px] overflow-hidden rounded-2xl border border-navy-700/80 bg-navy-950 ${
            selectedNodeId ? "lg:col-span-8" : "lg:col-span-12"
          }`}
        >
          {rawNodes.length === 0 && !loading ? (
            <div className="flex h-full flex-col items-center justify-center p-6 text-center">
              <GitBranch className="h-10 w-10 text-navy-600" />
              <h3 className="mt-3 font-display text-base font-bold text-slate-200">
                No Graph Nodes Found
              </h3>
              <p className="mt-1 max-w-md text-xs text-slate-400">
                Ingest the sample corpus from the Dashboard or relax your active search/date
                filters to inspect extracted entities and temporal relationships.
              </p>
            </div>
          ) : (
            <ReactFlow
              nodes={nodes}
              edges={edges}
              nodeTypes={nodeTypes}
              onNodesChange={onNodesChange}
              onEdgesChange={onEdgesChange}
              onNodeClick={handleNodeClick}
              fitView
              fitViewOptions={{ padding: 0.18 }}
              minZoom={0.2}
              maxZoom={2}
            >
              <Background color="#1a2c50" gap={22} size={1} />
              <Controls />
              <MiniMap
                nodeColor={(n) => {
                  const t = String((n.data as { entityType?: string })?.entityType || "");
                  if (t === "Person") return "#38bdf8";
                  if (t === "Technology") return "#22d3ee";
                  if (t === "Project") return "#a78bfa";
                  if (t === "Decision") return "#fbbf24";
                  return "#60a5fa";
                }}
                maskColor="rgba(6, 11, 22, 0.72)"
              />
            </ReactFlow>
          )}
        </div>

        {/* Selected Node Details Panel */}
        {selectedNodeId && (
          <aside className="flex h-[610px] flex-col rounded-2xl border border-navy-700/80 bg-navy-900 p-4 lg:col-span-4">
            <div className="flex items-start justify-between border-b border-navy-800 pb-3">
              <div>
                <span className="rounded-full bg-blue-500/15 px-2 py-0.5 text-[10px] font-semibold uppercase text-blue-300">
                  {nodeDetails?.node.type || "Entity"}
                </span>
                <h3 className="mt-1.5 font-display text-lg font-bold text-white">
                  {nodeDetails?.node.name || selectedNodeId}
                </h3>
              </div>
              <button
                type="button"
                aria-label="Close node inspector"
                onClick={() => {
                  setSelectedNodeId(null);
                  setNodeDetails(null);
                }}
                className="rounded-lg p-1 text-slate-400 hover:bg-navy-800 hover:text-white"
              >
                <X className="h-4 w-4" />
              </button>
            </div>

            {loadingDetails ? (
              <div className="flex flex-1 items-center justify-center text-xs text-slate-400">
                <Loader2 className="mr-2 h-4 w-4 animate-spin" /> Loading neighborhood...
              </div>
            ) : detailsError ? (
              <div className="mt-4 rounded-xl border border-rose-500/40 bg-rose-500/10 p-3 text-xs text-rose-200">
                {detailsError}
              </div>
            ) : nodeDetails ? (
              <div className="mt-3 flex-1 space-y-4 overflow-y-auto pr-1">
                <div className="flex flex-wrap gap-2">
                  {onAskAboutEntity && (
                    <button
                      type="button"
                      onClick={() =>
                        onAskAboutEntity(
                          `What is the chronological history and role of ${nodeDetails.node.name}?`
                        )
                      }
                      className="inline-flex items-center gap-1.5 rounded-lg bg-blue-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-blue-500"
                    >
                      <MessageSquare className="h-3.5 w-3.5" />
                      Investigate
                    </button>
                  )}
                  {onSummarizeEntity &&
                    ["Person", "Technology", "Project"].includes(nodeDetails.node.type) && (
                      <button
                        type="button"
                        onClick={() =>
                          onSummarizeEntity(
                            nodeDetails.node.type.toLowerCase() as
                              | "person"
                              | "technology"
                              | "project",
                            nodeDetails.node.name
                          )
                        }
                        className="inline-flex items-center gap-1.5 rounded-lg border border-cyan-500/40 bg-cyan-500/10 px-3 py-1.5 text-xs font-semibold text-cyan-200 hover:bg-cyan-500/20"
                      >
                        <Sparkles className="h-3.5 w-3.5" />
                        Summarize
                      </button>
                    )}
                </div>

                <div>
                  <h4 className="text-[11px] font-bold uppercase tracking-wider text-slate-400">
                    Temporal Relationships ({nodeDetails.relationships.length})
                  </h4>
                  <div className="mt-2 space-y-2">
                    {nodeDetails.relationships.map((rel, idx) => (
                      <div
                        key={`${rel.source_id}-${idx}`}
                        className="rounded-xl border border-navy-700 bg-navy-950/70 p-2.5 text-xs"
                      >
                        <div className="font-semibold text-blue-300">
                          {rel.source_name || rel.source}{" "}
                          <span className="font-mono text-[10px] text-cyan-300">
                            -[{rel.relation}]-&gt;
                          </span>{" "}
                          {rel.target_name || rel.target}
                        </div>
                        <div className="mt-1 flex items-center justify-between text-[10px] text-slate-400">
                          <span>{rel.timestamp?.slice(0, 10)}</span>
                          <span className="font-mono">{rel.source_id}</span>
                        </div>
                        {rel.evidence && (
                          <p className="mt-1.5 text-[11px] text-slate-300">{rel.evidence}</p>
                        )}
                      </div>
                    ))}
                  </div>
                </div>

                <div>
                  <h4 className="text-[11px] font-bold uppercase tracking-wider text-slate-400">
                    Supporting Records ({nodeDetails.sources.length})
                  </h4>
                  <div className="mt-2 space-y-2">
                    {nodeDetails.sources.map((src) => (
                      <div
                        key={src.source_id}
                        onClick={() => onOpenSource?.(src.source_id)}
                        className={`rounded-xl border border-navy-800 bg-navy-950/50 p-2.5 text-xs ${
                          onOpenSource ? "cursor-pointer hover:border-blue-500/50" : ""
                        }`}
                      >
                        <div className="flex justify-between font-mono text-[10px] text-blue-300">
                          <span>{src.source_id}</span>
                          <span>{src.timestamp?.slice(0, 10)}</span>
                        </div>
                        <p className="mt-1 text-[11px] text-slate-300">{src.text}</p>
                      </div>
                    ))}
                  </div>
                </div>
              </div>
            ) : null}
          </aside>
        )}
      </div>
    </div>
  );
}
