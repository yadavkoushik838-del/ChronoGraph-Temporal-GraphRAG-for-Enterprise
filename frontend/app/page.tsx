"use client";

import React, { useCallback, useEffect, useRef, useState } from "react";
import {
  BarChart3,
  Briefcase,
  Clock,
  FileText,
  FlaskConical,
  LayoutDashboard,
  Menu,
  MessageSquare,
  Network,
  Settings,
  X,
} from "lucide-react";
import { fetchAnalytics, fetchHealth, isAbortError } from "../lib/api";
import type { AnalyticsData, HealthStatus, NavSection } from "../lib/types";
import { DashboardView } from "../components/DashboardView";
import { ChatView } from "../components/ChatView";
import { GraphView } from "../components/GraphView";
import { TimelineView } from "../components/TimelineView";
import { SourcesView } from "../components/SourcesView";
import { AnalyticsView } from "../components/AnalyticsView";
import { SettingsView } from "../components/SettingsView";
import { InvestigationsView } from "../components/InvestigationsView";
import { EvaluationsAIView } from "../components/EvaluationsAIView";

const NAV_ITEMS: Array<{
  id: NavSection;
  label: string;
  subtitle: string;
  icon: React.ReactNode;
}> = [
  {
    id: "dashboard",
    label: "Dashboard",
    subtitle: "Overview & telemetry",
    icon: <LayoutDashboard className="h-4 w-4" />,
  },
  {
    id: "chat",
    label: "AI Chat",
    subtitle: "Temporal GraphRAG",
    icon: <MessageSquare className="h-4 w-4" />,
  },
  {
    id: "investigations",
    label: "Investigations",
    subtitle: "Saved cases & notes",
    icon: <Briefcase className="h-4 w-4" />,
  },
  {
    id: "graph",
    label: "Knowledge Graph",
    subtitle: "Interactive entity graph",
    icon: <Network className="h-4 w-4" />,
  },
  {
    id: "timeline",
    label: "Timeline Explorer",
    subtitle: "Chronological events",
    icon: <Clock className="h-4 w-4" />,
  },
  {
    id: "sources",
    label: "Source Explorer",
    subtitle: "Slack, GitHub, Jira",
    icon: <FileText className="h-4 w-4" />,
  },
  {
    id: "evaluations",
    label: "AI & Evals",
    subtitle: "Gateway, quotas & evals",
    icon: <FlaskConical className="h-4 w-4" />,
  },
  {
    id: "analytics",
    label: "Analytics",
    subtitle: "Metrics & summaries",
    icon: <BarChart3 className="h-4 w-4" />,
  },
  {
    id: "settings",
    label: "Settings",
    subtitle: "Neo4j & Ollama",
    icon: <Settings className="h-4 w-4" />,
  },
];

export default function Home() {
  const [activeNav, setActiveNav] = useState<NavSection>("dashboard");
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);

  const [health, setHealth] = useState<HealthStatus | null>(null);
  const [analytics, setAnalytics] = useState<AnalyticsData | null>(null);
  const [loadingTelemetry, setLoadingTelemetry] = useState(true);
  const [backendError, setBackendError] = useState("");

  // Cross-view contextual navigation states
  const [chatSessionId, setChatSessionId] = useState<string | null>(null);
  const [chatPrompt, setChatPrompt] = useState<string | null>(null);
  const [graphSearchHint, setGraphSearchHint] = useState<string>("");
  const [selectedSourceId, setSelectedSourceId] = useState<string | null>(null);
  const [summarizeScopeTarget, setSummarizeScopeTarget] = useState<{
    targetType: "person" | "technology" | "project" | "period" | "community";
    targetName?: string;
  } | null>(null);

  const telemetryAbortRef = useRef<AbortController | null>(null);

  const refreshTelemetry = useCallback(async () => {
    telemetryAbortRef.current?.abort();
    const controller = new AbortController();
    telemetryAbortRef.current = controller;

    setLoadingTelemetry(true);
    setBackendError("");
    try {
      const [h, a] = await Promise.all([
        fetchHealth(controller.signal),
        fetchAnalytics(controller.signal),
      ]);
      if (!controller.signal.aborted) {
        setHealth(h);
        setAnalytics(a);
      }
    } catch (err) {
      if (isAbortError(err)) return;
      setBackendError(
        err instanceof Error
          ? err.message
          : "Backend API unreachable at configured NEXT_PUBLIC_API_URL."
      );
    } finally {
      if (!controller.signal.aborted) {
        setLoadingTelemetry(false);
      }
    }
  }, []);

  useEffect(() => {
    refreshTelemetry();
    return () => telemetryAbortRef.current?.abort();
  }, [refreshTelemetry]);

  const activeMeta = NAV_ITEMS.find((item) => item.id === activeNav) || NAV_ITEMS[0];

  return (
    <div className="flex min-h-screen bg-navy-950 text-slate-100">
      {/* Sidebar */}
      <aside
        className={`fixed inset-y-0 left-0 z-40 flex w-64 flex-col border-r border-navy-800 bg-navy-900 px-4 py-6 transition-transform lg:static lg:translate-x-0 ${
          mobileMenuOpen ? "translate-x-0" : "-translate-x-full"
        }`}
      >
        <div className="flex items-center justify-between px-2 pb-6">
          <div className="flex items-center gap-3">
            <div className="flex h-9 w-9 items-center justify-center rounded-xl bg-gradient-to-br from-blue-500 to-cyan-400 font-display text-lg font-extrabold text-navy-950 shadow-lg shadow-blue-500/25">
              C
            </div>
            <div>
              <div className="font-display text-base font-extrabold tracking-tight text-white">
                ChronoGraph
              </div>
              <div className="text-[9px] font-semibold uppercase tracking-[0.18em] text-blue-300/80">
                Enterprise Forensics
              </div>
            </div>
          </div>
          <button
            type="button"
            onClick={() => setMobileMenuOpen(false)}
            className="rounded-lg p-1 text-slate-400 lg:hidden"
          >
            <X className="h-5 w-5" />
          </button>
        </div>

        <div className="px-2 pb-2 text-[10px] font-bold uppercase tracking-[0.16em] text-slate-500">
          Intelligence Workspace
        </div>
        <nav className="flex-1 space-y-1">
          {NAV_ITEMS.map((item) => {
            const active = activeNav === item.id;
            return (
              <button
                key={item.id}
                type="button"
                onClick={() => {
                  setActiveNav(item.id);
                  setMobileMenuOpen(false);
                }}
                className={`flex w-full items-center gap-3 rounded-xl px-3 py-2.5 text-left transition ${
                  active
                    ? "bg-blue-600/20 text-white ring-1 ring-blue-500/40"
                    : "text-slate-300 hover:bg-navy-850 hover:text-white"
                }`}
              >
                <span className={active ? "text-blue-400" : "text-slate-400"}>
                  {item.icon}
                </span>
                <div>
                  <div className="text-xs font-semibold">{item.label}</div>
                  <div className="text-[10px] text-slate-400">{item.subtitle}</div>
                </div>
              </button>
            );
          })}
        </nav>

        <div className="mt-auto rounded-xl border border-navy-800 bg-navy-950/70 p-3 text-[11px]">
          <div className="flex items-center justify-between">
            <span className="text-slate-400">Graph Store</span>
            <span
              className={`font-semibold ${
                health?.neo4j_available ? "text-emerald-300" : "text-amber-300"
              }`}
            >
              {health?.neo4j_available ? "Neo4j Live" : "Demo Mode"}
            </span>
          </div>
          <div className="mt-1.5 flex items-center justify-between">
            <span className="text-slate-400">Local LLM</span>
            <span
              className={`truncate pl-2 font-mono text-[10px] ${
                health?.ollama_available ? "text-cyan-300" : "text-slate-400"
              }`}
            >
              {health?.ollama_available ? health.ollama_model : "Heuristic"}
            </span>
          </div>
        </div>
      </aside>

      {/* Main Column */}
      <div className="flex min-w-0 flex-1 flex-col">
        <header className="flex items-center justify-between border-b border-navy-800 bg-navy-900/70 px-6 py-4 backdrop-blur">
          <div className="flex items-center gap-3">
            <button
              type="button"
              aria-label="Open navigation"
              onClick={() => setMobileMenuOpen(true)}
              className="rounded-lg border border-navy-700 p-2 text-slate-300 lg:hidden"
            >
              <Menu className="h-4 w-4" />
            </button>
            <div>
              <div className="text-[10px] font-bold uppercase tracking-[0.18em] text-blue-400">
                TEMPORAL GRAPHRAG PLATFORM
              </div>
              <h1 className="font-display text-xl font-bold text-white">
                {activeMeta.label}
              </h1>
            </div>
          </div>

          <div className="flex items-center gap-2.5 text-xs">
            {!backendError && (health?.totals?.synthetic_records ?? 0) > 0 && (
              <span className="hidden items-center gap-1.5 rounded-full border border-amber-400/35 bg-amber-500/10 px-3 py-1 font-medium text-amber-200 sm:inline-flex">
                Synthetic Demo Data ({health?.totals?.synthetic_records})
              </span>
            )}
            <span
              className={`inline-flex items-center gap-1.5 rounded-full border px-3 py-1 font-medium ${
                backendError
                  ? "border-rose-500/40 bg-rose-500/10 text-rose-300"
                  : health?.neo4j_available
                  ? "border-emerald-500/30 bg-emerald-500/10 text-emerald-300"
                  : "border-amber-500/30 bg-amber-500/10 text-amber-300"
              }`}
            >
              <span
                className={`h-2 w-2 rounded-full ${
                  backendError
                    ? "bg-rose-400"
                    : health?.neo4j_available
                    ? "bg-emerald-400"
                    : "bg-amber-400"
                }`}
              />
              {backendError
                ? "API Offline"
                : health?.neo4j_available
                ? "Neo4j Connected"
                : "Demo Graph Mode"}
            </span>
          </div>
        </header>

        <main className="flex-1 p-5 lg:p-6">
          {backendError && (
            <div className="mb-4 rounded-xl border border-rose-500/40 bg-rose-500/10 px-4 py-3 text-xs text-rose-200">
              {backendError}
            </div>
          )}

          {activeNav === "dashboard" && (
            <DashboardView
              analytics={analytics}
              health={health}
              loading={loadingTelemetry}
              onRefresh={refreshTelemetry}
              onNavigate={setActiveNav}
              onOpenInvestigation={(sid) => {
                setChatSessionId(sid);
                setActiveNav("chat");
              }}
              onAskSample={(q) => {
                setChatPrompt(q);
                setActiveNav("chat");
              }}
            />
          )}

          {activeNav === "chat" && (
            <ChatView
              initialSessionId={chatSessionId}
              initialPrompt={chatPrompt}
              onConsumeInitialPrompt={() => setChatPrompt(null)}
              onViewSubgraph={(hint) => {
                setGraphSearchHint(hint);
                setActiveNav("graph");
              }}
              onOpenSource={(sid) => {
                setSelectedSourceId(sid);
                setActiveNav("sources");
              }}
              onInvestigationDone={refreshTelemetry}
            />
          )}

          {activeNav === "graph" && (
            <GraphView
              initialSearch={graphSearchHint}
              onAskAboutEntity={(q) => {
                setChatPrompt(q);
                setActiveNav("chat");
              }}
              onSummarizeEntity={(type, name) => {
                setSummarizeScopeTarget({ targetType: type, targetName: name });
                setActiveNav("analytics");
              }}
              onOpenSource={(sid) => {
                setSelectedSourceId(sid);
                setActiveNav("sources");
              }}
            />
          )}

          {activeNav === "timeline" && (
            <TimelineView
              onInvestigateEvent={(q) => {
                setChatPrompt(q);
                setActiveNav("chat");
              }}
              onJumpToGraph={(entity) => {
                setGraphSearchHint(entity);
                setActiveNav("graph");
              }}
            />
          )}

          {activeNav === "sources" && (
            <SourcesView
              initialSourceId={selectedSourceId}
              onIngested={refreshTelemetry}
            />
          )}

          {activeNav === "analytics" && (
            <AnalyticsView
              analytics={analytics}
              initialScope={summarizeScopeTarget}
            />
          )}

          {activeNav === "investigations" && (
            <InvestigationsView
              onOpenSource={(sourceId) => {
                setSelectedSourceId(sourceId);
                setActiveNav("sources");
              }}
              onOpenGraph={(hint) => {
                setGraphSearchHint(hint || "");
                setActiveNav("graph");
              }}
            />
          )}

          {activeNav === "evaluations" && <EvaluationsAIView />}

          {activeNav === "settings" && <SettingsView onStatusUpdated={refreshTelemetry} />}
        </main>
      </div>
    </div>
  );
}
