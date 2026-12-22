"use client";

import React, { FormEvent, useEffect, useRef, useState } from "react";
import {
  AlertTriangle,
  BookmarkPlus,
  Bot,
  ChevronRight,
  Clock,
  ExternalLink,
  FileText,
  GitFork,
  Loader2,
  MessageSquarePlus,
  Send,
  Sparkles,
  Trash2,
  User,
} from "lucide-react";
import type {
  ChatMessageItem,
  CitationDetail,
  ConversationSummary,
  EvidenceRecord,
  SubgraphDTO,
} from "../lib/types";
import {
  createConversation,
  createInvestigation,
  deleteConversation,
  getConversation,
  isAbortError,
  listConversations,
  queryGraphRAG,
  streamQueryGraphRAG,
} from "../lib/api";

interface ChatViewProps {
  initialSessionId?: string | null;
  initialPrompt?: string | null;
  onConsumeInitialPrompt?: () => void;
  onViewSubgraph?: (searchHint: string) => void;
  onOpenSource?: (sourceId: string) => void;
  onInvestigationDone?: () => void;
  onSavedInvestigation?: (investigationId: string) => void;
}

const SUGGESTED_QUESTIONS = [
  "Why did the company migrate from AWS to GCP?",
  "Who proposed the migration and what concerns were raised?",
  "What happened before and after the decision?",
  "Which GitHub commits and Slack discussions support the decision?",
];

export function ChatView({
  initialSessionId,
  initialPrompt,
  onConsumeInitialPrompt,
  onViewSubgraph,
  onOpenSource,
  onInvestigationDone,
  onSavedInvestigation,
}: ChatViewProps) {
  const [conversations, setConversations] = useState<ConversationSummary[]>([]);
  const [activeSessionId, setActiveSessionId] = useState<string | null>(initialSessionId || null);
  const [messages, setMessages] = useState<ChatMessageItem[]>([]);
  const [input, setInput] = useState("");
  const [streamingText, setStreamingText] = useState("");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  // Inspector state
  const [selectedCitations, setSelectedCitations] = useState<CitationDetail[]>([]);
  const [selectedEvidence, setSelectedEvidence] = useState<EvidenceRecord[]>([]);
  const [selectedSubgraph, setSelectedSubgraph] = useState<SubgraphDTO | null>(null);
  const [highlightedSourceId, setHighlightedSourceId] = useState<string | null>(null);
  const [activeFollowUps, setActiveFollowUps] = useState<string[]>([]);
  const [synthesisMode, setSynthesisMode] = useState<string>("");
  const [savingCase, setSavingCase] = useState(false);
  const [savedCaseMsg, setSavedCaseMsg] = useState("");
  const queryAbortRef = useRef<AbortController | null>(null);
  const sessionAbortRef = useRef<AbortController | null>(null);

  useEffect(() => {
    return () => {
      queryAbortRef.current?.abort();
      sessionAbortRef.current?.abort();
    };
  }, []);

  async function loadConversationsList(signal?: AbortSignal) {
    try {
      const list = await listConversations(signal);
      if (!signal?.aborted) {
        setConversations(list);
      }
    } catch {
      // silent non-fatal (including AbortError)
    }
  }

  async function selectSession(sid: string) {
    queryAbortRef.current?.abort();
    queryAbortRef.current = null;
    sessionAbortRef.current?.abort();
    const controller = new AbortController();
    sessionAbortRef.current = controller;

    setLoading(false);
    setStreamingText("");
    setError("");
    setActiveSessionId(sid);
    try {
      const sess = await getConversation(sid, controller.signal);
      if (controller.signal.aborted) return;
      setMessages(sess.messages || []);
      const lastAssistant = [...(sess.messages || [])]
        .reverse()
        .find((m) => m.role === "assistant");
      if (lastAssistant?.metadata) {
        setSelectedCitations(lastAssistant.metadata.citations || []);
        setSelectedEvidence(lastAssistant.metadata.evidence || []);
        setSelectedSubgraph(lastAssistant.metadata.subgraph || null);
        setActiveFollowUps(lastAssistant.metadata.follow_up_questions || []);
        setSynthesisMode(lastAssistant.metadata.synthesis_mode || "");
      } else {
        setSelectedCitations([]);
        setSelectedEvidence([]);
        setSelectedSubgraph(null);
      }
    } catch (err) {
      if (isAbortError(err) || controller.signal.aborted) return;
      setError(err instanceof Error ? err.message : "Failed loading session");
    }
  }

  useEffect(() => {
    const controller = new AbortController();
    loadConversationsList(controller.signal);
    return () => controller.abort();
  }, []);

  useEffect(() => {
    if (initialSessionId) {
      selectSession(initialSessionId);
    }
  }, [initialSessionId]);

  useEffect(() => {
    if (initialPrompt) {
      setInput(initialPrompt);
      onConsumeInitialPrompt?.();
    }
  }, [initialPrompt, onConsumeInitialPrompt]);

  async function handleNewConversation() {
    queryAbortRef.current?.abort();
    queryAbortRef.current = null;
    sessionAbortRef.current?.abort();
    sessionAbortRef.current = null;

    setLoading(false);
    setStreamingText("");
    setError("");
    setMessages([]);
    setSelectedCitations([]);
    setSelectedEvidence([]);
    setSelectedSubgraph(null);
    setActiveFollowUps([]);
    setSynthesisMode("");
    try {
      const created = await createConversation("New Investigation");
      setActiveSessionId(created.session_id);
      await loadConversationsList();
    } catch {
      setActiveSessionId(null);
    }
  }

  async function handleDeleteConversation(sid: string, e: React.MouseEvent) {
    e.stopPropagation();
    setError("");
    try {
      await deleteConversation(sid);
      if (activeSessionId === sid) {
        setActiveSessionId(null);
        setMessages([]);
        setSelectedCitations([]);
        setSelectedEvidence([]);
      }
      await loadConversationsList();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to delete conversation.");
    }
  }

  async function sendQuestion(questionText: string) {
    const trimmed = questionText.trim();
    if (!trimmed || loading) return;

    queryAbortRef.current?.abort();
    const controller = new AbortController();
    queryAbortRef.current = controller;

    setLoading(true);
    setError("");
    setStreamingText("");
    setHighlightedSourceId(null);

    const optimisticUser: ChatMessageItem = {
      id: `user-${Date.now()}`,
      role: "user",
      content: trimmed,
      timestamp: new Date().toISOString(),
    };
    setMessages((prev) => [...prev, optimisticUser]);
    setInput("");

    let streamFailed = false;
    let aborted = false;
    let resolvedSessionId = activeSessionId;

    try {
      let accumulated = "";
      let metaEvidence: EvidenceRecord[] = [];
      let metaSubgraph: SubgraphDTO | null = null;
      let metaFollowUps: string[] = [];
      let lastStreamFlush = 0;

      await streamQueryGraphRAG(
        { question: trimmed, session_id: activeSessionId },
        {
          onMetadata: (meta) => {
            if (controller.signal.aborted) return;
            metaEvidence = (meta.evidence as EvidenceRecord[]) || [];
            metaSubgraph = (meta.subgraph as SubgraphDTO) || null;
            metaFollowUps = (meta.follow_up_questions as string[]) || [];
            const metaCitations = (meta.citations as CitationDetail[]) || [];
            setSelectedEvidence(metaEvidence);
            if (metaCitations.length > 0 || metaEvidence.length === 0) {
              setSelectedCitations(metaCitations);
            }
            setSelectedSubgraph(metaSubgraph);
            setActiveFollowUps(metaFollowUps);
          },
          onToken: (delta) => {
            if (controller.signal.aborted) return;
            accumulated += delta;
            const now = Date.now();
            if (now - lastStreamFlush >= 45 || delta.includes("\n")) {
              lastStreamFlush = now;
              setStreamingText(accumulated);
            }
          },
          onFinal: (finalData) => {
            if (controller.signal.aborted) return;
            const answer = (finalData.answer as string) || accumulated;
            const citations = (finalData.citations as CitationDetail[]) || [];
            const mode = (finalData.synthesis_mode as string) || "";
            const sid = (finalData.session_id as string) || activeSessionId;
            if (sid) {
              resolvedSessionId = sid;
              setActiveSessionId(sid);
            }
            setSelectedCitations(citations);
            setSynthesisMode(mode);
            setStreamingText("");
            setMessages((prev) => [
              ...prev,
              {
                id: `assistant-${Date.now()}`,
                role: "assistant",
                content: answer,
                timestamp: new Date().toISOString(),
                metadata: {
                  citations,
                  evidence: metaEvidence,
                  subgraph: metaSubgraph || undefined,
                  follow_up_questions: metaFollowUps,
                  synthesis_mode: mode,
                },
              },
            ]);
          },
        },
        controller.signal
      );
    } catch (err) {
      if (isAbortError(err) || controller.signal.aborted) {
        aborted = true;
      } else {
        streamFailed = true;
      }
    }

    if (!aborted && streamFailed) {
      try {
        const res = await queryGraphRAG(
          {
            question: trimmed,
            session_id: activeSessionId,
          },
          controller.signal
        );
        if (!controller.signal.aborted) {
          if (res.session_id) {
            resolvedSessionId = res.session_id;
            setActiveSessionId(res.session_id);
          }
          setSelectedCitations(res.citations);
          setSelectedEvidence(res.evidence);
          setSelectedSubgraph(res.subgraph);
          setActiveFollowUps(res.follow_up_questions);
          setSynthesisMode(res.synthesis_mode);
          setMessages((prev) => [
            ...prev,
            {
              id: `assistant-${Date.now()}`,
              role: "assistant",
              content: res.answer,
              timestamp: new Date().toISOString(),
              metadata: {
                citations: res.citations,
                evidence: res.evidence,
                subgraph: res.subgraph,
                follow_up_questions: res.follow_up_questions,
                synthesis_mode: res.synthesis_mode,
              },
            },
          ]);
        }
      } catch (err) {
        if (isAbortError(err) || controller.signal.aborted) {
          aborted = true;
        } else {
          setError(
            err instanceof Error
              ? err.message
              : "Failed to reach ChronoGraph API. Verify backend is running."
          );
        }
      }
    }

    if (queryAbortRef.current === controller) {
      queryAbortRef.current = null;
      setStreamingText("");
      setLoading(false);
    }
    if (!aborted && !controller.signal.aborted) {
      await loadConversationsList(controller.signal);
      if (resolvedSessionId) {
        onInvestigationDone?.();
      }
    }
  }

  function handleSubmit(e: FormEvent) {
    e.preventDefault();
    sendQuestion(input);
  }

  function renderAnswerWithCitations(text: string) {
    const lines = text.split("\n");
    return (
      <div className="space-y-2 text-sm leading-relaxed text-slate-200">
        {lines.map((line, lineIdx) => {
          if (line.startsWith("### ")) {
            return (
              <h4
                key={lineIdx}
                className="mt-3 border-b border-navy-700/80 pb-1 font-display text-xs font-bold uppercase tracking-wider text-blue-300 first:mt-0"
              >
                {line.replace("### ", "")}
              </h4>
            );
          }
          if (!line.trim()) return <div key={lineIdx} className="h-1" />;

          const parts = line.split(/(\[(?:source_id=)?[a-zA-Z0-9_-]+\])/g);
          return (
            <p key={lineIdx} className="whitespace-pre-wrap">
              {parts.map((part, pIdx) => {
                if (/^\[(?:source_id=)?[a-zA-Z0-9_-]+\]$/.test(part)) {
                  const sid = part.slice(1, -1).replace(/^source_id=/i, "");
                  const isKnown =
                    selectedEvidence.some((ev) => ev.source_id === sid) ||
                    selectedCitations.some((c) => c.source_id === sid);
                  if (isKnown) {
                    return (
                      <button
                        key={pIdx}
                        type="button"
                        onClick={() => setHighlightedSourceId(sid)}
                        className={`mx-0.5 inline-flex items-center rounded-md border px-1.5 py-0.5 font-mono text-[11px] font-medium transition ${
                          highlightedSourceId === sid
                            ? "border-cyan-400 bg-cyan-500/25 text-cyan-200"
                            : "border-blue-400/40 bg-blue-500/15 text-blue-300 hover:bg-blue-500/30"
                        }`}
                      >
                        {sid}
                      </button>
                    );
                  }
                }
                return <span key={pIdx}>{part}</span>;
              })}
            </p>
          );
        })}
      </div>
    );
  }

  return (
    <div className="grid h-[calc(100vh-145px)] min-h-[600px] grid-cols-1 gap-4 xl:grid-cols-12">
      {/* Left: Conversation History */}
      <aside className="flex flex-col rounded-2xl border border-navy-700/80 bg-navy-900 p-3 xl:col-span-3">
        <button
          onClick={handleNewConversation}
          className="flex w-full items-center justify-center gap-2 rounded-xl bg-blue-600 px-3 py-2.5 text-xs font-semibold text-white transition hover:bg-blue-500"
        >
          <MessageSquarePlus className="h-4 w-4" />
          New Investigation
        </button>

        <div className="mt-3 px-1 text-[10px] font-bold uppercase tracking-wider text-slate-400">
          Investigation History
        </div>
        <div className="mt-2 flex-1 space-y-1.5 overflow-y-auto pr-1">
          {conversations.length === 0 ? (
            <p className="px-2 py-4 text-xs text-slate-500">
              No saved sessions yet. Ask a forensic question to start.
            </p>
          ) : (
            conversations.map((conv) => (
              <div
                key={conv.session_id}
                onClick={() => selectSession(conv.session_id)}
                className={`group flex cursor-pointer items-center justify-between rounded-xl border px-3 py-2.5 text-xs transition ${
                  activeSessionId === conv.session_id
                    ? "border-blue-500/60 bg-navy-800 text-white"
                    : "border-transparent bg-navy-950/50 text-slate-300 hover:border-navy-700 hover:bg-navy-850"
                }`}
              >
                <div className="min-w-0 pr-2">
                  <div className="truncate font-medium">{conv.title}</div>
                  <div className="mt-0.5 text-[10px] text-slate-400">
                    {conv.message_count} messages
                  </div>
                </div>
                <button
                  type="button"
                  aria-label="Delete conversation"
                  onClick={(e) => handleDeleteConversation(conv.session_id, e)}
                  className="rounded p-1 text-slate-500 opacity-0 transition hover:bg-navy-700 hover:text-rose-400 group-hover:opacity-100"
                >
                  <Trash2 className="h-3.5 w-3.5" />
                </button>
              </div>
            ))
          )}
        </div>
      </aside>

      {/* Center: Chat Stream */}
      <section className="flex flex-col rounded-2xl border border-navy-700/80 bg-navy-900 xl:col-span-5">
        <div className="flex items-center justify-between border-b border-navy-800 px-4 py-3">
          <div className="flex items-center gap-2">
            <Sparkles className="h-4 w-4 text-blue-400" />
            <span className="font-display text-sm font-bold text-white">
              Temporal GraphRAG Investigator
            </span>
          </div>
          {synthesisMode && (
            <span className="rounded-full border border-navy-600 bg-navy-950 px-2.5 py-0.5 font-mono text-[10px] text-cyan-300">
              {synthesisMode}
            </span>
          )}
        </div>

        <div className="flex-1 space-y-4 overflow-y-auto p-4">
          {messages.length === 0 && !streamingText && (
            <div className="flex h-full flex-col items-center justify-center px-4 text-center">
              <div className="flex h-12 w-12 items-center justify-center rounded-2xl border border-blue-500/30 bg-blue-500/10 text-blue-400">
                <Bot className="h-6 w-6" />
              </div>
              <h3 className="mt-4 font-display text-lg font-bold text-white">
                Investigate Organizational History
              </h3>
              <p className="mt-1 max-w-md text-xs text-slate-400">
                Ask multi-hop temporal questions. ChronoGraph resolves entities, filters time
                ranges, traverses relationships, and attaches verifiable source citations.
              </p>
              <div className="mt-5 grid w-full max-w-lg gap-2">
                {SUGGESTED_QUESTIONS.map((q) => (
                  <button
                    key={q}
                    type="button"
                    onClick={() => sendQuestion(q)}
                    className="flex items-center justify-between rounded-xl border border-navy-700 bg-navy-950/70 px-3.5 py-2.5 text-left text-xs text-slate-200 transition hover:border-blue-500/50 hover:bg-navy-850"
                  >
                    <span>{q}</span>
                    <ChevronRight className="h-3.5 w-3.5 shrink-0 text-blue-400" />
                  </button>
                ))}
              </div>
            </div>
          )}

          {messages.map((msg) => (
            <div
              key={msg.id}
              className={`flex gap-3 ${msg.role === "user" ? "justify-end" : "justify-start"}`}
            >
              {msg.role === "assistant" && (
                <div className="mt-1 flex h-7 w-7 shrink-0 items-center justify-center rounded-lg bg-blue-600/20 text-blue-400">
                  <Bot className="h-4 w-4" />
                </div>
              )}
              <div
                className={`max-w-[88%] rounded-2xl px-4 py-3 ${
                  msg.role === "user"
                    ? "bg-blue-600 text-sm text-white"
                    : "border border-navy-700 bg-navy-950/80 text-slate-200"
                }`}
              >
                {msg.role === "user" ? (
                  <p className="text-sm">{msg.content}</p>
                ) : (
                  renderAnswerWithCitations(msg.content)
                )}
              </div>
              {msg.role === "user" && (
                <div className="mt-1 flex h-7 w-7 shrink-0 items-center justify-center rounded-lg bg-navy-800 text-slate-300">
                  <User className="h-4 w-4" />
                </div>
              )}
            </div>
          ))}

          {streamingText && (
            <div className="flex gap-3">
              <div className="mt-1 flex h-7 w-7 shrink-0 items-center justify-center rounded-lg bg-blue-600/20 text-blue-400">
                <Bot className="h-4 w-4" />
              </div>
              <div className="max-w-[88%] rounded-2xl border border-blue-500/40 bg-navy-950/80 px-4 py-3">
                {renderAnswerWithCitations(streamingText)}
              </div>
            </div>
          )}

          {loading && !streamingText && (
            <div className="flex items-center gap-2 text-xs text-blue-300">
              <Loader2 className="h-4 w-4 animate-spin" />
              Querying temporal knowledge graph and verifying citations...
            </div>
          )}

          {error && (
            <div className="flex items-start gap-2 rounded-xl border border-rose-500/40 bg-rose-500/10 p-3 text-xs text-rose-200">
              <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
              <span>{error}</span>
            </div>
          )}
        </div>

        {/* Follow-up suggestions */}
        {activeFollowUps.length > 0 && !loading && (
          <div className="border-t border-navy-800 px-4 py-2">
            <div className="flex flex-wrap gap-1.5">
              {activeFollowUps.map((fq) => (
                <button
                  key={fq}
                  type="button"
                  onClick={() => sendQuestion(fq)}
                  className="rounded-full border border-navy-700 bg-navy-950 px-2.5 py-1 text-[11px] text-blue-300 transition hover:border-blue-400/50 hover:bg-navy-850"
                >
                  + {fq}
                </button>
              ))}
            </div>
          </div>
        )}

        {/* Composer */}
        <form onSubmit={handleSubmit} className="border-t border-navy-800 p-3">
          <div className="flex items-end gap-2 rounded-xl border border-navy-700 bg-navy-950 p-2 focus-within:border-blue-500">
            <textarea
              rows={2}
              value={input}
              onChange={(e) => setInput(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter" && !e.shiftKey) {
                  e.preventDefault();
                  sendQuestion(input);
                }
              }}
              placeholder="Ask a forensic question or follow-up..."
              className="w-full resize-none bg-transparent px-2 py-1 text-sm text-slate-100 placeholder-slate-500 focus:outline-none"
            />
            <button
              type="submit"
              disabled={loading || !input.trim()}
              className="inline-flex h-9 shrink-0 items-center gap-1.5 rounded-lg bg-blue-600 px-3.5 text-xs font-semibold text-white transition hover:bg-blue-500 disabled:opacity-40"
            >
              <Send className="h-3.5 w-3.5" />
              Ask
            </button>
          </div>
        </form>
      </section>

      {/* Right: Traceable Source Citation & Subgraph Panel */}
      <aside className="flex flex-col rounded-2xl border border-navy-700/80 bg-navy-900 p-4 xl:col-span-4">
        <div className="flex items-center justify-between border-b border-navy-800 pb-3">
          <h3 className="flex items-center gap-2 font-display text-sm font-bold text-white">
            <FileText className="h-4 w-4 text-cyan-400" />
            Source Citations ({selectedCitations.length || selectedEvidence.length})
          </h3>
          <div className="flex items-center gap-1.5">
            {messages.some((m) => m.role === "assistant") && (
              <button
                type="button"
                disabled={savingCase}
                onClick={async () => {
                  const lastUser = [...messages].reverse().find((m) => m.role === "user");
                  const lastAst = [...messages].reverse().find((m) => m.role === "assistant");
                  const q = (lastUser?.content || "").trim();
                  setSavingCase(true);
                  setSavedCaseMsg("");
                  try {
                    const created = await createInvestigation({
                      title: (q || "Forensic Query Snapshot").slice(0, 180),
                      question: q,
                      session_id: activeSessionId,
                      answer_snapshot: lastAst?.content || "",
                      synthesis_mode: synthesisMode,
                      citations: selectedCitations,
                      evidence: selectedEvidence,
                      subgraph: selectedSubgraph || { nodes: [], edges: [] },
                    });
                    setSavedCaseMsg(`Saved ${created.investigation_id}`);
                    onSavedInvestigation?.(created.investigation_id);
                  } catch (err) {
                    setError(err instanceof Error ? err.message : "Failed to save investigation");
                  } finally {
                    setSavingCase(false);
                  }
                }}
                className="inline-flex items-center gap-1 rounded-lg border border-cyan-500/40 bg-cyan-500/10 px-2.5 py-1 text-[11px] font-medium text-cyan-300 hover:bg-cyan-500/20 disabled:opacity-40"
              >
                <BookmarkPlus className="h-3 w-3" />
                {savingCase ? "Saving..." : savedCaseMsg || "Save Case"}
              </button>
            )}
            {selectedSubgraph && selectedSubgraph.nodes.length > 0 && onViewSubgraph && (
              <button
                type="button"
                onClick={() =>
                  onViewSubgraph(selectedSubgraph.nodes[0]?.label || "")
                }
                className="inline-flex items-center gap-1 rounded-lg border border-blue-500/40 bg-blue-500/10 px-2.5 py-1 text-[11px] font-medium text-blue-300 hover:bg-blue-500/20"
              >
                <GitFork className="h-3 w-3" />
                Inspect in Graph
              </button>
            )}
          </div>
        </div>

        <div className="mt-3 flex-1 space-y-3 overflow-y-auto pr-1">
          {selectedEvidence.length === 0 && selectedCitations.length === 0 ? (
            <p className="py-10 text-center text-xs text-slate-500">
              Evidence records, timestamps, and graph relationships behind the AI response appear
              here.
            </p>
          ) : (
            (selectedEvidence.length > 0
              ? selectedEvidence
              : selectedCitations.map((c): EvidenceRecord => ({
                  source_id: c.source_id,
                  source_type: c.source_type,
                  source_name: c.source_name,
                  original_ref: c.original_ref,
                  timestamp: c.timestamp,
                  text: c.excerpt,
                  entities: c.entities,
                  relationships: [],
                  relevance_reason: c.connection,
                }))
            ).map((ev) => {
              const isHighlighted = highlightedSourceId === ev.source_id;
              return (
                <div
                  key={ev.source_id}
                  onClick={() => setHighlightedSourceId(ev.source_id)}
                  className={`cursor-pointer rounded-xl border p-3 transition ${
                    isHighlighted
                      ? "border-cyan-400 bg-cyan-500/10"
                      : "border-navy-700 bg-navy-950/70 hover:border-blue-500/40"
                  }`}
                >
                  <div className="flex items-center justify-between gap-2">
                    <div>
                      <span className="font-mono text-xs font-bold text-blue-300">
                        {ev.source_id}
                      </span>
                      {ev.source_name && (
                        <span className="ml-2 text-[11px] text-slate-400">
                          {ev.source_name}
                        </span>
                      )}
                    </div>
                    <div className="flex items-center gap-1.5">
                      <span className="rounded-full border border-navy-600 bg-navy-800 px-2 py-0.5 text-[10px] uppercase text-slate-300">
                        {ev.source_type}
                      </span>
                      {onOpenSource && (
                        <button
                          type="button"
                          title="Open original record"
                          onClick={(e) => {
                            e.stopPropagation();
                            onOpenSource(ev.source_id);
                          }}
                          className="rounded-md border border-navy-600 bg-navy-900 p-1 text-blue-300 hover:border-blue-400 hover:text-white"
                        >
                          <ExternalLink className="h-3 w-3" />
                        </button>
                      )}
                    </div>
                  </div>
                  <div className="mt-1 flex flex-wrap items-center gap-2 text-[11px] text-slate-400">
                    <span className="inline-flex items-center gap-1">
                      <Clock className="h-3 w-3" />
                      {ev.timestamp ? new Date(ev.timestamp).toUTCString() : ""}
                    </span>
                    {ev.original_ref &&
                      ev.original_ref !== ev.source_id &&
                      (/^https?:\/\//i.test(ev.original_ref) ? (
                        <a
                          href={ev.original_ref}
                          target="_blank"
                          rel="noopener noreferrer"
                          onClick={(e) => e.stopPropagation()}
                          className="font-mono text-[10px] text-cyan-300 hover:underline"
                        >
                          ref: {ev.original_ref}
                        </a>
                      ) : (
                        <span className="font-mono text-[10px] text-slate-500">
                          ref: {ev.original_ref}
                        </span>
                      ))}
                  </div>
                  <p className="mt-2 text-xs leading-relaxed text-slate-200">{ev.text}</p>
                  {ev.relevance_reason && (
                    <div className="mt-2 rounded-lg bg-navy-900/90 px-2.5 py-1.5 text-[11px] text-cyan-300">
                      Connection: {ev.relevance_reason}
                    </div>
                  )}
                  {ev.entities && ev.entities.length > 0 && (
                    <div className="mt-2 flex flex-wrap gap-1">
                      {ev.entities.map((ent) => (
                        <span
                          key={ent}
                          className="rounded-md bg-navy-800 px-1.5 py-0.5 text-[10px] text-slate-300"
                        >
                          {ent}
                        </span>
                      ))}
                    </div>
                  )}
                </div>
              );
            })
          )}
        </div>
      </aside>
    </div>
  );
}
