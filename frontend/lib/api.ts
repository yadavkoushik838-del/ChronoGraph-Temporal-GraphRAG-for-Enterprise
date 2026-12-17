import type {
  AnalyticsData,
  ConnectorProvider,
  ConnectorStatus,
  ConnectorSyncResponse,
  ConnectorTestResponse,
  ConversationSession,
  ConversationSummary,
  GraphEdgeDTO,
  GraphNodeDTO,
  HealthStatus,
  IngestResponse,
  NodeDetailsResponse,
  QueryResponse,
  SettingsPayload,
  SummarizeResponse,
  TimelineEvent,
} from "./types";

export const API_BASE =
  process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000";

const API_KEY_STORAGE = "chronograph_api_key";

export function getStoredApiKey(): string {
  if (typeof window === "undefined") return "";
  try {
    return window.sessionStorage.getItem(API_KEY_STORAGE) || "";
  } catch {
    return "";
  }
}

export function setStoredApiKey(key: string): void {
  if (typeof window === "undefined") return;
  try {
    const trimmed = key.trim();
    if (trimmed) {
      window.sessionStorage.setItem(API_KEY_STORAGE, trimmed);
    } else {
      window.sessionStorage.removeItem(API_KEY_STORAGE);
    }
  } catch {
    // ignore storage errors
  }
}

async function apiFetch<T>(path: string, init?: RequestInit): Promise<T> {
  const apiKey = getStoredApiKey();
  const response = await fetch(`${API_BASE}${path}`, {
    ...init,
    headers: {
      ...(init?.body instanceof FormData ? {} : { "Content-Type": "application/json" }),
      ...(apiKey ? { "X-API-Key": apiKey } : {}),
      ...(init?.headers || {}),
    },
  });
  if (!response.ok) {
    let detail = `API error ${response.status}`;
    try {
      const payload = await response.json();
      if (payload?.detail) detail = String(payload.detail);
    } catch {
      // ignore json parse failure
    }
    throw new Error(detail);
  }
  return (await response.json()) as T;
}

export function isAbortError(err: unknown): boolean {
  return err instanceof Error && err.name === "AbortError";
}

export async function fetchHealth(signal?: AbortSignal): Promise<HealthStatus> {
  return apiFetch<HealthStatus>("/api/health", { signal });
}

export async function ingestSample(options?: {
  include_all?: boolean;
  extraction_mode?: string;
  force_reingest?: boolean;
}): Promise<IngestResponse> {
  const params = new URLSearchParams();
  if (options?.include_all !== undefined) {
    params.set("include_all", String(options.include_all));
  }
  if (options?.extraction_mode) {
    params.set("extraction_mode", options.extraction_mode);
  }
  if (options?.force_reingest) {
    params.set("force_reingest", "true");
  }
  const qs = params.toString();
  return apiFetch<IngestResponse>(`/api/ingest/sample${qs ? `?${qs}` : ""}`, {
    method: "POST",
  });
}

export async function ingestRecords(
  records: Record<string, unknown>[],
  useLlmExtraction = true
): Promise<IngestResponse> {
  return apiFetch<IngestResponse>("/api/ingest/records", {
    method: "POST",
    body: JSON.stringify({
      records,
      source_dataset: "ui_json_import",
      use_llm_extraction: useLlmExtraction,
    }),
  });
}

export async function uploadRecordsFile(
  file: File,
  extractionMode?: "auto" | "ollama" | "heuristic"
): Promise<IngestResponse> {
  const formData = new FormData();
  formData.append("file", file);
  const qs = extractionMode ? `?extraction_mode=${encodeURIComponent(extractionMode)}` : "";
  return apiFetch<IngestResponse>(`/api/ingest/upload${qs}`, {
    method: "POST",
    body: formData,
  });
}

export async function queryGraphRAG(
  payload: {
    question: string;
    session_id?: string | null;
    as_of?: string | null;
    start_date?: string | null;
    end_date?: string | null;
  },
  signal?: AbortSignal
): Promise<QueryResponse> {
  return apiFetch<QueryResponse>("/api/query", {
    method: "POST",
    body: JSON.stringify(payload),
    signal,
  });
}

export async function streamQueryGraphRAG(
  payload: {
    question: string;
    session_id?: string | null;
    as_of?: string | null;
    start_date?: string | null;
    end_date?: string | null;
  },
  handlers: {
    onMetadata?: (meta: Record<string, unknown>) => void;
    onToken?: (delta: string) => void;
    onFinal?: (finalData: Record<string, unknown>) => void;
  },
  signal?: AbortSignal
): Promise<void> {
  const apiKey = getStoredApiKey();
  const response = await fetch(`${API_BASE}/api/query/stream`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      ...(apiKey ? { "X-API-Key": apiKey } : {}),
    },
    body: JSON.stringify(payload),
    signal,
  });
  if (!response.ok || !response.body) {
    let detail = `Streaming request failed (${response.status})`;
    try {
      const errJson = await response.json();
      if (errJson?.detail) detail = String(errJson.detail);
    } catch {
      // ignore json parse failure
    }
    throw new Error(detail);
  }

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";

  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });

    const parts = buffer.split("\n\n");
    buffer = parts.pop() || "";

    for (const part of parts) {
      const line = part
        .split("\n")
        .find((l) => l.startsWith("data:"));
      if (!line) continue;
      const jsonStr = line.slice(5).trim();
      if (!jsonStr) continue;
      const parsed = JSON.parse(jsonStr) as Record<string, unknown>;
      if (parsed.type === "metadata") handlers.onMetadata?.(parsed);
      else if (parsed.type === "token" && typeof parsed.delta === "string") {
        handlers.onToken?.(parsed.delta);
      } else if (parsed.type === "final") {
        handlers.onFinal?.(parsed);
      }
    }
  }
}

export async function listConversations(
  signal?: AbortSignal
): Promise<ConversationSummary[]> {
  const data = await apiFetch<{ conversations: ConversationSummary[] }>(
    "/api/conversations",
    { signal }
  );
  return data.conversations;
}

export async function createConversation(title?: string): Promise<ConversationSession> {
  const qs = title ? `?title=${encodeURIComponent(title)}` : "";
  return apiFetch<ConversationSession>(`/api/conversations${qs}`, { method: "POST" });
}

export async function getConversation(
  sessionId: string,
  signal?: AbortSignal
): Promise<ConversationSession> {
  return apiFetch<ConversationSession>(
    `/api/conversations/${encodeURIComponent(sessionId)}`,
    { signal }
  );
}

export async function deleteConversation(sessionId: string): Promise<void> {
  await apiFetch(`/api/conversations/${encodeURIComponent(sessionId)}`, {
    method: "DELETE",
  });
}

export async function fetchGraph(
  filters?: {
    entity_types?: string[];
    relation_types?: string[];
    search?: string;
    start_date?: string;
    end_date?: string;
  },
  signal?: AbortSignal
): Promise<{
  nodes: GraphNodeDTO[];
  edges: GraphEdgeDTO[];
  graph_available: boolean;
  demo_mode: boolean;
}> {
  const params = new URLSearchParams();
  if (filters?.entity_types?.length) params.set("entity_types", filters.entity_types.join(","));
  if (filters?.relation_types?.length) params.set("relation_types", filters.relation_types.join(","));
  if (filters?.search) params.set("search", filters.search);
  if (filters?.start_date) params.set("start_date", filters.start_date);
  if (filters?.end_date) params.set("end_date", filters.end_date);
  const qs = params.toString();
  return apiFetch(`/api/graph${qs ? `?${qs}` : ""}`, { signal });
}

export async function fetchGraphNode(
  nodeId: string,
  signal?: AbortSignal
): Promise<NodeDetailsResponse> {
  return apiFetch<NodeDetailsResponse>(`/api/graph/node/${encodeURIComponent(nodeId)}`, {
    signal,
  });
}

export async function fetchTimeline(
  filters?: {
    start_date?: string;
    end_date?: string;
    person?: string;
    technology?: string;
    event_type?: string;
    source_type?: string;
    search?: string;
  },
  signal?: AbortSignal
): Promise<{ events: TimelineEvent[]; total: number; graph_available: boolean }> {
  const params = new URLSearchParams();
  if (filters) {
    Object.entries(filters).forEach(([k, v]) => {
      if (v && v.trim()) params.set(k, v.trim());
    });
  }
  const qs = params.toString();
  return apiFetch(`/api/timeline${qs ? `?${qs}` : ""}`, { signal });
}

export async function fetchSources(
  filters?: {
    source_type?: string;
    search?: string;
  },
  signal?: AbortSignal
): Promise<{ sources: TimelineEvent[]; total: number }> {
  const params = new URLSearchParams();
  if (filters?.source_type) params.set("source_type", filters.source_type);
  if (filters?.search) params.set("search", filters.search);
  const qs = params.toString();
  return apiFetch(`/api/sources${qs ? `?${qs}` : ""}`, { signal });
}

export async function fetchSourceById(
  sourceId: string,
  signal?: AbortSignal
): Promise<TimelineEvent> {
  return apiFetch<TimelineEvent>(`/api/sources/${encodeURIComponent(sourceId)}`, { signal });
}

export async function fetchAnalytics(signal?: AbortSignal): Promise<AnalyticsData> {
  return apiFetch<AnalyticsData>("/api/analytics", { signal });
}

export async function summarizeScope(payload: {
  target_type: "person" | "technology" | "project" | "period" | "community";
  target_name?: string;
  start_date?: string;
  end_date?: string;
  community_id?: number;
}): Promise<SummarizeResponse> {
  return apiFetch<SummarizeResponse>("/api/summarize", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export async function fetchSettings(signal?: AbortSignal): Promise<SettingsPayload> {
  return apiFetch<SettingsPayload>("/api/settings", { signal });
}

export async function updateSettings(payload: {
  ollama_model?: string;
  extraction_mode?: "auto" | "ollama" | "heuristic";
  synthesis_mode?: "auto" | "ollama" | "heuristic";
}): Promise<SettingsPayload> {
  return apiFetch<SettingsPayload>("/api/settings", {
    method: "PATCH",
    body: JSON.stringify(payload),
  });
}

export async function testConnections(): Promise<Record<string, unknown>> {
  return apiFetch<Record<string, unknown>>("/api/settings/test-connection", {
    method: "POST",
  });
}

export async function fetchConnectors(
  signal?: AbortSignal
): Promise<{ connectors: ConnectorStatus[] }> {
  return apiFetch<{ connectors: ConnectorStatus[] }>("/api/connectors", { signal });
}

export async function testConnector(
  provider: ConnectorProvider
): Promise<ConnectorTestResponse> {
  return apiFetch<ConnectorTestResponse>(`/api/connectors/${provider}/test`, {
    method: "POST",
  });
}

export async function syncConnector(
  provider: ConnectorProvider,
  payload?: {
    since?: string;
    targets?: string[];
    limit?: number;
    use_llm_extraction?: boolean;
  }
): Promise<ConnectorSyncResponse> {
  return apiFetch<ConnectorSyncResponse>(`/api/connectors/${provider}/sync`, {
    method: "POST",
    body: JSON.stringify(payload || {}),
  });
}
