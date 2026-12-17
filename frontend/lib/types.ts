export type NavSection =
  | "dashboard"
  | "chat"
  | "graph"
  | "timeline"
  | "sources"
  | "analytics"
  | "settings";

export interface HealthStatus {
  status: string;
  readiness_status?: string;
  ready?: boolean;
  blockers?: string[];
  neo4j_available: boolean;
  neo4j_error: string | null;
  demo_mode: boolean;
  storage_mode?: "neo4j" | "demo_in_memory" | string;
  ollama_available: boolean;
  ollama_ready?: boolean;
  ollama_model: string | null;
  ollama_models: string[];
  ollama_error: string | null;
  connectors_configured?: Record<string, boolean>;
  extraction_mode: string;
  synthesis_mode: string;
  totals: {
    source_records: number;
    synthetic_records?: number;
    extracted_entities: number;
    graph_relationships: number;
    historical_events: number;
    communities?: number;
  };
}

export interface RelationshipEvidence {
  source: string;
  source_type: string;
  relation: string;
  target: string;
  target_type: string;
  timestamp: string;
  source_id: string;
  evidence: string;
  confidence: number;
  uncertain: boolean;
}

export interface EvidenceRecord {
  source_id: string;
  source_type: string;
  source_name?: string;
  original_ref?: string;
  timestamp: string;
  text: string;
  author?: string | null;
  team?: string | null;
  entities: string[];
  relationships: RelationshipEvidence[];
  relevance_reason?: string;
  metadata?: Record<string, unknown>;
}

export interface CitationDetail {
  source_id: string;
  source_type: string;
  source_name?: string;
  original_ref?: string;
  timestamp: string;
  excerpt: string;
  entities: string[];
  connection: string;
}

export interface GraphNodeDTO {
  id: string;
  label: string;
  type: string;
  properties?: Record<string, unknown>;
  community?: number;
  degree?: number;
  highlighted?: boolean;
}

export interface GraphEdgeDTO {
  id: string;
  source: string;
  target: string;
  relation: string;
  timestamp?: string | null;
  source_id?: string | null;
  evidence?: string | null;
  confidence?: number;
  uncertain?: boolean;
  highlighted?: boolean;
}

export interface SubgraphDTO {
  nodes: GraphNodeDTO[];
  edges: GraphEdgeDTO[];
  highlighted_node_ids?: string[];
  highlighted_edge_ids?: string[];
}

export interface QueryPlanSummary {
  rewritten_question: string;
  entities: string[];
  relation_intents: string[];
  start_date?: string | null;
  end_date?: string | null;
  temporal_focus: string;
}

export interface StructuredSections {
  confirmed_facts: string[];
  interpretations: string[];
  unknowns: string[];
}

export interface QueryResponse {
  answer: string;
  sections?: StructuredSections | null;
  evidence: EvidenceRecord[];
  citations: CitationDetail[];
  subgraph: SubgraphDTO;
  query_plan?: QueryPlanSummary | null;
  follow_up_questions: string[];
  session_id?: string | null;
  graph_available: boolean;
  llm_available: boolean;
  synthesis_mode: string;
  note: string;
}

export interface ConversationSummary {
  session_id: string;
  title: string;
  created_at: string;
  updated_at: string;
  message_count: number;
}

export interface ChatMessageItem {
  id: string;
  role: "user" | "assistant";
  content: string;
  timestamp: string;
  metadata?: {
    citations?: CitationDetail[];
    evidence?: EvidenceRecord[];
    subgraph?: SubgraphDTO;
    follow_up_questions?: string[];
    synthesis_mode?: string;
    query_plan?: QueryPlanSummary;
    sections?: StructuredSections;
  };
}

export interface ConversationSession {
  session_id: string;
  title: string;
  created_at: string;
  updated_at: string;
  messages: ChatMessageItem[];
}

export interface TimelineEvent {
  source_id: string;
  source_type: string;
  source_name?: string;
  original_ref?: string;
  synthetic?: boolean;
  timestamp: string;
  title: string;
  text: string;
  author?: string | null;
  team?: string | null;
  event_type: string;
  people: string[];
  technologies: string[];
  decisions: string[];
  events: string[];
  entities: string[];
  relationships: Array<{
    source_name?: string;
    source?: string;
    relation: string;
    target_name?: string;
    target?: string;
    timestamp: string;
    source_id: string;
    evidence?: string;
    confidence?: number;
    uncertain?: boolean;
  }>;
  metadata?: Record<string, unknown>;
}

export interface AnalyticsData {
  totals: {
    source_records: number;
    synthetic_records?: number;
    extracted_entities: number;
    graph_relationships: number;
    historical_events: number;
    communities: number;
  };
  entities_by_type: Record<string, number>;
  relationships_by_type: Record<string, number>;
  sources_by_type: Record<string, number>;
  monthly_activity: Array<{ month: string; count: number }>;
  communities: Array<{ community_id: number; size: number; members: string[] }>;
  recent_ingestions: Array<Record<string, unknown>>;
  latest_investigations: Array<{
    session_id: string;
    question: string;
    evidence_count: number;
    synthesis_mode: string;
    graph_available: boolean;
    timestamp: string;
  }>;
  service_status?: {
    neo4j_available: boolean;
    demo_mode: boolean;
    ollama_available: boolean;
    ollama_model: string | null;
  };
}

export interface SummarizeResponse {
  target_type: string;
  target_label: string;
  summary: string;
  key_milestones: string[];
  entities_involved: string[];
  citations: CitationDetail[];
  subgraph: SubgraphDTO;
  synthesis_mode: string;
}

export interface SettingsPayload {
  config: {
    app_name: string;
    app_version: string;
    app_env: string;
    neo4j_uri: string;
    neo4j_username: string;
    neo4j_password_configured: boolean;
    ollama_base_url: string;
    ollama_model: string;
    ollama_timeout_seconds: number;
    extraction_mode: "auto" | "ollama" | "heuristic";
    synthesis_mode: "auto" | "ollama" | "heuristic";
    cors_origins: string[];
    api_auth_enabled?: boolean;
    rate_limit_requests_per_minute?: number;
    connectors?: {
      slack_configured: boolean;
      github_configured: boolean;
      jira_configured: boolean;
    };
    data_dir: string;
  };
  status: {
    neo4j_available: boolean;
    neo4j_error: string | null;
    demo_mode: boolean;
    ollama_available: boolean;
    active_ollama_model: string | null;
    available_ollama_models: string[];
    ollama_error: string | null;
  };
}

export interface IngestResponse {
  run_id: string;
  records_received: number;
  records_valid: number;
  records_updated?: number;
  records_duplicates: number;
  records_failed: number;
  records_loaded: number;
  records_stored_in_neo4j: number;
  entities_extracted: number;
  relationships_extracted: number;
  extraction_mode: string;
  demo_mode: boolean;
  errors: Array<{ index: number; record_id?: string | null; reason: string }>;
}

export interface NodeDetailsResponse {
  node: {
    id: string;
    name: string;
    type: string;
    confidence?: number;
    aliases?: string[];
    first_seen?: string;
    last_seen?: string;
  };
  relationships: Array<{
    source: string;
    source_name?: string;
    source_type: string;
    relation: string;
    target: string;
    target_name?: string;
    target_type: string;
    timestamp: string;
    source_id: string;
    evidence: string;
    confidence: number;
    uncertain: boolean;
  }>;
  sources: Array<{
    source_id: string;
    source_type: string;
    timestamp: string;
    text: string;
    author?: string | null;
    team?: string | null;
  }>;
}

export type ConnectorProvider = "slack" | "github" | "jira";

export interface ConnectorStatus {
  provider: ConnectorProvider;
  configured: boolean;
  token_configured: boolean;
  workspace_name?: string | null;
  channels_configured?: string[];
  api_url?: string;
  repos_configured?: string[];
  base_url?: string | null;
  email?: string | null;
  projects_configured?: string[];
  last_sync_at?: string | null;
  cursor?: string | null;
  target_cursors?: Record<string, string>;
  last_error?: string | null;
}

export interface ConnectorTestResponse {
  ok: boolean;
  provider: string;
  error?: string;
  user?: string;
  team?: string;
  account?: string;
  [key: string]: unknown;
}

export interface ConnectorSyncResponse {
  provider: string;
  run_id: string;
  records_fetched: number;
  records_valid: number;
  records_updated?: number;
  records_duplicates: number;
  records_failed: number;
  records_stored_in_neo4j: number;
  entities_extracted: number;
  relationships_extracted: number;
  cursor_before?: string | null;
  cursor_after?: string | null;
  target_cursors_after?: Record<string, string>;
  demo_mode: boolean;
  warnings: string[];
  errors: Array<{ index?: number; record_id?: string | null; reason: string }>;
}
