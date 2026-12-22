from __future__ import annotations

from typing import Any, Literal
from pydantic import BaseModel, Field


EntityTypeLiteral = Literal[
    "Person",
    "Team",
    "Organization",
    "Technology",
    "Project",
    "Decision",
    "Event",
    "Problem",
    "Date",
]

RelationTypeLiteral = Literal[
    "ADVOCATED_FOR",
    "PROPOSED",
    "ARGUED_AGAINST",
    "COMMITTED_CODE",
    "WORKED_ON",
    "DISCUSSED",
    "IMPLEMENTED",
    "DECIDED",
    "DEPENDS_ON",
    "REPLACED",
    "CAUSED",
    "PARTICIPATED_IN",
    "RAISED_CONCERN",
    "AUTHORED",
    "BELONGS_TO",
    "OCCURRED_AT",
    "RESOLVED",
    "EVALUATED",
    "MENTIONS",
    "SUPERSEDED_BY",
]


class ChatTurn(BaseModel):
    role: Literal["user", "assistant"]
    content: str = Field(min_length=1, max_length=6000)


class QueryRequest(BaseModel):
    question: str = Field(min_length=3, max_length=1500)
    session_id: str | None = None
    conversation_history: list[ChatTurn] = Field(default_factory=list)
    as_of: str | None = None
    valid_at: str | None = None
    tx_as_of: str | None = None
    include_history: bool = False
    retrieval_mode: Literal["hybrid", "graph", "vector"] = "hybrid"
    start_date: str | None = None
    end_date: str | None = None
    source_types: list[str] = Field(default_factory=list)
    limit: int = Field(default=20, ge=1, le=50)
    provider: str | None = Field(default=None, max_length=48)


class RelationshipEvidence(BaseModel):
    source: str
    source_type: str = "Entity"
    relation: str
    target: str
    target_type: str = "Entity"
    timestamp: str
    valid_from: str | None = None
    valid_to: str | None = None
    tx_from: str | None = None
    tx_to: str | None = None
    source_id: str
    evidence: str = ""
    confidence: float = 0.8
    uncertain: bool = False
    is_current: bool = True


class Evidence(BaseModel):
    source_id: str
    source_type: str
    source_name: str = ""
    original_ref: str = ""
    timestamp: str
    valid_from: str | None = None
    valid_to: str | None = None
    tx_from: str | None = None
    tx_to: str | None = None
    version: int = 1
    superseded: bool = False
    superseded_by: str | None = None
    text: str
    author: str | None = None
    team: str | None = None
    entities: list[str] = Field(default_factory=list)
    relationships: list[RelationshipEvidence] = Field(default_factory=list)
    relevance_reason: str = ""
    retrieval_channels: list[str] = Field(default_factory=list)
    hybrid_score: float | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class CitationDetail(BaseModel):
    source_id: str
    source_type: str
    source_name: str = ""
    original_ref: str = ""
    timestamp: str
    excerpt: str
    entities: list[str] = Field(default_factory=list)
    connection: str = ""


class GraphNodeDTO(BaseModel):
    id: str
    label: str
    type: str
    properties: dict[str, Any] = Field(default_factory=dict)
    community: int | None = None
    degree: int = 0
    highlighted: bool = False


class GraphEdgeDTO(BaseModel):
    id: str
    source: str
    target: str
    relation: str
    timestamp: str | None = None
    valid_from: str | None = None
    valid_to: str | None = None
    tx_from: str | None = None
    tx_to: str | None = None
    source_id: str | None = None
    evidence: str | None = None
    confidence: float = 0.8
    uncertain: bool = False
    is_current: bool = True
    highlighted: bool = False


class SubgraphDTO(BaseModel):
    nodes: list[GraphNodeDTO] = Field(default_factory=list)
    edges: list[GraphEdgeDTO] = Field(default_factory=list)
    highlighted_node_ids: list[str] = Field(default_factory=list)
    highlighted_edge_ids: list[str] = Field(default_factory=list)


class ConflictDetail(BaseModel):
    topic: str
    kind: Literal["correction", "temporal_supersession", "opposing_positions"]
    earlier_source_id: str
    earlier_claim: str
    earlier_timestamp: str
    later_source_id: str
    later_claim: str
    later_timestamp: str
    resolution: str


class QueryPlanSummary(BaseModel):
    rewritten_question: str
    entities: list[str] = Field(default_factory=list)
    relation_intents: list[str] = Field(default_factory=list)
    start_date: str | None = None
    end_date: str | None = None
    as_of: str | None = None
    valid_at: str | None = None
    tx_as_of: str | None = None
    include_history: bool = False
    retrieval_mode: str = "hybrid"
    anchor_timestamp: str | None = None
    temporal_focus: str = "chronological"


class StructuredAnswerSections(BaseModel):
    confirmed_facts: list[str] = Field(default_factory=list)
    interpretations: list[str] = Field(default_factory=list)
    unknowns: list[str] = Field(default_factory=list)


class QueryResponse(BaseModel):
    answer: str
    sections: StructuredAnswerSections | None = None
    evidence: list[Evidence] = Field(default_factory=list)
    citations: list[CitationDetail] = Field(default_factory=list)
    conflicts: list[ConflictDetail] = Field(default_factory=list)
    subgraph: SubgraphDTO = Field(default_factory=SubgraphDTO)
    query_plan: QueryPlanSummary | None = None
    follow_up_questions: list[str] = Field(default_factory=list)
    session_id: str | None = None
    graph_available: bool = False
    llm_available: bool = False
    synthesis_mode: str = "heuristic"
    retrieval_mode: str = "hybrid"
    note: str = ""
    correlation_id: str | None = None


class IngestRecordsRequest(BaseModel):
    records: list[dict[str, Any]] = Field(min_length=1, max_length=500)
    source_dataset: str = "api_upload"
    use_llm_extraction: bool = True


class IngestResponse(BaseModel):
    run_id: str
    records_received: int
    records_valid: int
    records_updated: int = 0
    records_duplicates: int
    records_failed: int
    records_loaded: int
    records_stored_in_neo4j: int
    entities_extracted: int
    relationships_extracted: int
    extraction_mode: str
    demo_mode: bool
    errors: list[dict[str, Any]] = Field(default_factory=list)
    correlation_id: str | None = None


class SummarizeRequest(BaseModel):
    target_type: Literal["person", "technology", "project", "period", "community"]
    target_name: str | None = None
    start_date: str | None = None
    end_date: str | None = None
    as_of: str | None = None
    community_id: int | None = None
    provider: str | None = Field(default=None, max_length=48)


class SummarizeResponse(BaseModel):
    target_type: str
    target_label: str
    summary: str
    key_milestones: list[str] = Field(default_factory=list)
    entities_involved: list[str] = Field(default_factory=list)
    citations: list[CitationDetail] = Field(default_factory=list)
    subgraph: SubgraphDTO = Field(default_factory=SubgraphDTO)
    synthesis_mode: str = "heuristic"
    correlation_id: str | None = None


class SettingsUpdateRequest(BaseModel):
    ollama_model: str | None = Field(default=None, max_length=128)
    extraction_mode: Literal["auto", "ollama", "heuristic"] | None = None
    synthesis_mode: Literal["auto", "ollama", "heuristic"] | None = None


class ConnectorSyncRequest(BaseModel):
    since: str | None = None
    targets: list[str] = Field(default_factory=list)
    limit: int = Field(default=100, ge=1, le=500)
    use_llm_extraction: bool = True


class CorrectionRequest(BaseModel):
    target_source_id: str = Field(min_length=1, max_length=200)
    correction_source_id: str | None = Field(default=None, max_length=200)
    correction_type: Literal["amendment", "retraction", "state_transition"] = "amendment"
    text: str = Field(min_length=1, max_length=20000)
    timestamp: str | None = Field(default=None, max_length=64)
    valid_from: str | None = Field(default=None, max_length=64)
    valid_to: str | None = Field(default=None, max_length=64)
    close_target_valid_to: str | None = Field(default=None, max_length=64)
    reason: str = Field(default="Historical correction", max_length=500)
    use_llm_extraction: bool = False
    author: str | None = Field(default=None, max_length=120)


class CorrectionResponse(BaseModel):
    target_source_id: str
    correction_source_id: str
    correction_type: str
    target_version: int
    tx_time: str
    preserved_previous_versions: int
    correlation_id: str | None = None


class SourceHistoryVersionDTO(BaseModel):
    version_id: str
    version: int
    source_id: str
    text: str
    content_hash: str = ""
    valid_from: str | None = None
    valid_to: str | None = None
    tx_from: str | None = None
    tx_to: str | None = None
    is_current: bool = True
    change_reason: str | None = None
    superseded_by: str | None = None


class SourceHistoryResponse(BaseModel):
    source_id: str
    current_version: int = 1
    is_current: bool = True
    superseded_by: str | None = None
    supersedes: str | None = None
    versions: list[SourceHistoryVersionDTO] = Field(default_factory=list)


class AsyncIngestRequest(BaseModel):
    records: list[dict[str, Any]] = Field(min_length=1, max_length=500)
    source_dataset: str = Field(default="async_api_upload", max_length=128)
    use_llm_extraction: bool = True
    idempotency_key: str | None = Field(default=None, max_length=128)
    max_attempts: int = Field(default=3, ge=1, le=20)


class AsyncReindexRequest(BaseModel):
    source_ids: list[str] = Field(default_factory=list, max_length=500)
    idempotency_key: str | None = Field(default=None, max_length=128)
    max_attempts: int = Field(default=3, ge=1, le=20)


class JobEnqueueResponse(BaseModel):
    job_id: str
    org_id: str
    workspace_id: str
    job_type: str
    status: str
    stage: str
    deduplicated: bool = False
    poll_url: str
    correlation_id: str | None = None


class JobAttemptDTO(BaseModel):
    attempt_id: str
    attempt_number: int
    worker_id: str
    outcome: str
    stage: str
    error: str | None = None
    started_at: str
    finished_at: str | None = None


class JobStatusDTO(BaseModel):
    job_id: str
    org_id: str
    workspace_id: str
    job_type: str
    status: str
    stage: str
    idempotency_key: str | None = None
    progress_current: int = 0
    progress_total: int = 0
    attempts: int = 0
    max_attempts: int = 3
    next_run_at: float | None = None
    error_summary: str | None = None
    result: dict[str, Any] | None = None
    correlation_id: str | None = None
    started_at: str | None = None
    completed_at: str | None = None
    created_at: str
    updated_at: str
    attempt_history: list[JobAttemptDTO] = Field(default_factory=list)


class WorkspaceAIQuotaUpdateRequest(BaseModel):
    daily_request_limit: int | None = Field(default=None, ge=1, le=1000000)
    daily_token_limit: int | None = Field(default=None, ge=100, le=100000000)
    monthly_token_limit: int | None = Field(default=None, ge=1000, le=1000000000)
    allowed_providers: list[str] | None = None
    default_provider: str | None = Field(default=None, max_length=48)
    default_model: str | None = Field(default=None, max_length=128)
    enforce_hard_limit: bool | None = None


class EvaluationRunRequest(BaseModel):
    dataset_name: str = Field(default="chronograph_core_forensics_v1", max_length=128)
    retrieval_mode: Literal["hybrid", "graph", "vector"] = "hybrid"
    synthesis_mode: Literal["auto", "ollama", "openai_compatible", "heuristic"] = "heuristic"
    provider: str | None = Field(default=None, max_length=48)
    model: str | None = Field(default=None, max_length=128)
    use_active_graph: bool = False
    async_mode: bool = False
    idempotency_key: str | None = Field(default=None, max_length=128)


class InvestigationCreateRequest(BaseModel):
    title: str = Field(min_length=2, max_length=200)
    description: str = Field(default="", max_length=4000)
    question: str = Field(default="", max_length=1500)
    severity: Literal["low", "medium", "high", "critical"] = "medium"
    status: Literal["open", "in_review", "resolved", "archived"] = "open"
    assigned_to_user_id: str | None = Field(default=None, max_length=64)
    session_id: str | None = Field(default=None, max_length=64)
    as_of: str | None = Field(default=None, max_length=40)
    valid_at: str | None = Field(default=None, max_length=40)
    tx_as_of: str | None = Field(default=None, max_length=40)
    answer_snapshot: str = Field(default="", max_length=32000)
    synthesis_mode: str = Field(default="", max_length=48)
    tags: list[str] = Field(default_factory=list, max_length=20)
    citations: list[dict[str, Any]] = Field(default_factory=list)
    evidence: list[dict[str, Any]] = Field(default_factory=list)
    subgraph: dict[str, Any] = Field(default_factory=dict)
    conflicts: list[dict[str, Any]] = Field(default_factory=list)
    timeline_events: list[dict[str, Any]] = Field(default_factory=list)
    auto_populate_from_query: bool = False


class InvestigationUpdateRequest(BaseModel):
    title: str | None = Field(default=None, min_length=2, max_length=200)
    description: str | None = Field(default=None, max_length=4000)
    status: Literal["open", "in_review", "resolved", "archived"] | None = None
    severity: Literal["low", "medium", "high", "critical"] | None = None
    assigned_to_user_id: str | None = Field(default=None, max_length=64)
    tags: list[str] | None = Field(default=None, max_length=20)
    expected_version: int | None = Field(default=None, ge=1)


class InvestigationNoteCreateRequest(BaseModel):
    note_type: Literal["finding", "hypothesis", "comment", "handoff"] = "finding"
    body: str = Field(min_length=1, max_length=6000)
    cited_source_ids: list[str] = Field(default_factory=list, max_length=50)


class InvestigationQueryRequest(BaseModel):
    question: str | None = Field(default=None, min_length=3, max_length=1500)
    as_of: str | None = Field(default=None, max_length=40)
    valid_at: str | None = Field(default=None, max_length=40)
    tx_as_of: str | None = Field(default=None, max_length=40)
    include_history: bool = False
    retrieval_mode: Literal["hybrid", "graph", "vector"] = "hybrid"
    provider: str | None = Field(default=None, max_length=48)
    save_snapshot: bool = True
