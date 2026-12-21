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
]


class ChatTurn(BaseModel):
    role: Literal["user", "assistant"]
    content: str = Field(min_length=1, max_length=6000)


class QueryRequest(BaseModel):
    question: str = Field(min_length=3, max_length=1500)
    session_id: str | None = None
    conversation_history: list[ChatTurn] = Field(default_factory=list)
    as_of: str | None = None
    start_date: str | None = None
    end_date: str | None = None
    source_types: list[str] = Field(default_factory=list)
    limit: int = Field(default=20, ge=1, le=50)


class RelationshipEvidence(BaseModel):
    source: str
    source_type: str = "Entity"
    relation: str
    target: str
    target_type: str = "Entity"
    timestamp: str
    source_id: str
    evidence: str = ""
    confidence: float = 0.8
    uncertain: bool = False


class Evidence(BaseModel):
    source_id: str
    source_type: str
    source_name: str = ""
    original_ref: str = ""
    timestamp: str
    text: str
    author: str | None = None
    team: str | None = None
    entities: list[str] = Field(default_factory=list)
    relationships: list[RelationshipEvidence] = Field(default_factory=list)
    relevance_reason: str = ""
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
    source_id: str | None = None
    evidence: str | None = None
    confidence: float = 0.8
    uncertain: bool = False
    highlighted: bool = False


class SubgraphDTO(BaseModel):
    nodes: list[GraphNodeDTO] = Field(default_factory=list)
    edges: list[GraphEdgeDTO] = Field(default_factory=list)
    highlighted_node_ids: list[str] = Field(default_factory=list)
    highlighted_edge_ids: list[str] = Field(default_factory=list)


class QueryPlanSummary(BaseModel):
    rewritten_question: str
    entities: list[str] = Field(default_factory=list)
    relation_intents: list[str] = Field(default_factory=list)
    start_date: str | None = None
    end_date: str | None = None
    as_of: str | None = None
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
    subgraph: SubgraphDTO = Field(default_factory=SubgraphDTO)
    query_plan: QueryPlanSummary | None = None
    follow_up_questions: list[str] = Field(default_factory=list)
    session_id: str | None = None
    graph_available: bool = False
    llm_available: bool = False
    synthesis_mode: str = "heuristic"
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
