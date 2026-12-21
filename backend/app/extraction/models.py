from __future__ import annotations

from pydantic import BaseModel, Field

from app.models import EntityTypeLiteral, RelationTypeLiteral


class ExtractedEntity(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    canonical_name: str = Field(min_length=1, max_length=120)
    type: EntityTypeLiteral
    aliases: list[str] = Field(default_factory=list)
    confidence: float = Field(default=0.85, ge=0.0, le=1.0)


class ExtractedRelationship(BaseModel):
    source: str = Field(min_length=1, max_length=120)
    source_type: EntityTypeLiteral
    relation: RelationTypeLiteral
    target: str = Field(min_length=1, max_length=120)
    target_type: EntityTypeLiteral
    timestamp: str
    valid_from: str | None = None
    valid_to: str | None = None
    source_id: str
    evidence: str = Field(min_length=1, max_length=1000)
    confidence: float = Field(default=0.8, ge=0.0, le=1.0)
    uncertain: bool = False


class ExtractionResult(BaseModel):
    source_id: str
    source_type: str
    timestamp: str
    text: str
    entities: list[ExtractedEntity] = Field(default_factory=list)
    relationships: list[ExtractedRelationship] = Field(default_factory=list)
    events: list[str] = Field(default_factory=list)
    decisions: list[str] = Field(default_factory=list)
    summary: str = ""
    extraction_mode: str = "heuristic"
    model_used: str | None = None
    warnings: list[str] = Field(default_factory=list)


class LLMEntityItem(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    type: EntityTypeLiteral


class LLMRelationshipItem(BaseModel):
    source: str = Field(min_length=1, max_length=120)
    source_type: EntityTypeLiteral
    relation: RelationTypeLiteral
    target: str = Field(min_length=1, max_length=120)
    target_type: EntityTypeLiteral
    evidence: str = Field(min_length=1, max_length=500)
    confidence: float = Field(default=0.8, ge=0.0, le=1.0)
    uncertain: bool = False


class LLMExtractionPayload(BaseModel):
    """Structured schema enforced for Ollama + LlamaIndex entity/relation extraction."""

    entities: list[LLMEntityItem] = Field(default_factory=list)
    relationships: list[LLMRelationshipItem] = Field(default_factory=list)
    events: list[str] = Field(default_factory=list)
    decisions: list[str] = Field(default_factory=list)
    summary: str = Field(default="", max_length=500)
