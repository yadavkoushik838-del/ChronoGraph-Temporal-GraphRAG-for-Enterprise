from __future__ import annotations

import logging
from typing import Any

from app.config import settings
from app.extraction.llm_extractor import extract_with_ollama
from app.extraction.models import ExtractionResult
from app.extraction.ollama_client import OllamaClientManager
from app.extraction.rule_extractor import extract_with_rules
from app.ingestion.schemas import NormalizedRecord

logger = logging.getLogger(__name__)


def extract_structured_record(
    record: dict[str, Any] | NormalizedRecord,
    mode: str | None = None,
    ollama_manager: OllamaClientManager | None = None,
    model_name: str | None = None,
    ai_gateway: Any | None = None,
    provider: str | None = None,
) -> ExtractionResult:
    """Extract entities and temporal relationships using AIGateway/Ollama or heuristic fallback."""
    from app.ai_gateway.models import QuotaExceededError

    payload = record.model_dump() if isinstance(record, NormalizedRecord) else dict(record)
    selected_mode = (mode or settings.extraction_mode or "auto").lower()

    if selected_mode in {"auto", "ollama", "openai_compatible"}:
        eff_provider = provider or ("openai_compatible" if selected_mode == "openai_compatible" else None)
        try:
            result = extract_with_ollama(
                payload,
                ollama_manager=ollama_manager,
                model_name=model_name,
                ai_gateway=ai_gateway,
                provider=eff_provider,
            )
            # Ensure baseline date entity is attached if LLM omitted it
            if result.timestamp and not any(e.type == "Date" for e in result.entities):
                from app.extraction.models import ExtractedEntity

                result.entities.append(
                    ExtractedEntity(
                        name=result.timestamp[:10],
                        canonical_name=result.timestamp[:10],
                        type="Date",
                        confidence=0.98,
                    )
                )
            return result
        except QuotaExceededError:
            raise
        except Exception as exc:
            logger.info("Falling back to heuristic extractor for %s: %s", payload.get("id"), exc)
            fallback = extract_with_rules(payload)
            if selected_mode in {"ollama", "openai_compatible"}:
                fallback.warnings.append(f"Requested {selected_mode} extraction failed ({exc}); used heuristic fallback.")
            return fallback

    return extract_with_rules(payload)


def extract_facts(record: dict[str, Any], use_llm: bool = False) -> dict[str, Any]:
    """Backwards-compatible record fact extractor used by legacy callers and unit tests."""
    mode = "auto" if use_llm else "heuristic"
    structured = extract_structured_record(record, mode=mode)
    primary_relation = "DISCUSSED"
    if structured.relationships:
        primary_relation = structured.relationships[0].relation
    entity_names = list(
        dict.fromkeys(
            e.canonical_name
            for e in structured.entities
            if e.type in {"Technology", "Person", "Project", "Team", "Decision", "Event"}
        )
    )
    return {
        "source_id": structured.source_id,
        "source_type": structured.source_type,
        "timestamp": structured.timestamp,
        "text": structured.text,
        "entities": entity_names,
        "relation": primary_relation,
        "structured": structured.model_dump(),
    }
