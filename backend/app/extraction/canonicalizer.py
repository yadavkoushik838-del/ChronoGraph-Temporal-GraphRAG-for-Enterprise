from __future__ import annotations

import re

from app.models import EntityTypeLiteral


_ALIAS_MAP: dict[str, tuple[str, EntityTypeLiteral]] = {
    "aws": ("AWS", "Technology"),
    "amazon web services": ("AWS", "Technology"),
    "gcp": ("GCP", "Technology"),
    "google cloud": ("GCP", "Technology"),
    "google cloud platform": ("GCP", "Technology"),
    "kubernetes": ("Kubernetes", "Technology"),
    "k8s": ("Kubernetes", "Technology"),
    "gke": ("GKE", "Technology"),
    "gke autopilot": ("GKE", "Technology"),
    "eks": ("EKS", "Technology"),
    "aws eks": ("EKS", "Technology"),
    "postgresql": ("PostgreSQL", "Technology"),
    "postgres": ("PostgreSQL", "Technology"),
    "cloud sql": ("Cloud SQL", "Technology"),
    "cloud sql postgresql": ("Cloud SQL", "Technology"),
    "pgbouncer": ("PgBouncer", "Technology"),
    "neo4j": ("Neo4j", "Technology"),
    "docker": ("Docker", "Technology"),
    "terraform": ("Terraform", "Technology"),
    "prometheus": ("Prometheus", "Technology"),
    "fastapi": ("FastAPI", "Technology"),
    "ollama": ("Ollama", "Technology"),
    "iam": ("IAM", "Technology"),
    "kms": ("KMS", "Technology"),
    "soc2": ("SOC2", "Technology"),
    "soc2 type ii": ("SOC2", "Technology"),
    "rds": ("AWS RDS", "Technology"),
    "aws rds": ("AWS RDS", "Technology"),
    "nat gateway": ("AWS NAT Gateway", "Technology"),
    "vpc": ("VPC", "Technology"),
    "payments api": ("Payments API", "Project"),
    "analytics pipeline": ("Analytics Pipeline", "Project"),
    "chronograph": ("ChronoGraph", "Project"),
    "platform-infra": ("platform-infra", "Project"),
    "payments-api": ("payments-api", "Project"),
    "analytics-pipeline": ("analytics-pipeline", "Project"),
    "chronograph-forensics": ("chronograph-forensics", "Project"),
    "platform team": ("Platform Team", "Team"),
    "infrastructure team": ("Infrastructure Team", "Team"),
    "security team": ("Security Team", "Team"),
    "sre team": ("SRE Team", "Team"),
    "engineering leadership": ("Engineering Leadership", "Team"),
    "architecture review board": ("Architecture Review Board", "Organization"),
    "data platform team": ("Data Platform Team", "Team"),
    "engineering team": ("Engineering Team", "Team"),
    "amazon": ("Amazon Web Services", "Organization"),
    "google": ("Google Cloud", "Organization"),
}


def canonicalize_entity(name: str, entity_type: EntityTypeLiteral) -> tuple[str, EntityTypeLiteral]:
    cleaned = re.sub(r"\s+", " ", name).strip(" .,;:\"'()[]{}")
    if not cleaned:
        return name.strip(), entity_type
    lowered = cleaned.lower()
    if lowered in _ALIAS_MAP:
        return _ALIAS_MAP[lowered]
    return cleaned, entity_type
