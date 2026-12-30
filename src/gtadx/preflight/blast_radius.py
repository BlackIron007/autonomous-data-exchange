"""Pre-flight Target Side-Effect, Permission, and Blast-Radius Analyzer."""

from __future__ import annotations

from pydantic import BaseModel, Field

from gtadx.preflight.sequence_guard import SequenceFinding, SequenceGuard
from gtadx.schema.ir import MappingSpec, SchemaCatalog, SideEffectDescriptor


class BlastRadiusReport(BaseModel):
    """Pre-execution risk assessment surfaced at the Execution HITL Gate."""

    affected_entities: list[str]
    estimated_inserts: dict[str, int]
    estimated_updates: dict[str, int] = Field(default_factory=dict)
    sequence_findings: list[SequenceFinding] = Field(default_factory=list)
    side_effects: list[SideEffectDescriptor] = Field(default_factory=list)
    parent_lock_order_applied: bool = True
    irreversible_risk_score: int = Field(ge=0, le=100)
    warnings: list[str] = Field(default_factory=list)
    requires_confirmation: bool = True


_SEVERITY_WEIGHT = {
    "low": 4,
    "medium": 10,
    "high": 18,
    "critical": 28,
}


class BlastRadiusAnalyzer:
    """Scans target metadata for triggers, flows, rules, webhooks, perms, and sequences."""

    def __init__(self) -> None:
        self._sequence_guard = SequenceGuard()

    def analyze(
        self,
        *,
        target_catalog: SchemaCatalog,
        mapping: MappingSpec,
        estimated_row_counts: dict[str, int],
        extra_side_effects: list[SideEffectDescriptor] | None = None,
    ) -> BlastRadiusReport:
        """Compute BlastRadiusReport and irreversible_risk_score (0-100)."""
        sequence_findings = self._sequence_guard.analyze(target_catalog, mapping)

        affected_entities: list[str] = []
        estimated_inserts: dict[str, int] = {}
        side_effects: list[SideEffectDescriptor] = []
        seen_effects: set[tuple[str, str, str]] = set()

        for entity_map in mapping.entities:
            target_name = entity_map.target_entity
            if target_name not in estimated_inserts:
                affected_entities.append(target_name)
                estimated_inserts[target_name] = 0
            estimated_inserts[target_name] += estimated_row_counts.get(
                entity_map.source_entity,
                estimated_row_counts.get(target_name, 0),
            )
            target_entity = target_catalog.entities.get(target_name)
            if target_entity is not None:
                for effect in target_entity.side_effects:
                    key = (effect.entity, effect.kind, effect.name)
                    if key not in seen_effects:
                        seen_effects.add(key)
                        side_effects.append(effect)

        for effect in extra_side_effects or []:
            key = (effect.entity, effect.kind, effect.name)
            if key not in seen_effects:
                seen_effects.add(key)
                side_effects.append(effect)

        score = 0
        warnings: list[str] = []

        if any(f.irreversible_on_rollback for f in sequence_findings):
            score += 25
            warnings.extend(f.warning for f in sequence_findings)

        for effect in side_effects:
            score += _SEVERITY_WEIGHT[effect.severity]
            warnings.append(
                f"[{effect.severity.upper()} {effect.kind}] {effect.entity}: "
                f"{effect.name} — {effect.description or 'active target side effect'}"
            )

        total_rows = sum(estimated_inserts.values())
        if total_rows >= 1000:
            score += 10
            warnings.append(f"High-volume batch ({total_rows} estimated writes).")

        bounded_score = min(100, score)
        return BlastRadiusReport(
            affected_entities=affected_entities,
            estimated_inserts=estimated_inserts,
            sequence_findings=sequence_findings,
            side_effects=side_effects,
            parent_lock_order_applied=True,
            irreversible_risk_score=bounded_score,
            warnings=warnings,
            requires_confirmation=True,
        )
