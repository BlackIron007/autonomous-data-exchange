"""Pre-flight Auto-Number and SQL Sequence Guard."""

from __future__ import annotations

from pydantic import BaseModel

from gtadx.schema.ir import MappingSpec, SchemaCatalog, SequenceStrategy


class SequenceFinding(BaseModel):
    """Pre-flight diagnostic for a target auto-number or SQL sequence field."""

    entity: str
    field: str
    sequence_name: str | None = None
    strategy: SequenceStrategy
    is_read_only: bool
    irreversible_on_rollback: bool
    warning: str
    recommended_action: str


class SequenceGuard:
    """Detects target auto-number/sequence columns and evaluates rollback/rebase impacts."""

    def analyze(
        self,
        target_catalog: SchemaCatalog,
        mapping: MappingSpec,
    ) -> list[SequenceFinding]:
        """Inspect mapped target entities for auto-number / SERIAL / IDENTITY columns."""
        findings: list[SequenceFinding] = []
        for entity_map in mapping.entities:
            target_entity = target_catalog.entities.get(entity_map.target_entity)
            if target_entity is None:
                continue
            mapped_targets = {fm.target_field for fm in entity_map.field_mappings}
            for field in target_entity.auto_number_fields():
                strategy = (
                    entity_map.sequence_strategy
                    if field.sequence_strategy == SequenceStrategy.READ_ONLY_SKIP
                    else field.sequence_strategy
                )
                direct_write_attempted = field.name in mapped_targets and field.read_only
                irreversible = strategy in {
                    SequenceStrategy.READ_ONLY_SKIP,
                    SequenceStrategy.ALTER_SEQUENCE,
                    SequenceStrategy.EXTERNAL_ID_PRESERVE,
                }
                if direct_write_attempted:
                    warning = (
                        f"{target_entity.name}.{field.name} is read-only auto-number "
                        f"but mapped directly; direct inserts will be rejected or stripped."
                    )
                    action = (
                        "Switch to REBASE_VIA_TEMP_TEXT or map legacy ID into an external-ID field."
                    )
                elif strategy == SequenceStrategy.REBASE_VIA_TEMP_TEXT:
                    warning = (
                        f"{target_entity.name}.{field.name} uses temporary text-swap rebase; "
                        "sequence counter will still advance on auto-number re-activation."
                    )
                    action = "Capture pre-migration sequence watermark and rebase after load."
                else:
                    warning = (
                        f"{target_entity.name}.{field.name} increments target sequence "
                        f"({field.sequence_name or 'auto-number'}); compensating rollback deletes "
                        "rows but leaves permanent sequence gaps."
                    )
                    action = (
                        "Preserve legacy values in an external_id field or rebase sequence "
                        "post-rollback if contiguous numbering is required."
                    )

                findings.append(
                    SequenceFinding(
                        entity=target_entity.name,
                        field=field.name,
                        sequence_name=field.sequence_name,
                        strategy=strategy,
                        is_read_only=field.read_only,
                        irreversible_on_rollback=irreversible,
                        warning=warning,
                        recommended_action=action,
                    )
                )
        return findings

    @staticmethod
    def rollback_sequence_warnings(findings: list[SequenceFinding]) -> list[str]:
        """Return operator warnings when rolling back runs that consumed target sequences."""
        return [
            (
                f"SEQUENCE GAP WARNING [{f.entity}.{f.field}]: "
                f"Target sequence '{f.sequence_name or f.field}' was incremented during load; "
                "compensating DELETE rollback will leave permanent numbering gaps."
            )
            for f in findings
            if f.irreversible_on_rollback
        ]
