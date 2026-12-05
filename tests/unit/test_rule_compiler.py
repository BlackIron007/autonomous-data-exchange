"""Unit tests for Plain-English Business Rule Compiler, SQL safety, and NULL-safe diffs."""

from __future__ import annotations

import httpx
import pyarrow as pa
import pytest

from gtadx.hygiene.rule_compiler import (
    BusinessRuleCompiler,
    BusinessRuleEngine,
    BusinessRuleSpec,
    validate_business_rule_sql,
)
from gtadx.schema.ir import EntitySchema, FieldSchema, FieldType
from gtadx.schema.llm_provider import LLMConfig, UniversalLLMClient


def _accounts_schema() -> EntitySchema:
    return EntitySchema(
        name="Accounts",
        primary_key="ID",
        fields=[
            FieldSchema(name="ID", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(name="status", field_type=FieldType.STRING, nullable=True),
            FieldSchema(name="created_at", field_type=FieldType.DATE),
            FieldSchema(name="revenue", field_type=FieldType.FLOAT64),
            FieldSchema(name="Tier", field_type=FieldType.STRING, nullable=True),
            FieldSchema(name="ssn", field_type=FieldType.STRING, nullable=True),
        ],
    )


@pytest.mark.asyncio
async def test_rule_compiler_exclude_update_null_preservation_and_redacted_diffs() -> None:
    schema = _accounts_schema()
    compiler = BusinessRuleCompiler(llm_client=None)
    rule = await compiler.compile(
        schema=schema,
        rule_text=(
            "Exclude records where status is 'Archived' or year < 2022, "
            "and set Tier = 'Enterprise' when revenue >= 5000000"
        ),
    )

    assert rule.exclude_where_sql is not None
    assert "Tier" in rule.column_updates
    assert rule.llm_tokens_at_runtime == 0

    tbl = pa.table(
        {
            "ID": ["A1", "A2", "A3", "A4"],
            "status": ["Archived", "Active", None, "Active"],  # A3 NULL status must stay!
            "created_at": ["2024-01-01", "2020-05-01", "2024-03-01", "2025-01-01"],
            "revenue": [8000000.0, 100000.0, 6000000.0, 100000.0],
            "Tier": ["SMB", "SMB", "SMB", "Mid"],
            "ssn": ["123-45-1001", "123-45-1002", "123-45-1003", "123-45-1004"],
        }
    )

    engine = BusinessRuleEngine()
    impact = engine.preview_impact(table=tbl, schema=schema, rule=rule, limit=10, redact_pii=True)
    assert impact.rows_before == 4
    assert impact.rows_excluded == 2  # A1 (Archived) and A2 (2020 < 2022)
    assert impact.rows_modified == 1  # A3 (NULL status kept, revenue >= 5M -> Tier='Enterprise')
    assert impact.llm_tokens_at_runtime == 0

    by_id = {d.before_row["ID"]: d for d in impact.sample_diffs}
    assert by_id["A1"].status == "EXCLUDED"
    assert by_id["A2"].status == "EXCLUDED"
    assert by_id["A3"].status == "MODIFIED"
    assert by_id["A3"].after_row["Tier"] == "Enterprise"
    assert by_id["A3"].before_row["ssn"] == "***1003"
    assert by_id["A4"].status == "UNCHANGED"

    applied_tbl, excluded_cnt = engine.apply_rules(table=tbl, rules=[rule])
    assert excluded_cnt == 2
    assert applied_tbl.num_rows == 2
    out_rows = {r["ID"]: r for r in applied_tbl.to_pylist()}
    assert out_rows["A3"]["Tier"] == "Enterprise"
    assert out_rows["A4"]["Tier"] == "Mid"


@pytest.mark.asyncio
async def test_rule_compiler_llm_metadata_only_and_rejects_sql_injection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENROUTER_API_KEY", "sk-or-rule-test")
    schema = _accounts_schema()
    seen_payloads: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_payloads.append(request.content.decode("utf-8"))
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": (
                                '{"exclude_where_sql": "\\"status\\" = \'Archived\'", '
                                '"column_updates": {"Tier": "\'VIP\'"}, '
                                '"rationale": "Promotes non-archived accounts"}'
                            )
                        }
                    }
                ]
            },
        )

    client = UniversalLLMClient(
        config=LLMConfig.from_env(),
        inner_transport=httpx.MockTransport(handler),
        dns_resolver=lambda host, port, **kw: [(2, 1, 6, "", ("93.184.216.34", port))],
    )
    compiler = BusinessRuleCompiler(llm_client=client)
    compiled = await compiler.compile(schema=schema, rule_text="Drop Archived and tag Tier VIP")
    assert compiled.column_updates["Tier"] == "'VIP'"
    assert len(seen_payloads) == 1
    # Verify NO customer data rows were transmitted to LLM
    assert "123-45-1001" not in seen_payloads[0]

    # Reject dangerous functions or primary-key overwrites
    with pytest.raises(ValueError):
        validate_business_rule_sql(
            BusinessRuleSpec(
                rule_id="bad-1",
                entity="Accounts",
                rule_text="hack",
                exclude_where_sql="getenv('OPENROUTER_API_KEY') IS NOT NULL",
            ),
            schema,
        )
    with pytest.raises(ValueError):
        validate_business_rule_sql(
            BusinessRuleSpec(
                rule_id="bad-2",
                entity="Accounts",
                rule_text="hack pk",
                column_updates={"ID": "'NEW'"},
            ),
            schema,
        )
