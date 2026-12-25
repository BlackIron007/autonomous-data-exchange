"""Integration tests for FastAPI + WebSocket Control Plane & Self-Service Discovery."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient
from tests.fixtures.openapi_target_app import create_target_app

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager, RunConflictError
from gtadx.api.models import ConnectionSummary, RegisterConnectionRequest
from gtadx.connectors.http_resilience import HTTPWritePolicy
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.schema.ir import MappingSpec


def _seed_sqlite(db_path: Path) -> str:
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE departments (
            dept_id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            country TEXT,
            budget REAL NOT NULL
        );
        """
    )
    conn.execute("INSERT INTO departments VALUES (1, 'Engineering', 'US', 500000.0)")
    conn.execute("INSERT INTO departments VALUES (2, 'NegativeOps', 'US', -25000.0)")
    conn.commit()
    conn.close()
    return f"sqlite:///{db_path}"


def test_api_self_service_discovery_compile_hitl_self_heal_ws_and_certificate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GTADX_API_TOKEN", "studio-secret-token")
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "deterministic")
    src_uri = _seed_sqlite(tmp_path / "src.sqlite")
    target_app, target_db = create_target_app()

    mgr = ControlPlaneManager(state_db_path=tmp_path / "cp_state.sqlite")
    openapi_target = OpenAPIConnector(
        "http://127.0.0.1:8000",
        allow_private_network=True,
        inner_transport=httpx.ASGITransport(app=target_app),
        # The fixture rejects invalid departments before allocating or storing a row.
        write_policies={
            ("departments", "insert"): HTTPWritePolicy(non_application_statuses={422}),
        },
    )
    mgr.register_injected_connector(
        "tgt_api",
        openapi_target,
        summary=ConnectionSummary(
            conn_id="tgt_api",
            protocol="openapi3",
            endpoint_url="http://127.0.0.1:8000",
            allow_private_network=True,
        ),
    )

    api = create_control_plane_app(mgr)
    auth_headers = {"Authorization": "Bearer studio-secret-token"}

    with TestClient(api) as client:
        # 1. Auth guard + CORS check (including 127.0.0.1:3000)
        assert client.get("/profiles").status_code == 401
        health = client.get("/health", headers={"Origin": "http://127.0.0.1:3000"})
        assert health.status_code == 200
        assert health.headers.get("access-control-allow-origin") == "http://127.0.0.1:3000"
        assert client.get("/profiles", headers=auth_headers).status_code == 200

        # 2. SSRF block on private HTTP connection without allow_private_network
        ssrf_resp = client.post(
            "/connections",
            headers=auth_headers,
            json={
                "conn_id": "bad_ssrf",
                "protocol": "openapi3",
                "endpoint_url": "http://169.254.169.254/latest",
                "allow_private_network": False,
            },
        )
        assert ssrf_resp.status_code == 400

        # 3. Register SQLite source + paginated/searchable entity discovery
        conn_resp = client.post(
            "/connections",
            headers=auth_headers,
            json={
                "conn_id": "src_sql",
                "protocol": "sql",
                "endpoint_url": src_uri,
            },
        )
        assert conn_resp.status_code == 200

        ent_list = client.get(
            "/connections/tgt_api/entities?search=depart&limit=10&offset=0",
            headers=auth_headers,
        )
        assert ent_list.status_code == 200
        assert ent_list.json()["total"] == 1
        assert ent_list.json()["entities"][0]["name"] == "departments"

        ent_detail = client.get(
            "/connections/tgt_api/entities/departments", headers=auth_headers
        )
        assert ent_detail.status_code == 200
        assert ent_detail.json()["entity"]["primary_key"] == "id"

        # 4. Compile-Once AI Mapping endpoint
        compile_resp = client.post(
            "/mappings/compile",
            headers=auth_headers,
            json={
                "source_conn_id": "src_sql",
                "source_entity": "departments",
                "target_conn_id": "tgt_api",
                "target_entity": "departments",
                "sample_rows": [{"dept_id": 1, "name": "Eng", "country": "US", "budget": 100.0}],
            },
        )
        assert compile_resp.status_code == 200
        compiled_payload = compile_resp.json()
        mapping = MappingSpec.model_validate(compiled_payload["mapping_spec"])
        mapping.entities[0].numeric_reconcile_fields = ["budget"]

        # 5. Start run (pauses at Gate 1), then approve & resume through Gate 2 -> Gate 3 -> Execute
        r1 = client.post(
            "/runs",
            headers=auth_headers,
            json={
                "run_id": "api-run-1",
                "source_conn_id": "src_sql",
                "target_conn_id": "tgt_api",
                "mapping": mapping.model_dump(mode="json"),
                "auto_approve": False,
            },
        )
        assert r1.status_code == 200
        assert r1.json()["state"] == "AWAITING_SCHEMA_APPROVAL"

        # Stale hash check + gate artifact inspection
        gate1 = client.get("/runs/api-run-1/gates/schema_approval", headers=auth_headers)
        assert gate1.status_code == 200
        g1_hash = gate1.json()["artifact_hash"]
        stale_resp = client.post(
            "/runs/api-run-1/approve",
            headers=auth_headers,
            json={
                "gate": "schema_approval",
                "approver": "ui-operator",
                "expected_artifact_hash": "deadbeef" * 8,
            },
        )
        assert stale_resp.status_code == 409
        assert stale_resp.json()["detail"]["latest_artifact_hash"] == g1_hash

        for gate in ("schema_approval", "hygiene_approval", "execution_approval"):
            gate_info = client.get(f"/runs/api-run-1/gates/{gate}", headers=auth_headers)
            assert gate_info.status_code == 200
            app_r = client.post(
                "/runs/api-run-1/approve",
                headers=auth_headers,
                json={
                    "gate": gate,
                    "approver": "ui-operator",
                    "expected_artifact_hash": gate_info.json()["artifact_hash"],
                },
            )
            assert app_r.status_code == 200
            res_r = client.post(
                "/runs/api-run-1/resume",
                headers=auth_headers,
                json={"auto_approve": False},
            )
            assert res_r.status_code == 200

        # NegativeOps (-25000) is quarantined!
        assert res_r.json()["state"] == "QUARANTINE_REVIEW"
        assert res_r.json()["quarantined_count"] == 1
        q_resp = client.get("/runs/api-run-1/quarantine", headers=auth_headers)
        assert q_resp.status_code == 200
        assert len(q_resp.json()["quarantined"]) == 1

        runs_resp = client.get("/runs", headers=auth_headers)
        assert runs_resp.status_code == 200
        assert any(r["run_id"] == "api-run-1" for r in runs_resp.json())

        # 6. Quarantine Self-Healer propose + Gate 4 approve + apply -> COMPLETED
        heal_prop = client.post("/runs/api-run-1/self-heal/propose", headers=auth_headers)
        assert heal_prop.status_code == 200
        assert len(heal_prop.json()["proposals"]) == 1
        assert heal_prop.json()["proposals"][0]["repair_sql"] == 'ABS("budget")'

        client.post(
            "/runs/api-run-1/approve",
            headers=auth_headers,
            json={"gate": "quarantine_resolution", "approver": "steward"},
        )
        heal_apply = client.post(
            "/runs/api-run-1/self-heal/apply",
            headers=auth_headers,
            json={"auto_approve": False},
        )
        assert heal_apply.status_code == 200
        assert heal_apply.json() == {"repaired_succeeded": 1, "still_quarantined": 0}
        assert len(target_db.departments) == 2

        # 7. Audit Certificate (JSON & XSS-safe HTML)
        cert_json = client.get("/runs/api-run-1/certificate?format=json", headers=auth_headers)
        assert cert_json.status_code == 200
        assert len(cert_json.json()["certificate_sha256"]) == 64

        cert_html = client.get("/runs/api-run-1/certificate?format=html", headers=auth_headers)
        assert cert_html.status_code == 200
        assert "Data Transfer Assurance Report" in cert_html.text
        assert "Grant Thornton Bharat LLP" in cert_html.text

        # 8. WebSocket replay (?since_seq=0)
        with client.websocket_connect(
            "/ws/runs/api-run-1?since_seq=0&token=studio-secret-token"
        ) as ws:
            first_ev = ws.receive_json()
            assert first_ev["run_id"] == "api-run-1"
            assert first_ev["seq_no"] == 1

        # 9. Rollback preflight sequence-gap warning + 1-click Rollback via REST
        rb_pre = client.get("/runs/api-run-1/rollback/preflight", headers=auth_headers)
        assert rb_pre.status_code == 200
        assert rb_pre.json()["requires_sequence_confirmation"] is True
        assert len(rb_pre.json()["sequence_gap_warnings"]) >= 1

        rb = client.post(
            "/runs/api-run-1/rollback",
            headers=auth_headers,
            json={"confirm_sequence_gaps": True},
        )
        assert rb.status_code == 200
        assert rb.json()["state"] == "ROLLED_BACK"
        assert len(target_db.departments) == 0

    mgr.close()


@pytest.mark.asyncio
async def test_manager_blocks_concurrent_resume_on_same_run_id(tmp_path: Path) -> None:
    mgr = ControlPlaneManager(state_db_path=tmp_path / "lock.sqlite")
    mgr.register_connection(
        RegisterConnectionRequest(
            conn_id="s",
            protocol="sql",
            endpoint_url=_seed_sqlite(tmp_path / "lsrc.sqlite"),
        )
    )
    mgr._active_runs.add("busy-run")
    with pytest.raises(RunConflictError):
        await mgr.start_or_resume_run(
            run_id="busy-run",
            source_conn_id="s",
            target_conn_id="s",
            mapping=MappingSpec(entities=[]),
        )
    mgr.close()
