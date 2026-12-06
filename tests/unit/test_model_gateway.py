"""Model gateway unit tests (Design Spec §5.5, §17.3-8, INV-017).

Covers deterministic stub behavior (reproducible output, full provenance fields,
`model_identity == "deterministic_stub"`), OpenAI-compatible request construction /
timeouts / parse failures (`parse_ok=False`), and factory validation. No DB required.
"""

from __future__ import annotations

import json
import re

import httpx
import pytest

from agent_memory.config import ModelsConfig
from agent_memory.domain import ports
from agent_memory.domain.errors import CapabilityUnavailableError, ValidationError
from agent_memory.infrastructure.adapters.clock import ManualClock
from agent_memory.infrastructure.adapters.model_gateway import (
    STUB_MODEL_IDENTITY,
    AnthropicModelGateway,
    DeterministicModelGateway,
    OpenAICompatModelGateway,
    RawResponseStore,
    build_model_gateway,
)

_SHA256_RE = re.compile(r"\A[0-9a-f]{64}\Z")


class TestDeterministicStub:
    """Explicit dev-mode stub (Design Spec §5.5): deterministic output + full provenance."""

    def _gateway(self) -> DeterministicModelGateway:
        clock = ManualClock()
        return DeterministicModelGateway(record_store=RawResponseStore(), clock=clock)

    def test_same_input_same_output(self) -> None:
        """Identical input yields identical data, input_hash, and raw reference (Design Spec §5.5)."""
        gw = self._gateway()
        kwargs = {
            "task": "extract-claims",
            "input_text": "User says: never invoke models inside a database transaction.",
            "schema_version": "claim-extract-v1",
            "prompt_version": "p1",
            "candidates": {"claim_id": ["c-2", "c-1", "c-3"]},
        }
        r1 = gw.extract_structured(**kwargs)
        r2 = gw.extract_structured(**kwargs)
        assert r1 == r2
        assert r1.data == r2.data

    def test_model_identity_is_deterministic_stub(self) -> None:
        """model_identity must be exactly 'deterministic_stub' (Design Spec §5.5, INV-017)."""
        gw = self._gateway()
        assert gw.model_identity == STUB_MODEL_IDENTITY == "deterministic_stub"
        result = gw.extract_structured(
            task="t", input_text="x", schema_version="v1", prompt_version="p1"
        )
        assert result.model_identity == "deterministic_stub"

    def test_lineage_fields_all_filled(self) -> None:
        """All provenance fields are populated and raw_response_ref points to local stub record (Design
        Spec §5.5).
        """
        gw = self._gateway()
        result = gw.extract_structured(
            task="t",
            input_text="input body",
            schema_version="v1",
            prompt_version="p1",
            candidates={"claim_id": ["a", "b"]},
        )
        assert result.data
        assert result.model_identity == "deterministic_stub"
        assert result.prompt_version == "p1"
        assert _SHA256_RE.match(result.input_hash)
        assert result.output_schema_version == "v1"
        assert result.generated_at.tzinfo is not None  # tz-aware UTC (Design Spec §3.7)
        assert result.parse_ok is True
        assert result.usage, "usage must record token estimates"
        assert result.raw_response_ref is not None
        raw = gw.record_store.get(result.raw_response_ref)
        assert raw is not None
        assert json.loads(raw)["input_hash"] == result.input_hash

    def test_only_selects_from_candidates(self) -> None:
        """Candidate selection only picks from provided sets; never fabricates IDs (Design Spec §5.5)."""
        gw = self._gateway()
        result = gw.extract_structured(
            task="t",
            input_text="x",
            schema_version="v1",
            prompt_version="p1",
            candidates={"claim_id": ["only-a", "only-b"], "episode_id": []},
        )
        selected = result.data["selected_ids"]
        assert set(selected["claim_id"]) <= {"only-a", "only-b"}
        assert selected["claim_id"], "non-empty candidate list should yield a deterministic pick"
        assert selected["episode_id"] == []

    def test_no_placeholder_prose_in_stub_output(self) -> None:
        """Stub output carries hash-derived metadata only, not placeholder prose (Design Spec §5.5)."""
        gw = self._gateway()
        result = gw.extract_structured(
            task="t", input_text="raw text", schema_version="v1", prompt_version="p1"
        )
        assert result.data["stub"] is True
        assert result.data["deterministic_seed"] == result.input_hash

    def test_summarize_deterministic_with_stub_marker(self) -> None:
        gw = self._gateway()
        r1 = gw.summarize(input_text="long text", prompt_version="p2", max_tokens=100)
        r2 = gw.summarize(input_text="long text", prompt_version="p2", max_tokens=100)
        assert r1 == r2
        assert r1.data["stub"] is True
        assert r1.data["summary"].startswith("stub-summary:")
        assert r1.model_identity == "deterministic_stub"
        assert r1.raw_response_ref is not None
        assert r1.parse_ok is True

    def test_satisfies_port(self) -> None:
        assert isinstance(self._gateway(), ports.ModelGateway)


class TestOpenAICompat:
    """OpenAI-compatible adapter (Design Spec §5.5): request construction, usage, retries, parse failure."""

    def _gateway(self, handler, **kwargs) -> OpenAICompatModelGateway:
        transport = httpx.MockTransport(handler)
        defaults = {
            "model_name": "gpt-4.1-mini-2025-04-14",
            "api_base": "https://api.example.com/v1",
            "api_key": "test-key",
            "model_revision": "r7",
            "timeout_seconds": 5.0,
            "max_retries": 2,
            "backoff_seconds": 0.0,
            "transport": transport,
        }
        defaults.update(kwargs)
        return OpenAICompatModelGateway(**defaults)

    @staticmethod
    def _chat_response(content: str, usage: dict | None = None) -> httpx.Response:
        payload = {
            "choices": [{"message": {"role": "assistant", "content": content}}],
            "usage": usage if usage is not None else {},
        }
        return httpx.Response(200, json=payload)

    def test_request_construction(self) -> None:
        """Request payload: model name, JSON response_format, and candidate ID injection (Design Spec
        §5.5).
        """
        seen: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request)
            return self._chat_response('{"claim_ids": ["c-1"]}')

        gw = self._gateway(handler)
        gw.extract_structured(
            task="extract",
            input_text="body text",
            schema_version="v1",
            prompt_version="p1",
            candidates={"claim_ids": ["c-1", "c-2"]},
        )
        assert len(seen) == 1
        req = seen[0]
        assert req.url.path.endswith("/chat/completions")
        assert req.headers["Authorization"] == "Bearer test-key"
        body = json.loads(req.content)
        assert body["model"] == "gpt-4.1-mini-2025-04-14"
        assert body["response_format"] == {"type": "json_object"}
        joined = json.dumps(body, ensure_ascii=False)
        assert "c-1" in joined and "c-2" in joined
        assert "candidate" in joined.lower()  # Candidate ID set injected into prompt

    def test_success_parses_and_records_usage(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return self._chat_response(
                '{"claim_ids": ["c-1"]}',
                usage={"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
            )

        gw = self._gateway(handler)
        result = gw.extract_structured(
            task="t", input_text="x", schema_version="v1", prompt_version="p1"
        )
        assert result.parse_ok is True
        assert result.data == {"claim_ids": ["c-1"]}
        assert result.usage == {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
        assert result.model_identity == "gpt-4.1-mini-2025-04-14@r7"
        assert _SHA256_RE.match(result.input_hash)
        assert result.raw_response_ref is not None

    def test_parse_failure_keeps_raw_without_autofill(self) -> None:
        """Parse failure: parse_ok=False, empty data, raw preserved, no auto-filled IDs (Design Spec §5.5)."""

        def handler(request: httpx.Request) -> httpx.Response:
            return self._chat_response("not valid JSON, model went off-script")

        gw = self._gateway(handler)
        result = gw.extract_structured(
            task="t", input_text="x", schema_version="v1", prompt_version="p1"
        )
        assert result.parse_ok is False
        assert result.data == {}
        assert result.raw_response_ref is not None
        raw = gw.record_store.get(result.raw_response_ref)
        assert raw is not None
        assert "not valid JSON" in raw  # Raw payload preserved intact

    def test_timeout_retries_then_raises(self) -> None:
        """Timeouts retry up to max_retries then raise CapabilityUnavailableError."""
        calls: list[int] = []

        def handler(request: httpx.Request) -> httpx.Response:
            calls.append(1)
            raise httpx.ReadTimeout("timed out")

        gw = self._gateway(handler, max_retries=2)
        with pytest.raises(CapabilityUnavailableError):
            gw.extract_structured(
                task="t", input_text="x", schema_version="v1", prompt_version="p1"
            )
        assert len(calls) == 3  # 1 initial attempt + 2 retries

    def test_retryable_status_then_success(self) -> None:
        calls: list[int] = []

        def handler(request: httpx.Request) -> httpx.Response:
            calls.append(1)
            if len(calls) == 1:
                return httpx.Response(503)
            return self._chat_response('{"ok": true}')

        gw = self._gateway(handler)
        result = gw.extract_structured(
            task="t", input_text="x", schema_version="v1", prompt_version="p1"
        )
        assert result.parse_ok is True
        assert len(calls) == 2

    def test_client_error_no_retry(self) -> None:
        """Non-429 4xx responses are not retried because the request itself is invalid."""
        calls: list[int] = []

        def handler(request: httpx.Request) -> httpx.Response:
            calls.append(1)
            return httpx.Response(400)

        gw = self._gateway(handler)
        with pytest.raises(CapabilityUnavailableError):
            gw.summarize(input_text="x", prompt_version="p1", max_tokens=10)
        assert len(calls) == 1

    def test_summarize_success(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return self._chat_response("summary body")

        gw = self._gateway(handler)
        result = gw.summarize(input_text="long text", prompt_version="p2", max_tokens=100)
        assert result.parse_ok is True
        assert result.data == {"summary": "summary body"}
        assert result.model_identity == "gpt-4.1-mini-2025-04-14@r7"

    def test_rejects_latest_model_name(self) -> None:
        with pytest.raises(ValidationError):
            OpenAICompatModelGateway(
                model_name="latest",
                api_base="https://api.example.com/v1",
                api_key="k",
            )

    def test_observation_extract_prompt_includes_schema_and_validates(self) -> None:
        """observation_extract injects a JSON schema guide matching _validate_extraction."""
        from agent_memory.application.handlers import _validate_extraction

        seen_bodies: list[dict] = []
        seg_id = "0194f0a0-0000-7000-8000-000000000001"
        valid_reply = json.dumps(
            {
                "observations": [
                    {
                        "subject": "Postgres",
                        "predicate": "requires_extension",
                        "object": "pgvector",
                        "source_segment_ref": seg_id,
                        "confidence": 0.95,
                        "unknown": False,
                    }
                ],
                "claim_candidates": [
                    {
                        "subject": "Postgres",
                        "content_text": "PostgreSQL requires the pgvector extension.",
                        "source_segment_ref": seg_id,
                        "confidence": 0.95,
                        "language": "en",
                    }
                ],
            },
            ensure_ascii=False,
        )

        def handler(request: httpx.Request) -> httpx.Response:
            seen_bodies.append(json.loads(request.content))
            return self._chat_response(valid_reply)

        gw = self._gateway(handler)
        result = gw.extract_structured(
            task="observation_extract",
            input_text=f"[segment_id={seg_id}]\nPostgreSQL requires pgvector.",
            schema_version="observation-extract-v1",
            prompt_version="observation-extract-p1",
            candidates={"segment_ids": [seg_id], "source_ids": [], "claim_ids": []},
        )
        assert result.parse_ok is True
        sys_msg = seen_bodies[0]["messages"][0]["content"]
        assert '"observations"' in sys_msg
        assert '"claim_candidates"' in sys_msg
        assert '"source_segment_ref"' in sys_msg

        report = _validate_extraction(
            result.data, candidates={"segment_ids": [seg_id], "source_ids": [], "claim_ids": []}
        )
        assert len(report["accepted_observations"]) == 1
        assert len(report["accepted_claims"]) == 1
        assert report["rejected"] == []


class TestAnthropicSkeleton:
    def test_raises_capability_unavailable(self) -> None:
        """Skeleton implementation: raises CapabilityUnavailableError (Design Spec §0.4)."""
        gw = AnthropicModelGateway()
        with pytest.raises(CapabilityUnavailableError):
            gw.extract_structured(
                task="t", input_text="x", schema_version="v1", prompt_version="p1"
            )
        with pytest.raises(CapabilityUnavailableError):
            gw.summarize(input_text="x", prompt_version="p1", max_tokens=10)


class TestFactory:
    def test_dev_stub(self) -> None:
        gw = build_model_gateway(ModelsConfig(mode="dev", adapter="deterministic_stub"))
        assert isinstance(gw, DeterministicModelGateway)

    def test_prod_stub_rejected(self) -> None:
        """Stub is forbidden in prod mode (INV-017, Design Spec §17.3-8)."""
        with pytest.raises(ValidationError):
            build_model_gateway(ModelsConfig(mode="prod", adapter="deterministic_stub"))

    def test_openai_compat_missing_key_rejected(self) -> None:
        """Missing API key fails immediately without silent fallback (INV-017)."""
        cfg = ModelsConfig(
            mode="prod", adapter="openai_compat", api_key_env="AGENT_MEMORY_TEST_NO_KEY_XYZ"
        )
        with pytest.raises(CapabilityUnavailableError):
            build_model_gateway(cfg)

    def test_openai_compat_with_key(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("AGENT_MEMORY_TEST_KEY_OK", "sk-test")
        cfg = ModelsConfig(
            mode="dev", adapter="openai_compat", api_key_env="AGENT_MEMORY_TEST_KEY_OK"
        )
        gw = build_model_gateway(cfg)
        assert isinstance(gw, OpenAICompatModelGateway)
        assert cfg.model_name in gw.model_identity
