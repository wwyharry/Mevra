"""Embedding gateway adapters (Design Spec §4.4, §10.6, §17.3-7).

- `DeterministicEmbeddingGateway`: explicit dev-mode `local_hash` stub — hash-derived
  pseudo-vectors, `is_stub=True`, `normalization_version` tagged with `-stub`, producing
  stub provenance (Design Spec §10.6);
- `OpenAICompatEmbeddingGateway`: real `/embeddings` vectors with dimension validation
  and L2 normalization, `is_stub=False`;
- `smoke_semantic_recall()`: fixed "semantically similar, lexically distinct" samples
  verifying cosine similarity ordering (INV-023 foundation); returns False on failure
  for capability matrix reporting (Design Spec §10.6, §17.3-7).

Vector channel capabilities must be reported honestly: stub embeddings do not support
semantic recall, and smoke-test failures must never be silenced (INV-023, Design Spec
§0.4 capability honesty). Changing model, dimensions, or normalization requires a
blue-green rebuild under a new projection version (Design Spec §10.5, §10.6).
"""

from __future__ import annotations

import hashlib
import math
import os
import time
from collections.abc import Sequence

import httpx

from agent_memory.config import ModelsConfig
from agent_memory.domain.algorithm_identity import VectorAlgorithmIdentity
from agent_memory.domain.errors import CapabilityUnavailableError, ValidationError
from agent_memory.domain.ports import Clock, EmbeddingGateway, EmbeddingResult
from agent_memory.infrastructure.adapters.clock import SystemClock

#: Model name for DeterministicEmbeddingGateway (Design Spec §10.6: local_hash is explicit dev-mode only)
STUB_EMBEDDING_MODEL = "local_hash"

#: Stub embedding pseudo-model revision
STUB_MODEL_REVISION = "local_hash-v1"

#: Fixed semantic recall smoke samples (INV-023): (query, semantically_similar, unrelated).
#: Deliberately minimal lexical overlap to test semantic recall rather than word matching (Design Spec §10.6).
SMOKE_SAMPLES: tuple[tuple[str, str, str], ...] = (
    (
        "How to keep an indoor cat happy",
        "Providing toys and daily companionship helps felines stay content",
        "Quarterly revenue increased by twelve percent year over year",
    ),
    (
        "How to relieve lower back discomfort from sitting all day",
        "Desk workers should stand up and stretch periodically to protect their spine",
        "The narrative structure of this novel is remarkably intricate",
    ),
    (
        "How to chill a beverage quickly",
        "Wrapping the bottle in a damp towel inside the freezer accelerates cooling",
        "The city council passed a new traffic ordinance yesterday",
    ),
)


def cosine_similarity(a: Sequence[float], b: Sequence[float]) -> float:
    """Compute cosine similarity; raises explicitly on dimension mismatch or zero vector."""
    if len(a) != len(b):
        raise ValidationError(f"vector dimension mismatch: {len(a)} vs {len(b)}")
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na == 0.0 or nb == 0.0:
        raise ValidationError("zero vector has no cosine similarity")
    return dot / (na * nb)


def l2_normalize(vector: Sequence[float]) -> tuple[float, ...]:
    """L2-normalize to a unit vector; raises on zero vector (Design Spec §10.6 explicit normalization)."""
    norm = math.sqrt(sum(x * x for x in vector))
    if norm == 0.0:
        raise ValidationError("cannot L2-normalize a zero vector")
    return tuple(x / norm for x in vector)


def _pseudo_vector(text: str, dimensions: int) -> tuple[float, ...]:
    """Hash-chain pseudo-vector: expand SHA-256 chain to target dimensions and L2-normalize
    (deterministic stub).
    """
    block = hashlib.sha256(text.encode("utf-8")).digest()
    values: list[float] = []
    while len(values) < dimensions:
        for off in range(0, len(block), 4):
            if len(values) >= dimensions:
                break
            u = int.from_bytes(block[off : off + 4], "big") / 0xFFFFFFFF
            values.append(u * 2.0 - 1.0)
        block = hashlib.sha256(block).digest()
    return l2_normalize(values)


class DeterministicEmbeddingGateway:
    """`local_hash` stub (Design Spec §10.6, ADR-012): explicit dev mode only.

    Deterministic hash-derived vectors (`is_stub=True`); `normalization_version` carries
    the `-stub` suffix so provenance is explicit and the capability matrix never claims
    semantic retrieval is available.
    """

    def __init__(
        self,
        *,
        dimensions: int = 256,
        normalization_version: str = "l2-v1",
        clock: Clock | None = None,
    ) -> None:
        if dimensions <= 0:
            raise ValidationError("dimensions must be positive")
        self._dimensions = dimensions
        # Tag stub provenance in normalization_version and algorithm identity (Design Spec §5.5)
        self._normalization_version = f"{normalization_version}-stub"
        self._clock: Clock = clock if clock is not None else SystemClock()

    @property
    def is_stub(self) -> bool:
        return True

    def embed(self, texts: Sequence[str]) -> Sequence[EmbeddingResult]:
        results: list[EmbeddingResult] = []
        for text in texts:
            results.append(
                EmbeddingResult(
                    vector=_pseudo_vector(text, self._dimensions),
                    embedding_model=STUB_EMBEDDING_MODEL,
                    model_revision=STUB_MODEL_REVISION,
                    dimensions=self._dimensions,
                    normalization_version=self._normalization_version,
                )
            )
        return results

    def identity(self) -> VectorAlgorithmIdentity:
        """Stub provenance identity: embedding_model=local_hash with `-stub` normalization version."""
        return VectorAlgorithmIdentity(
            embedding_model=STUB_EMBEDDING_MODEL,
            model_revision=STUB_MODEL_REVISION,
            dimensions=self._dimensions,
            normalization_version=self._normalization_version,
        )


class OpenAICompatEmbeddingGateway:
    """OpenAI-compatible `/embeddings` adapter (Design Spec §4.4, §10.6).

    Strict dimension check: returned vector dimensions must match configuration or fail
    immediately (algorithm identity binds dimensions, Design Spec §10.5); vectors are
    uniformly L2-normalized with explicit `normalization_version`; `is_stub=False`.
    """

    _RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})

    def __init__(
        self,
        *,
        embedding_model: str,
        model_revision: str,
        dimensions: int,
        normalization_version: str = "l2-v1",
        api_base: str,
        api_key: str,
        timeout_seconds: float = 60.0,
        max_retries: int = 2,
        backoff_seconds: float = 0.5,
        transport: httpx.BaseTransport | None = None,
        clock: Clock | None = None,
    ) -> None:
        if dimensions <= 0:
            raise ValidationError("dimensions must be positive")
        if not embedding_model.strip():
            raise ValidationError("embedding_model is required")
        self._embedding_model = embedding_model
        self._model_revision = model_revision
        self._dimensions = dimensions
        self._normalization_version = normalization_version
        self._max_retries = max_retries
        self._backoff_seconds = backoff_seconds
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._client = httpx.Client(
            base_url=api_base.rstrip("/"),
            headers={
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json",
            },
            timeout=httpx.Timeout(timeout_seconds),
            transport=transport,
        )

    @property
    def is_stub(self) -> bool:
        return False

    def close(self) -> None:
        self._client.close()

    def identity(self) -> VectorAlgorithmIdentity:
        return VectorAlgorithmIdentity(
            embedding_model=self._embedding_model,
            model_revision=self._model_revision,
            dimensions=self._dimensions,
            normalization_version=self._normalization_version,
        )

    def embed(self, texts: Sequence[str]) -> Sequence[EmbeddingResult]:
        if not texts:
            return []
        body = {"model": self._embedding_model, "input": list(texts)}
        resp_json = self._post_embeddings(body)
        data = resp_json.get("data")
        if not isinstance(data, list) or len(data) != len(texts):
            got = len(data) if isinstance(data, list) else None
            raise ValidationError(
                "embedding response count does not match input count",
                context={"expected": len(texts), "got": got},
            )
        results: list[EmbeddingResult] = []
        for item in data:
            vector = item.get("embedding") if isinstance(item, dict) else None
            if not isinstance(vector, list) or not all(isinstance(x, (int, float)) for x in vector):
                raise ValidationError("embedding response is missing vector field")
            if len(vector) != self._dimensions:
                # Strict dimension validation: block immediately on mismatch (Design Spec §10.5, §10.6)
                raise ValidationError(
                    "embedding vector dimension does not match configuration",
                    context={"expected": self._dimensions, "got": len(vector)},
                )
            results.append(
                EmbeddingResult(
                    vector=l2_normalize([float(x) for x in vector]),
                    embedding_model=self._embedding_model,
                    model_revision=self._model_revision,
                    dimensions=self._dimensions,
                    normalization_version=self._normalization_version,
                )
            )
        return results

    def _post_embeddings(self, body: dict[str, object]) -> dict[str, object]:
        """POST /embeddings with timeout and retries; raises CapabilityUnavailableError on failure."""
        last_error: Exception | None = None
        attempts = self._max_retries + 1
        for attempt in range(attempts):
            try:
                resp = self._client.post("/embeddings", json=body)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_error = exc
                self._sleep_before_retry(attempt, attempts)
                continue
            if resp.status_code in self._RETRYABLE_STATUS:
                last_error = CapabilityUnavailableError(
                    f"embedding service returned retryable status {resp.status_code}",
                    context={"status_code": resp.status_code},
                )
                self._sleep_before_retry(attempt, attempts)
                continue
            if resp.status_code != 200:
                raise CapabilityUnavailableError(
                    f"embedding service request failed: HTTP {resp.status_code}",
                    context={"status_code": resp.status_code},
                )
            try:
                payload = resp.json()
            except ValueError as exc:
                raise CapabilityUnavailableError(
                    "embedding service returned invalid JSON", context={"detail": str(exc)}
                ) from exc
            if not isinstance(payload, dict):
                raise ValidationError("embedding service response is not a JSON object")
            return payload
        raise CapabilityUnavailableError(
            "embedding service request failed: retries exhausted",
            context={"last_error": repr(last_error) if last_error else None},
        ) from last_error

    def _sleep_before_retry(self, attempt: int, attempts: int) -> None:
        if attempt + 1 < attempts and self._backoff_seconds > 0:
            time.sleep(self._backoff_seconds * (2**attempt))


def smoke_semantic_recall(gateway: EmbeddingGateway) -> bool:
    """Startup smoke check for semantic retrieval (INV-023 foundation, Design Spec §10.6, §17.3-7).

    Verifies on fixed samples that semantically similar (lexically distinct) text scores
    higher cosine similarity than unrelated text. Any ranking failure or exception returns
    False for capability matrix reporting (`unavailable`/`degraded`), forcing explicit
    degradation rather than silently claiming semantic recall works.
    """
    try:
        for query, similar, unrelated in SMOKE_SAMPLES:
            q, s, u = gateway.embed([query, similar, unrelated])
            if cosine_similarity(q.vector, s.vector) <= cosine_similarity(q.vector, u.vector):
                return False
        return True
    except Exception:  # Smoke check must absorb all errors and report False honestly (Design Spec §0.4)
        return False


# --------------------------------------------------------------------------- #
# Factory
# --------------------------------------------------------------------------- #
def build_embedding_gateway(models: ModelsConfig) -> EmbeddingGateway:
    """Build an embedding gateway from configuration (Design Spec §4.4, §10.6).

    - `deterministic_stub`: `local_hash`, explicit dev mode only (INV-017, ADR-012);
    - `openai_compat`: real embeddings (raises if API key missing; no silent fallback);
    - `onnx`: local ONNX model (ADR-012, cross-platform CPU); raises CAPABILITY_UNAVAILABLE if missing;
    - `auto` (default): ONNX model -> API key -> dev stub / reject in prod.
    """
    if models.embedding_adapter == "deterministic_stub":
        if models.mode == "prod":
            raise ValidationError(
                "local_hash/stub embedding adapter is forbidden in prod mode (INV-017, ADR-012)"
            )
        return DeterministicEmbeddingGateway(
            dimensions=models.embedding_dimensions,
            normalization_version=models.embedding_normalization_version,
        )
    if models.embedding_adapter == "openai_compat":
        api_key = os.environ.get(models.api_key_env, "")
        if not api_key:
            raise CapabilityUnavailableError(
                f"embedding API key missing (env var {models.api_key_env}): startup refused in prod mode; "
                "configure deterministic_stub explicitly for dev stub mode (INV-017)",
                context={"api_key_env": models.api_key_env, "mode": models.mode},
            )
        return OpenAICompatEmbeddingGateway(
            embedding_model=models.embedding_model,
            model_revision=models.embedding_revision,
            dimensions=models.embedding_dimensions,
            normalization_version=models.embedding_normalization_version,
            api_base=models.api_base or "https://api.openai.com/v1",
            api_key=api_key,
            timeout_seconds=models.timeout_seconds,
            max_retries=models.max_retries,
        )
    if models.embedding_adapter in ("onnx", "auto"):
        from agent_memory.infrastructure.adapters.onnx_embedding import (
            OnnxEmbeddingGateway,
            resolve_onnx_model_dir,
        )

        model_dir = resolve_onnx_model_dir(models.embedding_onnx_dir)
        if model_dir is not None:
            gateway = OnnxEmbeddingGateway(
                model_dir,
                embedding_model=models.embedding_onnx_model_name or model_dir.name,
                normalization_version=models.embedding_normalization_version,
            )
            return gateway
        if models.embedding_adapter == "onnx":
            raise CapabilityUnavailableError(
                "local ONNX model unavailable (directory missing): configure embedding_onnx_dir or run "
                "deploy/models/download_embedding.py",
                context={"embedding_adapter": "onnx"},
            )
        # auto: try API key next, then dev stub
        api_key = os.environ.get(models.api_key_env, "")
        if api_key:
            return OpenAICompatEmbeddingGateway(
                embedding_model=models.embedding_model,
                model_revision=models.embedding_revision,
                dimensions=models.embedding_dimensions,
                normalization_version=models.embedding_normalization_version,
                api_base=models.api_base or "https://api.openai.com/v1",
                api_key=api_key,
                timeout_seconds=models.timeout_seconds,
                max_retries=models.max_retries,
            )
        if models.mode == "prod":
            raise CapabilityUnavailableError(
                "prod mode requires a real embedding adapter (local ONNX model or API key); "
                "local_hash is restricted to explicit dev mode (ADR-012, INV-017)",
                context={"embedding_adapter": "auto", "mode": models.mode},
            )
        return DeterministicEmbeddingGateway(
            dimensions=models.embedding_dimensions,
            normalization_version=models.embedding_normalization_version,
        )
    raise ValidationError(f"unknown embedding adapter {models.embedding_adapter!r}")


__all__ = [
    "SMOKE_SAMPLES",
    "STUB_EMBEDDING_MODEL",
    "STUB_MODEL_REVISION",
    "DeterministicEmbeddingGateway",
    "OpenAICompatEmbeddingGateway",
    "build_embedding_gateway",
    "cosine_similarity",
    "l2_normalize",
    "smoke_semantic_recall",
]
