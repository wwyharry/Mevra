"""Local ONNX Cross-Encoder reranker adapter (zero API cost, CPU cross-platform).

- Jointly scores `(query, passage)` pairs over top-N hybrid recall candidates.
- Compatible with standard HuggingFace ONNX cross-encoders (e.g., `Xenova/ms-marco-MiniLM-L-6-v2`,
  `BAAI/bge-reranker-base`, `bge-reranker-v2-m3`).
- Reranking only adjusts retrieval ordering and context budgeting; it NEVER alters
  canonical belief states or source trust zones (ADR-0010).
- Model revision is derived from the ONNX file SHA-256 prefix for reproducible lineage.
"""

from __future__ import annotations

import hashlib
import math
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from agent_memory.domain.errors import CapabilityUnavailableError

DEFAULT_RERANKER_MAX_LENGTH = 512


def _file_sha256(path: Path, *, chunk: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while True:
            data = handle.read(chunk)
            if not data:
                break
            digest.update(data)
    return digest.hexdigest()


def _sigmoid(x: float) -> float:
    if x >= 0:
        z = math.exp(-x)
        return 1.0 / (1.0 + z)
    z = math.exp(x)
    return z / (1.0 + z)


@dataclass(frozen=True, slots=True)
class RerankHit:
    index: int
    score: float
    logit: float


class OnnxCrossEncoderReranker:
    """Local CPU ONNX Cross-Encoder reranker."""

    def __init__(
        self,
        model_dir: str | Path,
        *,
        model_file: str | None = None,
        tokenizer_file: str = "tokenizer.json",
        model_name: str | None = None,
        max_length: int = DEFAULT_RERANKER_MAX_LENGTH,
        batch_size: int = 32,
        intra_op_threads: int = 0,
    ) -> None:
        try:
            import numpy as np
            import onnxruntime
            from tokenizers import Tokenizer
        except ImportError as exc:
            raise CapabilityUnavailableError(
                "Local ONNX reranker dependencies missing: pip install 'agent-memory[onnx]'",
                context={"detail": str(exc)},
            ) from exc

        base = Path(model_dir)
        model_path = self._resolve_model_path(base, model_file)
        tokenizer_path = base / tokenizer_file
        for required in (model_path, tokenizer_path):
            if not required.is_file():
                raise CapabilityUnavailableError(
                    f"ONNX reranker file missing: {required}",
                    context={"hint": "Run `python deploy/models/download_reranker.py`"},
                )

        self._np = np
        self._batch_size = max(1, batch_size)
        self._model_name = model_name or base.name
        self._revision = f"onnx-sha256-{_file_sha256(model_path)[:12]}"

        self._tokenizer = Tokenizer.from_file(str(tokenizer_path))
        self._tokenizer.enable_truncation(max_length=max_length)
        pad_id = self._tokenizer.token_to_id("[PAD]")
        if pad_id is None:
            pad_id = self._tokenizer.token_to_id("<pad>") or 0
        self._tokenizer.enable_padding(pad_id=pad_id)

        options: Any = onnxruntime.SessionOptions()
        options.intra_op_num_threads = intra_op_threads
        self._session = onnxruntime.InferenceSession(
            str(model_path),
            sess_options=options,
            providers=["CPUExecutionProvider"],
        )
        self._input_names = {item.name for item in self._session.get_inputs()}

    @staticmethod
    def _resolve_model_path(base: Path, model_file: str | None) -> Path:
        if model_file:
            return base / model_file
        for candidate in ("onnx/model_quantized.onnx", "onnx/model.onnx", "model.onnx"):
            path = base / candidate
            if path.is_file():
                return path
        return base / "onnx/model_quantized.onnx"

    @property
    def identity(self) -> str:
        return f"reranker:{self._model_name}:{self._revision}"

    def score_pairs(self, query: str, passages: Sequence[str]) -> list[float]:
        """Return sigmoid relevance scores (0..1) aligned with `passages`."""
        if not passages:
            return []
        np = self._np
        logits: list[float] = []
        for start in range(0, len(passages), self._batch_size):
            batch = passages[start : start + self._batch_size]
            encoded = self._tokenizer.encode_batch([(query, str(p)) for p in batch])
            ids = np.array([e.ids for e in encoded], dtype=np.int64)
            mask = np.array([e.attention_mask for e in encoded], dtype=np.int64)
            feed: dict[str, Any] = {"input_ids": ids, "attention_mask": mask}
            if "token_type_ids" in self._input_names:
                feed["token_type_ids"] = np.array([e.type_ids for e in encoded], dtype=np.int64)
            raw_out = self._session.run(None, feed)[0]
            arr = np.asarray(raw_out, dtype=np.float32)
            if arr.ndim == 2 and arr.shape[1] == 1:
                batch_logits = arr[:, 0].tolist()
            elif arr.ndim == 2 and arr.shape[1] >= 2:
                batch_logits = arr[:, -1].tolist()
            else:
                batch_logits = arr.reshape(-1).tolist()
            logits.extend(float(v) for v in batch_logits)
        return [_sigmoid(v) for v in logits]

    def rerank(
        self, query: str, passages: Sequence[str], *, top_n: int | None = None
    ) -> list[RerankHit]:
        """Return passages ordered by descending relevance score (stable on ties)."""
        if not passages:
            return []
        scores = self.score_pairs(query, passages)
        hits = [
            RerankHit(index=i, score=s, logit=math.log(max(s, 1e-7) / max(1.0 - s, 1e-7)))
            for i, s in enumerate(scores)
        ]
        hits.sort(key=lambda h: (-h.score, h.index))
        return hits[:top_n] if top_n is not None else hits


__all__ = ["DEFAULT_RERANKER_MAX_LENGTH", "OnnxCrossEncoderReranker", "RerankHit"]
