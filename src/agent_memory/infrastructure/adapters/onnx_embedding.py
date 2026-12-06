"""Local ONNX embedding adapter (ADR-012: default real-vector path, cross-platform CPU).

- Loads model and tokenizer locally (`onnxruntime` CPUExecutionProvider + `tokenizers`);
- Uses mean-pooling + L2 normalization; default model revision is the first 12 hex chars
  of the model file SHA-256 so repeated deployments of the same file share an algorithm
  identity (Design Spec §10.5/§10.6) while replacing the file triggers a new projection version;
- Requires `pip install "agent-memory[onnx]"`; raises CAPABILITY_UNAVAILABLE explicitly
  when dependencies or files are missing, never silently degrading (Design Spec §0.4).

Recommended model: compact BGE ONNX-quantized model (e.g., `bge-small-zh-v1.5`, 512 dims).
Expected directory layout:

    <model_dir>/
      config.json
      tokenizer.json
      onnx/model_quantized.onnx
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from agent_memory.domain.algorithm_identity import VectorAlgorithmIdentity
from agent_memory.domain.errors import CapabilityUnavailableError
from agent_memory.domain.ports import EmbeddingResult

#: Default model name (recorded as `embedding_model` in algorithm identity)
DEFAULT_ONNX_MODEL_NAME = "bge-small-zh-v1.5"

#: Default normalization version
DEFAULT_ONNX_NORMALIZATION = "l2-v1"

#: Default maximum sequence length
DEFAULT_ONNX_MAX_LENGTH = 512


def _file_sha256(path: Path, *, chunk: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while True:
            data = handle.read(chunk)
            if not data:
                break
            digest.update(data)
    return digest.hexdigest()


class OnnxEmbeddingGateway:
    """Local ONNX embedding gateway (`ports.EmbeddingGateway`)."""

    def __init__(
        self,
        model_dir: str | Path,
        *,
        model_file: str = "onnx/model_quantized.onnx",
        tokenizer_file: str = "tokenizer.json",
        config_file: str = "config.json",
        embedding_model: str = DEFAULT_ONNX_MODEL_NAME,
        model_revision: str | None = None,
        normalization_version: str = DEFAULT_ONNX_NORMALIZATION,
        max_length: int = DEFAULT_ONNX_MAX_LENGTH,
        intra_op_threads: int = 0,
    ) -> None:
        try:
            import numpy as np
            import onnxruntime
            from tokenizers import Tokenizer
        except ImportError as exc:  # Missing optional deps -> explicit unavailable (Design Spec §0.4)
            raise CapabilityUnavailableError(
                "local ONNX embedding dependencies missing: pip install 'agent-memory[onnx]'",
                context={"detail": str(exc)},
            ) from exc

        base = Path(model_dir)
        model_path = base / model_file
        tokenizer_path = base / tokenizer_file
        config_path = base / config_file
        for required in (model_path, tokenizer_path, config_path):
            if not required.is_file():
                raise CapabilityUnavailableError(
                    f"ONNX model file missing: {required}",
                    context={
                        "hint": "Download the BGE ONNX model into embedding_onnx_dir per ADR-012, "
                        "or run deploy/models/download_embedding.py"
                    },
                )

        self._np = np
        with open(config_path, encoding="utf-8") as handle:
            model_config = json.load(handle)
        self._dimensions = int(model_config.get("hidden_size") or model_config.get("dim") or 0)
        if self._dimensions <= 0:
            raise CapabilityUnavailableError("ONNX config.json is missing hidden_size/dim")

        self._tokenizer = Tokenizer.from_file(str(tokenizer_path))
        self._tokenizer.enable_truncation(max_length=max_length)
        self._tokenizer.enable_padding(pad_id=0, pad_token="[PAD]")

        options: Any = onnxruntime.SessionOptions()
        options.intra_op_num_threads = intra_op_threads
        self._session = onnxruntime.InferenceSession(
            str(model_path),
            sess_options=options,
            providers=["CPUExecutionProvider"],
        )
        self._input_names = {item.name for item in self._session.get_inputs()}

        self._model_name = embedding_model
        self._revision = model_revision or f"onnx-sha256-{_file_sha256(model_path)[:12]}"
        self._normalization = normalization_version

    # ------------------------------------------------------------------ #
    # ports.EmbeddingGateway
    # ------------------------------------------------------------------ #
    @property
    def is_stub(self) -> bool:
        return False

    def identity(self) -> VectorAlgorithmIdentity:
        return VectorAlgorithmIdentity(
            embedding_model=self._model_name,
            model_revision=self._revision,
            dimensions=self._dimensions,
            normalization_version=self._normalization,
        )

    def embed(self, texts: Sequence[str]) -> Sequence[EmbeddingResult]:
        if not texts:
            return []
        np = self._np
        encodings = self._tokenizer.encode_batch(list(texts))
        input_ids = np.array([enc.ids for enc in encodings], dtype=np.int64)
        attention_mask = np.array([enc.attention_mask for enc in encodings], dtype=np.int64)
        feeds: dict[str, Any] = {
            "input_ids": input_ids,
            "attention_mask": attention_mask,
        }
        if "token_type_ids" in self._input_names:
            feeds["token_type_ids"] = np.zeros_like(input_ids)
        outputs = self._session.run(None, feeds)
        hidden = outputs[0]  # (batch, seq, dim)
        mask = attention_mask[..., None].astype("float32")
        summed = (hidden * mask).sum(axis=1)
        counts = np.clip(mask.sum(axis=1), 1e-9, None)
        mean = summed / counts
        norms = np.linalg.norm(mean, axis=1, keepdims=True)
        norms[norms == 0] = 1.0
        vectors = mean / norms
        return [
            EmbeddingResult(
                vector=tuple(float(x) for x in row),
                embedding_model=self._model_name,
                model_revision=self._revision,
                dimensions=self._dimensions,
                normalization_version=self._normalization,
            )
            for row in vectors
        ]


def resolve_onnx_model_dir(configured: str | None) -> Path | None:
    """Resolve ONNX model directory: config -> env var -> repo default (returns only if existing)."""
    import os

    if configured:
        candidate = Path(configured).expanduser()
        return candidate if candidate.is_dir() else None
    env = os.environ.get("AGENT_MEMORY_ONNX_MODEL_DIR")
    if env:
        candidate = Path(env).expanduser()
        return candidate if candidate.is_dir() else None
    # Default source-repo location: <repo>/models/bge-small-zh-v1.5
    repo_guess = Path(__file__).resolve().parents[4] / "models" / DEFAULT_ONNX_MODEL_NAME
    return repo_guess if repo_guess.is_dir() else None


__all__ = [
    "DEFAULT_ONNX_MAX_LENGTH",
    "DEFAULT_ONNX_MODEL_NAME",
    "DEFAULT_ONNX_NORMALIZATION",
    "OnnxEmbeddingGateway",
    "resolve_onnx_model_dir",
]
