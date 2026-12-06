"""Algorithm identity (Design Spec §10.5, ADR-014).

Mandatory format:

    lexical:{backend}:{tokenizer_version}:{text_config}:rank={ts_rank_cd|bm25}[:k1={k1}:b={b}]
    vector:{embedding_model}:{model_revision}:{dimensions}:{normalization_version}

- The identity string is **computed dynamically** from the actual backend configuration and must never be
  hardcoded;
- Any change to backend, text config, k1/b, tokenization rules, or ranking function requires a new
  `projection_version` and blue-green rebuild; hot-swapping within the same version is forbidden;
- Startup and cutover validate that the live backend matches the identity, raising
  `ALGORITHM_IDENTITY_MISMATCH` and blocking otherwise.
"""

from __future__ import annotations

from dataclasses import dataclass

from agent_memory.domain.errors import AlgorithmIdentityMismatchError, ValidationError


@dataclass(frozen=True, slots=True)
class LexicalAlgorithmIdentity:
    """Lexical retrieval algorithm identity. backend in {gin, bm25}; rank in {ts_rank_cd, bm25}."""

    backend: str  # "gin" | "bm25"
    tokenizer_version: str
    text_config: str  # Default "simple" ("english" is forbidden; see Design Spec §10.3)
    rank: str  # "ts_rank_cd" | "bm25"
    k1: float | None = None
    b: float | None = None

    def __post_init__(self) -> None:
        if self.backend not in ("gin", "bm25"):
            raise ValidationError(f"unknown lexical backend {self.backend!r}")
        if self.rank not in ("ts_rank_cd", "bm25"):
            raise ValidationError(f"unknown lexical rank {self.rank!r}")
        if self.rank == "bm25" and (self.k1 is None or self.b is None):
            raise ValidationError("bm25 rank requires k1 and b")
        if self.rank == "ts_rank_cd" and self.text_config == "english":
            raise ValidationError(
                "text_config 'english' is forbidden (breaks tokenized CJK, see 10.3)"
            )

    def render(self) -> str:
        base = f"lexical:{self.backend}:{self.tokenizer_version}:{self.text_config}:rank={self.rank}"
        if self.rank == "bm25":
            base += f":k1={self.k1}:b={self.b}"
        return base

    @classmethod
    def default_gin(cls, tokenizer_version: str) -> LexicalAlgorithmIdentity:
        return cls(
            backend="gin",
            tokenizer_version=tokenizer_version,
            text_config="simple",
            rank="ts_rank_cd",
        )


@dataclass(frozen=True, slots=True)
class VectorAlgorithmIdentity:
    """Vector algorithm identity. `embedding_model + model_revision + dimensions + normalization_version`
    forms a non-reusable identity; changing any component requires creating a new projection version."""

    embedding_model: str
    model_revision: str
    dimensions: int
    normalization_version: str

    def __post_init__(self) -> None:
        if self.dimensions <= 0:
            raise ValidationError("dimensions must be positive")
        if not self.embedding_model or not self.model_revision:
            raise ValidationError("embedding_model and model_revision are required")

    def render(self) -> str:
        return (
            f"vector:{self.embedding_model}:{self.model_revision}"
            f":{self.dimensions}:{self.normalization_version}"
        )


def assert_identity_match(expected: str, actual: str) -> None:
    """Startup/cutover check: raise and block when the actual backend diverges from expected identity
    (INV-018).
    """
    if expected != actual:
        raise AlgorithmIdentityMismatchError(
            "projection algorithm identity mismatch",
            context={"expected": expected, "actual": actual},
        )
