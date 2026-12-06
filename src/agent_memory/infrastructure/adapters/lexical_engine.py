"""Lexical search engine: jieba tokenization + to_tsvector('simple') + GIN + ts_rank_cd (Design Spec §10.3).

Write path (Design Spec §10.3):
1. Raw text is preserved in Segment; `normalized_text` is produced application-side by
   jieba — segmentation mode, custom dictionary, and alphanumeric/case normalization
   rules are all versioned into `tokenizer_version`;
2. `to_tsvector('simple', normalized_text)` builds the tsvector indexed via GIN.
   **Never use the `english` config**: English stemming and stopword filtering corrupt
   pre-segmented CJK tokens and can strip negation words or alter technical terms,
   directly harming contradiction and counter-evidence recall (Design Spec §10.3;
   also enforced by `LexicalAlgorithmIdentity`);
3. Query path tokenizes with the same tokenizer version + `to_tsquery('simple')`;
   mixing incompatible write and query tokenizer versions is forbidden;
4. Ranking is fixed to `ts_rank_cd` with versioned parameters in algorithm identity.
   **This path uses ts_rank, not BM25**, and is named honestly across docs, code, and UI (§10.3).

Algorithm identity is computed from actual backend configuration (Design Spec §10.5):
`lexical:gin:{tokenizer_version}:simple:rank=ts_rank_cd`.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Sequence
from pathlib import Path

import jieba

from agent_memory.domain.algorithm_identity import LexicalAlgorithmIdentity
from agent_memory.domain.errors import ValidationError
from agent_memory.domain.value_objects import normalize_text

#: Zero-width / soft-hyphen format characters stripped during normalization to avoid polluting tokens
_FORMAT_RE = re.compile(r"[\u00ad\u200b-\u200f\u2060\ufeff]")

#: Custom dictionary version: must be bumped whenever dictionary contents change (Design Spec §10.3)
DEFAULT_DICT_VERSION = "dictv1"


def normalize_for_index(text: str) -> str:
    """Unified index/query text normalization (Design Spec §10.3: versioned alphanumeric/case rules).

    Steps: NFKC (full-width -> half-width) + lowercase + whitespace collapse (via
    `domain.value_objects.normalize_text`) + strip zero-width format chars + digit
    normalization (Unicode decimal digits -> ASCII digits).
    """
    t = normalize_text(text)
    t = _FORMAT_RE.sub("", t)
    # Normalize non-ASCII Unicode decimal digits to ASCII digits (e.g., Arabic-Indic -> 0-9)
    chars: list[str] = []
    for ch in t:
        if ch.isdecimal() and not ch.isascii():
            try:
                chars.append(str(unicodedata.digit(ch)))
                continue
            except (TypeError, ValueError):
                pass
        chars.append(ch)
    return re.sub(r"\s+", " ", "".join(chars)).strip()


def to_tsvector_text(tokens: Sequence[str]) -> str:
    """Join token stream into space-separated `normalized_text`.

    Fed to `to_tsvector('simple', normalized_text)` (Design Spec §10.3-2); the `simple`
    config performs no stemming or stopword removal, preserving negation words and CJK tokens.
    """
    return " ".join(t for t in tokens if t.strip())


def build_tsquery(tokens: Sequence[str]) -> str:
    """Build a `simple` tsquery from a token stream (Design Spec §10.3-3: same tokenizer on query path).

    Each token is single-quoted with internal single quotes doubled so tsquery operators
    like `& | ! ( ) : *` are treated literally; pure punctuation/whitespace tokens are
    skipped (the `simple` dictionary strips punctuation to empty lexemes, which would cause
    `to_tsquery` to fail). Tokens are joined with ` & ` (AND).
    """
    lexemes: list[str] = []
    for tok in tokens:
        t = tok.strip()
        if not t:
            continue
        if not any(ch.isalnum() for ch in t):
            continue  # Pure punctuation token: stripped to empty lexeme by `simple` dictionary
        escaped = t.replace("'", "''")  # Escape single quotes per SQL string literal rules
        lexemes.append(f"'{escaped}'")
    return " & ".join(lexemes)


class JiebaLexicalEngine:
    """jieba lexical engine (`domain.ports.LexicalEngine`, Design Spec §4.4, §10.3).

    - `tokenizer_version = jieba-{jieba_version}-{dict_version}`, versioning custom dicts;
    - Tokenizes using jieba exact mode (`cut_all=False`);
    - Each instance owns an isolated `jieba.Tokenizer` so global state is never mutated.
    """

    def __init__(
        self,
        *,
        dict_path: Path | None = None,
        dict_version: str = DEFAULT_DICT_VERSION,
    ) -> None:
        """Optionally load a configured custom dictionary; bump `dict_version` on changes."""
        self._tokenizer = jieba.Tokenizer()
        if dict_path is not None:
            if not dict_path.is_file():
                raise ValidationError(
                    f"custom dictionary file does not exist: {dict_path}",
                    context={"dict_path": str(dict_path)},
                )
            self._tokenizer.load_userdict(str(dict_path))
        self._dict_version = dict_version
        self._tokenizer_version = f"jieba-{jieba.__version__}-{dict_version}"

    def tokenizer_version(self) -> str:
        """Return tokenizer version: jieba version + custom dictionary version (Design Spec §10.3)."""
        return self._tokenizer_version

    def normalize(self, text: str) -> str:
        """Normalize text (NFKC + lowercase + whitespace collapse + digit normalization)."""
        return normalize_for_index(text)

    def tokenize(self, text: str) -> Sequence[str]:
        """Normalize and tokenize with jieba exact mode, dropping whitespace-only tokens."""
        normalized = self.normalize(text)
        return [tok for tok in self._tokenizer.cut(normalized, cut_all=False) if tok.strip()]

    def to_tsvector_text(self, text: str) -> str:
        """Convert text -> tokens -> space-separated `normalized_text` for `to_tsvector('simple', ...)`."""
        return to_tsvector_text(self.tokenize(text))

    def build_tsquery(self, text: str) -> str:
        """Convert text -> tokens -> escaped `simple` tsquery using the write-side tokenizer version."""
        return build_tsquery(self.tokenize(text))

    def algorithm_identity(self) -> LexicalAlgorithmIdentity:
        """Compute algorithm identity from actual backend configuration (Design Spec §10.5).

        Fixed to `default_gin`: `lexical:gin:{tokenizer_version}:simple:rank=ts_rank_cd`.
        `text_config` is always `simple` — `english` is forbidden (Design Spec §10.3:
        stemming/stopwords corrupt segmented CJK tokens and may drop negation words;
        also enforced by `LexicalAlgorithmIdentity`).
        """
        return LexicalAlgorithmIdentity.default_gin(self._tokenizer_version)


__all__ = [
    "DEFAULT_DICT_VERSION",
    "JiebaLexicalEngine",
    "build_tsquery",
    "normalize_for_index",
    "to_tsvector_text",
]
