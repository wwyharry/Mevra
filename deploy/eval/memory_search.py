"""Retrieval and evaluation utilities targeting verified recall/judging gaps.

Three shared components used by `aml_runner.py` and `locomo_runner.py`:

1. `decompose_question`: query decomposition for multi-hop/multi-session questions
   (multi-hop dia recall was 0.727 vs 0.93+ on other categories, confirming a real recall gap).
2. `abstention_gate`: entity-presence gate that triggers explicit abstention when key entities
   from the question are completely absent from retrieved memories (preventing forced guessing on
   adversarial items where dia recall is 0.938 but accuracy was 7.1%).
3. `parse_judge_label`: separates unparsed judge outputs instead of silently defaulting to WRONG,
   which otherwise systematically depresses scores.

Note: These are **general-purpose heuristics** (no question-type special-casing) whose gains can be
measured offline.
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass

# --------------------------------------------------------------------------- #
# Query decomposition
# --------------------------------------------------------------------------- #
_SPLIT_RE = re.compile(
    r"\s+(?:and also|and then|and|also|both|as well as|versus|vs\.?|what about)\s+",
    re.IGNORECASE,
)
_QUOTED_RE = re.compile(r"[\"']([^\"']{3,80})[\"']")
_QUESTION_MARK_RE = re.compile(r"\?")

_STOP_TERMS = frozenset(
    "a an the i my me you your we our it its of to in on at for with and or but is are was "
    "were be been being do does did have has had what which who whom whose when where why how "
    "can could should would will shall may might must this that these those there here "
    "something anything someone anyone somewhere anywhere everything everyone "
    "name named information thing things stuff kind type".split()
)


def decompose_question(question: str, *, max_subqueries: int = 4) -> list[str]:
    """Split a compound question into standalone subqueries (including the original question).

    Handles coordinating conjunctions (and/also/both/versus/what about), multiple question marks,
    and quoted phrases. Returns at most `max_subqueries` non-empty subqueries in stable order
    (original question first).
    """
    question = (question or "").strip()
    if not question:
        return []
    parts: list[str] = [question]
    # Quoted phrases act as standalone retrieval anchors (proper nouns / titles)
    for quoted in _QUOTED_RE.findall(question):
        if quoted not in parts:
            parts.append(quoted)
    # Coordinating conjunction split
    for fragment in _SPLIT_RE.split(question):
        fragment = fragment.strip(" ,.;?")
        if len(fragment) < 4 or fragment in parts:
            continue
        if len(fragment.split()) < 2:
            continue
        parts.append(fragment)
    # Multi-question split
    for fragment in _QUESTION_MARK_RE.split(question):
        fragment = fragment.strip(" ,.;")
        if len(fragment) >= 12 and fragment not in parts and fragment != question:
            parts.append(fragment)
    # Deduplicate and cap count while preserving order
    seen: set[str] = set()
    out: list[str] = []
    for part in parts:
        key = part.lower().strip(" ?")
        if key in seen:
            continue
        seen.add(key)
        out.append(part)
    return out[:max_subqueries]


# --------------------------------------------------------------------------- #
# Entity-presence gate
# --------------------------------------------------------------------------- #
def _norm(text: str) -> str:
    text = unicodedata.normalize("NFKC", text or "").lower()
    text = re.sub(r"[^a-z0-9" "\u4e00-\u9fff" r"' ]+", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def key_terms(question: str) -> list[str]:
    """Extract key entities/anchors from a question: quoted phrases, proper nouns, content terms.

    Retains only discriminative terms that point to specific memory content, filtering out
    interrogatives and generic words.
    """
    terms: list[str] = []
    for quoted in _QUOTED_RE.findall(question):
        terms.append(quoted)
    # Capitalized proper nouns (excluding sentence-initial tokens)
    for match in re.finditer(r"\b[A-Z][A-Za-z'’-]{2,}\b", question):
        word = match.group(0)
        if match.start() > 0 and word not in terms:
            terms.append(word)
    # Non-generic content words (length >= 4, excluding stop/interrogative words)
    for word in re.findall(r"[a-zA-Z" "\u4e00-\u9fff" r"]{4,}", question):
        low = word.lower()
        if low in _STOP_TERMS or low in ("about", "there", "their", "would", "could", "should"):
            continue
        if word not in terms and word.lower() not in {t.lower() for t in terms}:
            terms.append(word)
    return terms


@dataclass(frozen=True, slots=True)
class GateResult:
    should_abstain: bool
    missing_terms: tuple[str, ...]


def abstention_gate(question: str, memories_text: str) -> GateResult:
    """Signal abstention when key entities in the question are absent from retrieved memories.

    Rule: requires at least one key entity; abstains if all key entities are missing (or if the
    most discriminative content noun / quoted phrase is missing). Partial entity overlap is
    permitted so multi-hop questions are not over-filtered.
    """
    terms = key_terms(question)
    if not terms:
        return GateResult(should_abstain=False, missing_terms=())
    memory_norm = _norm(memories_text)
    missing = tuple(term for term in terms if _norm(term) not in memory_norm)
    if not missing:
        return GateResult(should_abstain=False, missing_terms=())
    # Rule A: all key entities are missing -> abstain
    all_missing = len(missing) == len(terms)
    # Rule B: the longest content noun (>= 5 chars, highest specificity) is missing -> abstain.
    # Example: "hamster", "films" in "vintage films", or "Korea" -- if the discriminative noun is
    # absent from memory, the target subject does not exist (multi-hop questions still pass under
    # Rule A without over-abstaining).
    # Rule B inspects non-proper-noun content words only (a missing subject name does not imply the
    # queried fact is absent; e.g., "What did Caroline research?" where "adoption" is present).
    content_nouns = [
        t for t in terms if len(t) >= 5 and t[:1].islower() and not t.isupper()
    ]
    longest = max(content_nouns, key=len) if content_nouns else None
    longest_missing = longest is not None and longest in missing
    # Missing quoted phrases are also a strong signal (proper titles/names)
    quoted_missing = any(
        _QUOTED_RE.search(question) and term in missing and _QUOTED_RE.findall(question)
        for term in terms if _QUOTED_RE.search(question) and term in _QUOTED_RE.findall(question)
    )
    should_abstain = all_missing or longest_missing or bool(quoted_missing)
    return GateResult(should_abstain=should_abstain, missing_terms=missing)


# --------------------------------------------------------------------------- #
# Judge label parsing helper
# --------------------------------------------------------------------------- #
def parse_judge_label(response: str) -> tuple[str | None, bool]:
    """Parse a judge label; return `(label, parsed)`. Sets `parsed=False` on failure instead of
    silently defaulting to WRONG."""
    match = re.search(r"\{[^{}]*\}", response or "", re.DOTALL)
    if match:
        try:
            import json

            payload = json.loads(match.group(0))
            label = str(payload.get("label", "")).upper()
            if label in {"CORRECT", "WRONG"}:
                return label, True
        except Exception:  # noqa: BLE001 - fall through to relaxed matching
            pass
    match = re.search(r"\b(CORRECT|WRONG)\b", response or "", re.IGNORECASE)
    if match:
        return match.group(1).upper(), True
    return None, False


__all__ = [
    "GateResult",
    "abstention_gate",
    "decompose_question",
    "key_terms",
    "parse_judge_label",
]
