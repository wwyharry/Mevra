"""Local OpenAI-compatible model stub (for testing the public AML answer / judge pipeline).

Purpose: Allows running the public AML evaluation workflow (answer generation + binary judging)
end-to-end locally without an external LLM API. **This stub is a deterministic heuristic, not an
LLM**:
- answer: selects the most relevant memory snippets by lexical overlap with the question.
- judge: applies deterministic containment checks following the inclusion + non-contradiction
  spirit of the AML judge prompt.

Scores produced with this stub are for **pipeline validation and retrieval diagnostics only**, not
official AML leaderboard comparisons (which use real LLMs for answering and judging). No runner
changes are required when pointing to a real OpenAI-compatible endpoint.

Start:

    python deploy/eval/local_llm_stub.py            # 127.0.0.1:8799
    curl http://127.0.0.1:8799/v1/models
"""

from __future__ import annotations

import json
import os
import re
import unicodedata

from fastapi import FastAPI, Request

app = FastAPI(title="Local LLM Stub (AML eval)")

MODEL_ID = os.environ.get("LOCAL_STUB_MODEL", "local-stub")

_JUDGE_MARKERS = ("label an answer", "CORRECT", "WRONG")

_DATE_RE = re.compile(
    r"\b(?:19|20)\d{2}\b|\b(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\b",
    re.IGNORECASE,
)
_NUM_RE = re.compile(r"\b\d+(?:\.\d+)?\b")


def _norm(text: str) -> str:
    text = unicodedata.normalize("NFKC", text or "").lower()
    text = re.sub(r"[‘’“”]", "'", text)
    text = re.sub(r"[^\w" "\u4e00-\u9fff" r"']+", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def _tokens(text: str) -> list[str]:
    return re.findall(r"[a-z0-9]+|[" "\u4e00-\u9fff" r"]", _norm(text))


def _section(prompt: str, label: str) -> str:
    """Extract the content after `label:` up to the next section header in the prompt."""
    pattern = (
        re.escape(label)
        + r":\s*(.*?)(?=\n\s*(?:Question|Gold answer|Generated answer|First, provide|"
        r"Just return|```|Answer with)|\Z)"
    )
    match = re.search(pattern, prompt, re.IGNORECASE | re.DOTALL)
    return match.group(1).strip() if match else ""


def _overlap(question_tokens: set[str], text: str) -> float:
    tokens = _tokens(text)
    if not tokens:
        return 0.0
    hit = sum(1 for tok in tokens if tok in question_tokens)
    return hit / (len(tokens) ** 0.5)


# --------------------------------------------------------------------------- #
# Judge (AML judge prompt: Inclusion + Non-contradiction)
# --------------------------------------------------------------------------- #
def _item_covered(item: str, generated: str) -> bool:
    norm_item = _norm(item)
    norm_gen = _norm(generated)
    if not norm_item:
        return True
    if norm_item in norm_gen:
        return True
    item_tokens = [t for t in _tokens(item) if len(t) > 1 or t.isdigit()]
    if not item_tokens:
        return True
    gen_tokens = set(_tokens(generated))
    return all(tok in gen_tokens for tok in item_tokens)


_ABSTAIN_GOLD = re.compile(
    r"^you (?:did not|didn't) mention|not mentioned|no information", re.IGNORECASE
)
_ABSTAIN_GEN = re.compile(
    r"not mention|didn't mention|did not mention|no information|unanswerable|"
    r"unknown|cannot|can't|not provided|insufficient",
    re.IGNORECASE,
)


def judge_answer(prompt: str) -> str:
    gold = _section(prompt, "Gold answer")
    generated = _section(prompt, "Generated answer")
    if not gold:
        return json.dumps({"label": "WRONG"})
    # Abstention items: when the gold answer says "not mentioned", treat an explicit
    # abstention in the generated answer as correct (aligned with the inclusion +
    # non-contradiction semantics of the official LLM judge).
    if _ABSTAIN_GOLD.search(gold):
        correct = bool(_ABSTAIN_GEN.search(generated))
        return json.dumps({"label": "CORRECT" if correct else "WRONG"})
    items = [part for part in re.split(r"[,;]|\band\b|/|" "\u3001", gold) if part.strip()]
    correct = all(_item_covered(item, generated) for item in items) and bool(items)
    return json.dumps({"label": "CORRECT" if correct else "WRONG"})


# --------------------------------------------------------------------------- #
# Answer (extract from memories by relevance to the question)
# --------------------------------------------------------------------------- #
def _memory_lines(prompt: str) -> list[str]:
    block = ""
    match = re.search(r"<memories>(.*?)</memories>", prompt, re.DOTALL)
    if match:
        block = match.group(1)
    lines: list[str] = []
    for raw in block.splitlines():
        line = raw.strip()
        if not line or line.startswith("Memories for user"):
            continue
        lines.append(line)
    return lines


_STOP = frozenset(
    "a an the i my me you your we our it its of to in on at for with and or but is are was "
    "were be been being do does did have has had what which who whom whose when where why how "
    "can could should would will shall may might must this that these those there here".split()
)
_MONTHS = (
    "january|february|march|april|may|june|july|august|september|october|november|december"
)
_DATE_CAPTURE = re.compile(
    rf"\b(?:\d{{1,2}}\s+(?:{_MONTHS})\s+\d{{4}}|(?:{_MONTHS})\s+\d{{1,2}},?\s+\d{{4}}|"
    rf"\d{{4}}-\d{{2}}-\d{{2}}|\d{{1,2}}/\d{{1,2}}/\d{{2,4}})\b",
    re.IGNORECASE,
)
_NAME_CAPTURE = re.compile(
    r"\b(?:named|called|name is|it's|it is)\s+([A-Z][A-Za-z'’-]+(?:\s+[A-Z][A-Za-z'’-]+){0,2})"
)
_DEGREE_CAPTURE = re.compile(
    r"\b(?:degree|major)\s+in\s+([A-Za-z][A-Za-z &-]{2,60})", re.IGNORECASE
)


def _content_words(text: str) -> list[str]:
    return [w for w in _tokens(text) if len(w) > 2 and w not in _STOP]


def _candidate_sentences(lines: list[str]) -> list[tuple[str, str]]:
    """Return `(role, sentence)` candidates while preserving user/assistant role cues."""
    out: list[tuple[str, str]] = []
    for line in lines:
        role_match = re.match(
            r"^(?:\[[^\]]*\]\s*)?(user|assistant|system)\s*:\s*", line, re.IGNORECASE
        )
        role = (role_match.group(1).lower() if role_match else "")
        body = line[role_match.end() :] if role_match else line
        for sentence in re.split(r"(?<=[.!?])\s+", body):
            sentence = sentence.strip()
            if sentence:
                out.append((role, sentence))
    return out


def answer(prompt: str) -> str:
    match = re.search(r"Question:\s*(.+?)\s*\n(?:Answer with|Answer:)", prompt, re.DOTALL)
    question = match.group(1).strip() if match else ""
    words = set(_content_words(question))
    lines = _memory_lines(prompt)
    if not lines or not words:
        return "unanswerable"
    candidates = _candidate_sentences(lines)

    def score(item: tuple[str, str]) -> float:
        role, sentence = item
        sentence_tokens = _tokens(sentence)
        hit = sum(1 for tok in sentence_tokens if tok in words)
        base = hit / (len(sentence_tokens) ** 0.5) if sentence_tokens else 0.0
        if role == "user" and re.search(r"\b(i|my|me)\b", question, re.IGNORECASE):
            base += 0.5
        if re.search(r"\b(when|what date|what day|which month|what year)\b", question, re.I):
            if _DATE_CAPTURE.search(sentence):
                base += 1.5
        if re.search(r"\bhow (many|much|long|often)\b", question, re.I):
            if _NUM_RE.search(sentence):
                base += 1.0
        return base

    # Knowledge-update questions: prioritize evidence from the latest session
    # (memory lines are prefixed with `[date]`).
    if re.search(r"\b(current|currently|now|latest|most recent|still|new)\b", question, re.I):
        dated: list[tuple[str, tuple[str, str]]] = []
        for line in lines:
            date_match = re.match(r"^\[(\d{4}/\d{2}/\d{2})", line)
            if not date_match:
                continue
            for role, sentence in _candidate_sentences([line]):
                dated.append((date_match.group(1), (role, sentence)))
        if dated:
            latest = max(d for d, _ in dated)
            candidates = [c for d, c in dated if d == latest] + [
                c for d, c in dated if d != latest
            ]

    ranked = sorted(candidates, key=score, reverse=True)
    best_score = score(ranked[0]) if ranked else 0.0
    if best_score <= 0.05:
        return "unanswerable"

    joined = " ".join(sentence for _, sentence in ranked[:8])
    # Structured extraction for common question patterns
    if re.search(r"\bdegree|major|graduate\b", question, re.I):
        found = _DEGREE_CAPTURE.search(joined)
        if found:
            return found.group(1).strip()
    if re.search(r"\b(when|what date|what day|which month|what year)\b", question, re.I):
        found = _DATE_CAPTURE.search(joined)
        if found:
            return found.group(0)
    if re.search(r"\bname\b", question, re.I):
        found = _NAME_CAPTURE.search(joined)
        if found:
            return found.group(1)
    if re.search(r"\bhow many\b", question, re.I):
        for sentence in (s for _, s in ranked[:5]):
            nums = re.findall(r"\b\d+(?:\.\d+)?\b", sentence)
            if nums:
                return nums[0]
    # Fallback: pick the highest-overlap short clause (preferring user turns), capped at 30 words
    for _, sentence in ranked[:5]:
        clause = re.split(r"[,;:()]", sentence)[0].strip()
        if not clause:
            continue
        clause_words = clause.split()
        if len(clause_words) <= 30:
            return clause
    return " ".join(ranked[0][1].split()[:30])


# --------------------------------------------------------------------------- #
# OpenAI-compatible endpoints
# --------------------------------------------------------------------------- #
def _complete(body: dict) -> dict:
    messages = body.get("messages") or []
    prompt = "\n".join(str(m.get("content", "")) for m in messages)
    if any(marker in prompt for marker in _JUDGE_MARKERS) and "Gold answer:" in prompt:
        content = judge_answer(prompt)
    else:
        content = answer(prompt)
    prompt_tokens = max(1, len(prompt) // 4)
    completion_tokens = max(1, len(content) // 4)
    return {
        "id": "chatcmpl-local-stub",
        "object": "chat.completion",
        "model": body.get("model") or MODEL_ID,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": content},
                "finish_reason": "stop",
            }
        ],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
        },
    }


@app.get("/v1/models")
def models() -> dict:
    return {"object": "list", "data": [{"id": MODEL_ID, "object": "model"}]}


@app.post("/v1/chat/completions")
async def chat_completions(request: Request) -> dict:
    body = await request.json()
    return _complete(body)


def main() -> None:
    import uvicorn

    host = os.environ.get("LOCAL_STUB_HOST", "127.0.0.1")
    port = int(os.environ.get("LOCAL_STUB_PORT", "8799"))
    uvicorn.run(app, host=host, port=port, log_level="warning")


if __name__ == "__main__":
    main()
