#!/usr/bin/env python3
"""Session-level structured memory extractor (prepares atomic claims, absolute dates, and summaries
for LoCoMo / LongMemEval evaluation).

Calls an OpenAI-compatible endpoint (e.g., DeepSeek-Flash) concurrently per session (not per turn)
to extract:
  - `summary`: a 2-3 sentence factual summary;
  - `claims`: atomic factual claims with speaker, **absolute ISO dates resolved from the session
    date**, entities, and source turn indices.

Results are written to a resumable JSONL cache (extract once, reuse indefinitely):
    set -a; . ~/.config/agent-memory/deepseek.env; set +a
    python deploy/eval/structured_extract.py \
        --dataset data/eval/locomo/locomo10.json \
        --base-url https://api.deepseek.com/v1 \
        --model deepseek-flash \
        --api-key-env DEEPSEEK_API_KEY \
        --output data/eval/runs/locomo_claims_deepseek_flash.jsonl
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import time
from pathlib import Path
from typing import Any

import httpx

_EXTRACT_SYSTEM = """You are a precise factual memory extractor for long-term conversational memory.
Extract ONLY facts directly supported by the conversation turns below. Never invent facts.
CRITICAL RULES:
1. Resolve ALL relative dates ("yesterday", "last week", "two days ago", "next month") into explicit absolute dates or months using the provided Session Date, keeping the original wording in parentheses if helpful (e.g., "On 2023-05-07 (yesterday), Caroline attended...").
2. Keep specific names, places, hobbies, jobs, relationships, books, events, counts, and preferences verbatim.
3. Output a single valid JSON object with keys:
   - "summary": concise 2-3 sentence factual summary of the session.
   - "claims": list of objects, each with:
       {"speaker": "<name>", "date": "<resolved YYYY-MM-DD or session date>", "text": "<standalone atomic fact>", "entities": ["..."], "turn_indices": [0]}
4. Return empty "claims": [] if no durable facts exist."""


def _sessions_of(conv: dict[str, Any]) -> list[tuple[str, str, list[dict[str, Any]]]]:
    items: list[tuple[int, str, str, list[dict[str, Any]]]] = []
    for key, value in conv.items():
        match = re.fullmatch(r"session_(\d+)", key)
        if not match or not isinstance(value, list):
            continue
        num = int(match.group(1))
        items.append((num, f"D{num}", str(conv.get(f"session_{num}_date_time") or ""), value))
    items.sort(key=lambda x: x[0])
    return [(sid, dt, turns) for _, sid, dt, turns in items]


def _render_session_prompt(sample_id: str, session_id: str, session_date: str, turns: list[dict[str, Any]]) -> str:
    lines = [
        f"Conversation: {sample_id}",
        f"Session: {session_id}",
        f"Session Date: {session_date}",
        "Dialogue turns:",
    ]
    for idx, turn in enumerate(turns):
        if isinstance(turn, dict):
            lines.append(f"[{idx}] {turn.get('speaker', 'speaker')}: {turn.get('text', '')}")
    return "\n".join(lines)


async def _extract_one(
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    *,
    base_url: str,
    model: str,
    api_key: str,
    sample_id: str,
    session_id: str,
    session_date: str,
    turns: list[dict[str, Any]],
) -> dict[str, Any]:
    prompt = _render_session_prompt(sample_id, session_id, session_date, turns)
    async with sem:
        for attempt in range(4):
            try:
                resp = await client.post(
                    base_url.rstrip("/") + "/chat/completions",
                    headers={"Authorization": f"Bearer {api_key}"},
                    json={
                        "model": model,
                        "messages": [
                            {"role": "system", "content": _EXTRACT_SYSTEM},
                            {"role": "user", "content": prompt},
                        ],
                        "response_format": {"type": "json_object"},
                        "temperature": 0,
                        "max_tokens": 4096,
                    },
                    timeout=120,
                )
                resp.raise_for_status()
                data = resp.json()
                content = str((data["choices"][0].get("message") or {}).get("content") or "").strip()
                parsed = json.loads(content)
                claims = []
                for c in parsed.get("claims") or []:
                    if isinstance(c, dict) and str(c.get("text") or "").strip():
                        claims.append(
                            {
                                "sample_id": sample_id,
                                "session_id": session_id,
                                "speaker": str(c.get("speaker") or ""),
                                "date": str(c.get("date") or session_date),
                                "text": str(c["text"]).strip(),
                                "entities": [str(e) for e in (c.get("entities") or []) if e],
                                "turn_indices": [int(i) for i in (c.get("turn_indices") or []) if isinstance(i, int)],
                            }
                        )
                return {
                    "key": f"{sample_id}::{session_id}",
                    "sample_id": sample_id,
                    "session_id": session_id,
                    "session_date": session_date,
                    "summary": str(parsed.get("summary") or "").strip(),
                    "claims": claims,
                    "usage": data.get("usage") or {},
                }
            except Exception as exc:  # noqa: BLE001
                if attempt == 3:
                    return {
                        "key": f"{sample_id}::{session_id}",
                        "sample_id": sample_id,
                        "session_id": session_id,
                        "session_date": session_date,
                        "summary": "",
                        "claims": [],
                        "error": str(exc),
                    }
                await asyncio.sleep(2.0 * (attempt + 1))
    return {"key": f"{sample_id}::{session_id}", "sample_id": sample_id, "session_id": session_id, "claims": []}


async def run_extract(args: argparse.Namespace) -> int:
    records = json.loads(Path(args.dataset).read_text(encoding="utf-8"))
    if args.conversations:
        records = records[: args.conversations]

    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    done_keys: set[str] = set()
    if out_path.is_file():
        for line in out_path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                row = json.loads(line)
                if not row.get("error"):
                    done_keys.add(str(row.get("key") or ""))

    tasks_meta: list[tuple[str, str, str, list[dict[str, Any]]]] = []
    for record in records:
        sample_id = str(record.get("sample_id"))
        for sid, dt, turns in _sessions_of(record["conversation"]):
            if f"{sample_id}::{sid}" not in done_keys:
                tasks_meta.append((sample_id, sid, dt, turns))

    print(
        f"Sessions to extract: {len(tasks_meta)} (skipped {len(done_keys)} cached)",
        flush=True,
    )
    if not tasks_meta:
        return 0

    started = time.monotonic()
    sem = asyncio.Semaphore(max(1, args.concurrency))
    limits = httpx.Limits(max_connections=max(4, args.concurrency), max_keepalive_connections=args.concurrency)
    async with httpx.AsyncClient(limits=limits) as client:
        results = await asyncio.gather(
            *(
                _extract_one(
                    client,
                    sem,
                    base_url=args.base_url,
                    model=args.model,
                    api_key=args.api_key,
                    sample_id=sid_sample,
                    session_id=sid,
                    session_date=dt,
                    turns=turns,
                )
                for sid_sample, sid, dt, turns in tasks_meta
            )
        )

    total_claims = 0
    errors = 0
    prompt_tokens = 0
    completion_tokens = 0
    with open(out_path, "a", encoding="utf-8") as handle:
        for row in results:
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")
            total_claims += len(row.get("claims") or [])
            if row.get("error"):
                errors += 1
            usage = row.get("usage") or {}
            prompt_tokens += int(usage.get("prompt_tokens") or 0)
            completion_tokens += int(usage.get("completion_tokens") or 0)

    elapsed = time.monotonic() - started
    print(
        f"Extraction complete: {len(results)} sessions, +{total_claims} atomic claims, "
        f"{errors} errors, tokens={prompt_tokens}+{completion_tokens}, "
        f"elapsed={elapsed:.1f}s -> {out_path}"
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Session-level structured claim extractor for LoCoMo")
    parser.add_argument("--dataset", default="data/eval/locomo/locomo10.json")
    parser.add_argument("--conversations", type=int, default=0)
    parser.add_argument("--base-url", default="https://api.deepseek.com/v1")
    parser.add_argument("--model", default="deepseek-flash")
    parser.add_argument("--api-key", default="")
    parser.add_argument("--api-key-env", default="DEEPSEEK_API_KEY")
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--output", default="data/eval/runs/locomo_claims_deepseek_flash.jsonl")
    args = parser.parse_args()
    if args.api_key_env and not args.api_key:
        args.api_key = os.environ.get(args.api_key_env, "")
    if not args.api_key:
        raise SystemExit(f"Set environment variable {args.api_key_env} or pass --api-key")
    return asyncio.run(run_extract(args))


if __name__ == "__main__":
    raise SystemExit(main())
