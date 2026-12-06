"""Full LoCoMo evaluation runner (AML contract-aligned + async concurrency).

- Add: Captures each conversation (10 conversations, 1,986 QA items) per session -> Segments
  (application canonical commands, Scope-isolated).
- Search: Lexical GIN + ONNX vectors (MiniLM) -> session-level assembly (relevance budget +
  chronological order).
- Answer/Judge: Reuses prompts and judge parsing from the official AML locomo-refined pipeline,
  invoking an OpenAI-compatible endpoint (e.g., DeepSeek-Flash) concurrently via asyncio.
- Adversarial items (category 5): gold answer is "unanswerable"; generating the adversarial answer
  is marked WRONG.
- Report: Overall (with/without adversarial), per-category accuracy, evidence dia recall, cost,
  and latency.

Usage:
    python deploy/eval/locomo_runner.py run \
        --answer-model deepseek-flash --judge-model deepseek-flash \
        --base-url https://api.deepseek.com/v1 --api-key "$DEEPSEEK_API_KEY" \
        --concurrency 16 --workdir data/eval/runs/locomo-deepseek-flash
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import json
import os
import re
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from sqlalchemy import text

from agent_memory.application.dto import (
    CaptureArtifactRequest,
    CreateScopeRequest,
    RegisterActorRequest,
    RegisterSourceRequest,
)
from agent_memory.application.handlers import handle_artifact_parse
from agent_memory.application.services import MemoryCommandService
from agent_memory.infrastructure.adapters.embedding_gateway import (
    DeterministicEmbeddingGateway,
)
from agent_memory.infrastructure.adapters.lexical_engine import JiebaLexicalEngine

from memory_search import abstention_gate, parse_judge_label as _robust_parse_judge_label

from aml_runner import (
    InstanceRef,
    _job_ctx,
    _libpq_to_sa,
    _load_aml_module,
    build_projections,
    ensure_migrations,
    eval_env,
    memory_query,
    parse_dataset_date,
    seed_bootstrap,
    truncate_all,
)

def _speaker_of(text: str) -> str:
    """Parse speaker name from a memory line formatted as `[date] speaker: ...`."""
    match = re.match(r"^(?:\[[^\]]*\]\s*)?([^:]{1,60}):", text)
    return match.group(1).strip() if match else ""


CATEGORY_NAMES = {
    1: "multi-hop",
    2: "temporal",
    3: "open-domain",
    4: "single-hop",
    5: "adversarial",
}
_ABSTAIN_GOLD = (
    "The question cannot be answered from the conversation. "
    "The user never mentioned this information."
)


# --------------------------------------------------------------------------- #
# Dataset helpers
# --------------------------------------------------------------------------- #
def parse_locomo_date(value: str) -> datetime | None:
    """Parse `1:56 pm on 8 May, 2023` into a timezone-aware UTC datetime."""
    match = re.match(
        r"\s*(\d{1,2}):(\d{2})\s*(am|pm)\s+on\s+(\d{1,2})\s+([A-Za-z]+),?\s+(\d{4})",
        value or "",
        re.I,
    )
    if not match:
        return parse_dataset_date(value)
    months = {
        "january": 1, "february": 2, "march": 3, "april": 4, "may": 5, "june": 6,
        "july": 7, "august": 8, "september": 9, "october": 10, "november": 11, "december": 12,
    }
    month = months.get(match.group(5).lower())
    if month is None:
        return None
    hour = int(match.group(1)) % 12
    if match.group(3).lower() == "pm":
        hour += 12
    return datetime(
        int(match.group(6)), month, int(match.group(4)), hour, int(match.group(2)),
        tzinfo=timezone.utc,
    )


def _sessions(conv: dict[str, Any]) -> list[tuple[str, str, list[dict[str, Any]]]]:
    """Return `[(session_id, raw_date, turns)]` ordered by session number."""
    items: list[tuple[int, str, str, list[dict[str, Any]]]] = []
    for key, value in conv.items():
        match = re.fullmatch(r"session_(\d+)", key)
        if not match or not isinstance(value, list):
            continue
        number = int(match.group(1))
        items.append((number, f"D{number}", str(conv.get(f"session_{number}_date_time") or ""), value))
    items.sort(key=lambda item: item[0])
    return [(sid, date, turns) for _, sid, date, turns in items]


def load_dataset(path: Path) -> list[dict[str, Any]]:
    return json.loads(path.read_text(encoding="utf-8"))


# --------------------------------------------------------------------------- #
# Add
# --------------------------------------------------------------------------- #
@dataclass
class ConversationRef:
    sample_id: str
    scope_id: str
    actor_id: str
    speaker_a: str
    speaker_b: str
    instance_ref: InstanceRef
    dia_index: dict[str, dict[str, Any]]


def ingest_conversation(
    svc: MemoryCommandService, env: Any, record: dict[str, Any], *, boot_actor: str
) -> ConversationRef:
    conv = record["conversation"]
    sample_id = str(record.get("sample_id") or uuid.uuid4())
    scope_id = str(uuid.uuid4())
    actor_id = str(uuid.uuid4())
    svc.create_scope(
        CreateScopeRequest(
            scope_id=scope_id, actor_id=boot_actor,
            idempotency_key=f"locomo-scope-{sample_id}",
            name=f"locomo-{sample_id}", scope_type="project",
        )
    )
    registered = svc.register_actor(
        RegisterActorRequest(
            scope_id=scope_id, actor_id=boot_actor,
            idempotency_key=f"locomo-actor-{sample_id}",
            actor_type="user", display_name="LoCoMo User",
            external_key=f"locomo-user-{sample_id}",
        )
    )
    actor_id = registered.resource_ids["actor_id"]
    source_id = svc.register_source(
        RegisterSourceRequest(
            scope_id=scope_id, actor_id=actor_id,
            idempotency_key=f"locomo-src-{sample_id}",
            source_type="conversation", initial_trust_zone="private_material",
        )
    ).resource_ids["source_id"]

    sessions = _sessions(conv)
    session_ids = [sid for sid, _, _ in sessions]
    session_dates = [date for _, date, _ in sessions]
    dia_index: dict[str, dict[str, Any]] = {}

    for sid, date, turns in sessions:
        content = "\n\n".join(
            f"{turn.get('speaker', 'speaker')}: {turn.get('text', '')}"
            for turn in turns
            if isinstance(turn, dict)
        )
        artifact_id = svc.capture_artifact(
            CaptureArtifactRequest(
                scope_id=scope_id, actor_id=actor_id,
                idempotency_key=f"locomo-art-{sample_id}-{sid}",
                source_id=source_id, media_type="text/plain",
                content_base64=base64.b64encode(content.encode("utf-8")).decode("ascii"),
                captured_at=parse_locomo_date(date),
                original_name=f"{sid}.txt",
            )
        ).resource_ids["artifact_id"]
        handle_artifact_parse(_job_ctx(env, scope_id=scope_id, actor_id=actor_id, artifact_id=artifact_id))
        with env.session_factory() as session:
            rows = session.execute(
                text(
                    "SELECT segment_id FROM core.artifact_segments WHERE artifact_id = :aid"
                    " ORDER BY segment_ordinal, segment_id"
                ),
                {"aid": artifact_id},
            ).scalars().all()
            for turn_index, segment_id in enumerate(rows):
                turn = turns[turn_index] if turn_index < len(turns) else {}
                dia_id = str(turn.get("dia_id") or "")
                locator = {
                    "session_id": sid,
                    "turn_index": turn_index,
                    "dia_id": dia_id,
                    "session_date": date,
                }
                session.execute(
                    text(
                        "UPDATE core.artifact_segments SET locator_json = CAST(:loc AS jsonb)"
                        " WHERE segment_id = :sid"
                    ),
                    {"loc": json.dumps(locator, ensure_ascii=False), "sid": segment_id},
                )
                if dia_id:
                    dia_index[dia_id] = {
                        "session_id": sid,
                        "turn_index": turn_index,
                        "date": date,
                    }
            session.commit()

    instance_ref = InstanceRef(
        question_id=sample_id,
        scope_id=scope_id,
        actor_id=actor_id,
        session_index={sid: pos for pos, sid in enumerate(session_ids)},
        session_dates=session_dates,
        evidence_sessions=set(),
        evidence_turns=set(),
    )
    return ConversationRef(
        sample_id=sample_id,
        scope_id=scope_id,
        actor_id=actor_id,
        speaker_a=str(conv.get("speaker_a") or "speaker 1"),
        speaker_b=str(conv.get("speaker_b") or "speaker 2"),
        instance_ref=instance_ref,
        dia_index=dia_index,
    )


def build_conv_refs_from_db(engine: Any, records: list[dict[str, Any]]) -> dict[str, ConversationRef]:
    """Reconstruct conversation references from an already-ingested eval DB (for `--skip-add`)."""
    refs: dict[str, ConversationRef] = {}
    with engine.begin() as conn:
        for record in records:
            conv = record["conversation"]
            sample_id = str(record.get("sample_id"))
            row = conn.execute(
                text("SELECT scope_id FROM core.scopes WHERE name = :name"),
                {"name": f"locomo-{sample_id}"},
            ).fetchone()
            if row is None:
                raise SystemExit(
                    f"Missing conversation {sample_id} in eval DB (run a full Add pass first)"
                )
            scope_id = str(row[0])
            actor = conn.execute(
                text(
                    "SELECT actor_id FROM core.actors WHERE scope_id = CAST(:sid AS uuid)"
                    " AND actor_type = 'user' LIMIT 1"
                ),
                {"sid": scope_id},
            ).fetchone()
            if actor is None:
                raise SystemExit(f"Missing Actor for conversation {sample_id} in eval DB")
            sessions = _sessions(conv)
            session_ids = [sid for sid, _, _ in sessions]
            dates = [date for _, date, _ in sessions]
            dia_index: dict[str, dict[str, Any]] = {}
            rows = conn.execute(
                text(
                    "SELECT locator_json FROM core.artifact_segments"
                    " WHERE scope_id = CAST(:sid AS uuid)"
                ),
                {"sid": scope_id},
            ).all()
            for (locator,) in rows:
                meta = dict(locator or {})
                dia_id = str(meta.get("dia_id") or "")
                if dia_id:
                    dia_index[dia_id] = {
                        "session_id": meta.get("session_id"),
                        "turn_index": meta.get("turn_index"),
                        "date": meta.get("session_date"),
                    }
            refs[sample_id] = ConversationRef(
                sample_id=sample_id,
                scope_id=scope_id,
                actor_id=str(actor[0]),
                speaker_a=str(conv.get("speaker_a") or "speaker 1"),
                speaker_b=str(conv.get("speaker_b") or "speaker 2"),
                instance_ref=InstanceRef(
                    question_id=sample_id,
                    scope_id=scope_id,
                    actor_id=str(actor[0]),
                    session_index={sid: pos for pos, sid in enumerate(session_ids)},
                    session_dates=dates,
                    evidence_sessions=set(),
                    evidence_turns=set(),
                ),
                dia_index=dia_index,
            )
    return refs


def stratified_sample(
    qa_rows: list[dict[str, Any]], sample_size: int, seed: int
) -> list[dict[str, Any]]:
    """Stratified sampling by category (proportional allocation + largest remainder, seeded)."""
    import random

    if sample_size <= 0 or sample_size >= len(qa_rows):
        return qa_rows
    rng = random.Random(seed)
    by_category: dict[int, list[dict[str, Any]]] = {}
    for row in qa_rows:
        by_category.setdefault(int(row["category"]), []).append(row)
    total = len(qa_rows)
    quotas: dict[int, float] = {
        category: sample_size * len(rows) / total for category, rows in by_category.items()
    }
    allocation = {category: int(value) for category, value in quotas.items()}
    remainder = sample_size - sum(allocation.values())
    ranked = sorted(by_category, key=lambda c: (-(quotas[c] - allocation[c]), c))
    for category in ranked[:remainder]:
        allocation[category] += 1
    selected: list[dict[str, Any]] = []
    for category, rows in by_category.items():
        selected.extend(rng.sample(rows, min(allocation[category], len(rows))))
    rng.shuffle(selected)
    return selected


# --------------------------------------------------------------------------- #
# Answer / Judge (async concurrency)
# --------------------------------------------------------------------------- #
def _norm(text: str) -> str:
    import unicodedata

    text = unicodedata.normalize("NFKC", text or "").lower()
    return re.sub(r"[^a-z0-9" "\u4e00-\u9fff" r"]+", " ", text).strip()


async def _achat(
    client: Any,
    sem: asyncio.Semaphore,
    *,
    base_url: str,
    model: str,
    prompt: str,
    api_key: str,
    max_tokens: int = 2048,
    timeout: int = 180,
) -> str:
    async with sem:
        tokens = max_tokens
        for attempt in range(4):
            try:
                response = await client.post(
                    base_url.rstrip("/") + "/chat/completions",
                    headers={"Authorization": f"Bearer {api_key}"},
                    json={
                        "model": model,
                        "messages": [{"role": "user", "content": prompt}],
                        "temperature": 0,
                        "max_tokens": tokens,
                    },
                    timeout=timeout,
                )
                response.raise_for_status()
                message = response.json()["choices"][0].get("message") or {}
                content = str(message.get("content") or "").strip()
                if content:
                    return content
                # When reasoning tokens exhaust max_tokens (e.g., deepseek-flash), double the budget
                # and retry; fall back to reasoning_content only on the final attempt.
                if attempt == 3:
                    return str(message.get("reasoning_content") or "").strip()
                tokens = min(tokens * 2, 8192)
            except Exception:  # noqa: BLE001 - backoff and retry
                await asyncio.sleep(2.0 * (attempt + 1))
        return ""


async def answer_and_judge(
    *,
    aml_dir: Path,
    items: list[dict[str, Any]],
    base_url: str,
    api_key: str,
    answer_model: str,
    judge_model: str,
    concurrency: int,
    use_gate: bool = True,
) -> tuple[list[dict[str, str]], list[dict[str, Any]], dict[str, bool]]:
    import httpx

    module = _load_aml_module(aml_dir, subdir="locomo-refined")
    sem = asyncio.Semaphore(max(1, concurrency))
    limits = httpx.Limits(max_connections=max(4, concurrency), max_keepalive_connections=concurrency)
    # Entity-presence gate (general rule, no category special-casing): abstain when key entities
    # are absent from retrieved memories
    gate_map: dict[str, bool] = {}
    for item in items:
        text = "\n".join(
            [item.get("speaker_1_memories", ""), item.get("speaker_2_memories", "")]
        )
        gate_map[item["id"]] = (
            abstention_gate(item["question"], text).should_abstain if use_gate else False
        )
    async with httpx.AsyncClient(limits=limits) as client:
        answer_prompts = [
            "ABSTAIN" if gate_map.get(item["id"]) else module.render_answer_prompt(item)
            for item in items
        ]
        answers = await asyncio.gather(
            *(
                _achat(
                    client, sem, base_url=base_url, model=answer_model,
                    prompt=prompt, api_key=api_key,
                )
                for prompt in answer_prompts
            )
        )
        judge_prompts: list[str] = []
        for item, answer in zip(items, answers):
            judge_item = dict(item)
            if int(item.get("category", 0)) == 5:
                judge_item["gold_answer"] = _ABSTAIN_GOLD
            judge_prompts.append(module.render_accuracy_prompt(judge_item, answer))
        responses = await asyncio.gather(
            *(
                _achat(
                    client, sem, base_url=base_url, model=judge_model,
                    prompt=prompt, api_key=api_key, max_tokens=1024,
                )
                for prompt in judge_prompts
            )
        )
    answer_rows = [
        {
            "id": item["id"],
            "generated_answer": (
                "You did not mention this information."
                if gate_map.get(item["id"])
                else answer
            ),
        }
        for item, answer in zip(items, answers)
    ]
    judged: list[dict[str, Any]] = []
    for item, answer, response in zip(items, answers, responses):
        parsed_label, parsed_ok = _robust_parse_judge_label(response)
        if not parsed_ok:
            try:
                parsed_label = module.parse_judge_label(response)
                parsed_ok = parsed_label in {"CORRECT", "WRONG"}
            except Exception:  # noqa: BLE001 - conservatively mark unparsed as WRONG while tracking it
                parsed_label = "WRONG"
                parsed_ok = False
        label = parsed_label or "WRONG"
        adversarial = str(item.get("adversarial_answer") or "").strip()
        if adversarial and _norm(adversarial) and _norm(adversarial) in _norm(answer):
            label = "WRONG"  # Adversarial item: producing the misleading answer is wrong
        judged.append(
            {
                "id": item["id"],
                "label": label,
                "parsed": parsed_ok,
                "is_correct": label == "CORRECT",
                "judge_response": response,
            }
        )
    return answer_rows, judged, gate_map


# --------------------------------------------------------------------------- #
# Main workflow
# --------------------------------------------------------------------------- #
def run(args: argparse.Namespace) -> int:
    dataset_path = Path(args.dataset)
    workdir = Path(args.workdir)
    workdir.mkdir(parents=True, exist_ok=True)
    data_root = Path(args.data_root) if args.data_root else workdir / "data-root"
    data_root.mkdir(parents=True, exist_ok=True)
    dsn = _libpq_to_sa(
        args.dsn
        or os.environ.get("AGENT_MEMORY_LOC0MO_EVAL_DSN")
        or "postgresql://agent_memory_migrator:agent_memory_dev@127.0.0.1:5432/agent_memory_eval_locomo"
    )
    records = load_dataset(dataset_path)
    if args.conversations:
        records = records[: args.conversations]
    ensure_migrations(dsn)

    lexical = JiebaLexicalEngine()
    gateway: Any = None
    if args.with_vector:
        if args.stub_embedding:
            gateway = DeterministicEmbeddingGateway()
        else:
            from pathlib import Path as _Path

            from agent_memory.infrastructure.adapters.onnx_embedding import OnnxEmbeddingGateway

            gateway = OnnxEmbeddingGateway(_Path(args.embedding_dir))

    with eval_env(dsn, data_root) as (env, engine):
        qa_rows: list[dict[str, Any]] = []
        if args.skip_add:
            print("Skip-Add: reusing previously ingested conversations in eval DB...", flush=True)
            conv_refs = build_conv_refs_from_db(engine, records)
            for record in records:
                sample_id = str(record.get("sample_id"))
                for qa_index, qa in enumerate(record.get("qa") or []):
                    qa_rows.append(
                        {
                            "id": f"{sample_id}#{qa_index}",
                            "sample_id": sample_id,
                            "question": str(qa.get("question") or ""),
                            "answer": qa.get("answer"),
                            "adversarial_answer": qa.get("adversarial_answer"),
                            "evidence": list(qa.get("evidence") or []),
                            "category": int(qa.get("category") or 0),
                        }
                    )
        else:
            if args.reset:
                truncate_all(engine)
            svc = MemoryCommandService(env)
            boot_actor = seed_bootstrap(engine)
            print(f"Add: ingesting {len(records)} conversations...", flush=True)
            started = time.monotonic()
            conv_refs = {}
            for index, record in enumerate(records, start=1):
                ref = ingest_conversation(svc, env, record, boot_actor=boot_actor)
                conv_refs[ref.sample_id] = ref
                for qa_index, qa in enumerate(record.get("qa") or []):
                    qa_rows.append(
                        {
                            "id": f"{ref.sample_id}#{qa_index}",
                            "sample_id": ref.sample_id,
                            "question": str(qa.get("question") or ""),
                            "answer": qa.get("answer"),
                            "adversarial_answer": qa.get("adversarial_answer"),
                            "evidence": list(qa.get("evidence") or []),
                            "category": int(qa.get("category") or 0),
                        }
                    )
                print(
                    f"  {index}/{len(records)} {ref.sample_id} ({time.monotonic() - started:.0f}s)",
                    flush=True,
                )

        if args.answerable_only:
            qa_rows = [row for row in qa_rows if int(row["category"]) in (1, 2, 3, 4)]
            print(f"Answerable subset only (Cat 1-4): {len(qa_rows)} questions", flush=True)

        if args.sample:
            qa_rows = stratified_sample(qa_rows, args.sample, args.sample_seed)
            print(
                f"Sampled {args.sample} questions (stratified, seed={args.sample_seed})",
                flush=True,
            )

        reranker: Any = None
        if args.reranker_dir:
            from agent_memory.infrastructure.adapters.onnx_reranker import OnnxCrossEncoderReranker

            reranker = OnnxCrossEncoderReranker(args.reranker_dir)
            print(f"Reranker ready: {reranker.identity}", flush=True)

        claims_by_sample: dict[str, list[dict[str, Any]]] = {}
        if args.claims_cache and Path(args.claims_cache).is_file():
            for raw_line in Path(args.claims_cache).read_text(encoding="utf-8").splitlines():
                if not raw_line.strip():
                    continue
                obj = json.loads(raw_line)
                sid_key = str(obj.get("sample_id") or "")
                for claim_row in obj.get("claims") or []:
                    claims_by_sample.setdefault(sid_key, []).append(claim_row)
            print(
                f"Loaded structured claim cache: {sum(len(v) for v in claims_by_sample.values())} claims",
                flush=True,
            )

        print("Projection: catching up lexical/vector...", flush=True)
        versions, lexical, gateway = build_projections(
            env,
            data_root=data_root,
            with_vector=args.with_vector,
            stub_embedding=args.stub_embedding,
            embedding_dir=args.embedding_dir,
        )

        if args.limit:
            qa_rows = qa_rows[: args.limit]

        print(f"Search: recalling memories for {len(qa_rows)} questions...", flush=True)
        started = time.monotonic()
        items: list[dict[str, Any]] = []
        memories_by_id: dict[str, list[dict[str, Any]]] = {}
        latencies: dict[str, float] = {}
        for index, qa in enumerate(qa_rows, start=1):
            ref = conv_refs[qa["sample_id"]]
            memories, latency = memory_query(
                env=env,
                ref=ref.instance_ref,
                question=qa["question"],
                versions=versions,
                lexical=lexical,
                gateway=gateway,
                top_k=args.top_k,
                max_memory_chars=args.max_memory_chars,
                max_sessions=args.max_sessions,
                max_turns_per_session=args.max_turns_per_session,
                decompose=args.decompose,
                reranker=reranker,
                window_mode=args.window_mode,
                window_radius=args.window_radius,
                max_window_hits=args.max_window_hits,
                entity_expand=args.entity_expand,
                date_anchors=args.date_anchors,
                claims_for_scope=claims_by_sample.get(qa["sample_id"]),
            )
            memories_by_id[qa["id"]] = memories
            latencies[qa["id"]] = latency
            if args.intact_dialogue:
                # Keep intact chronological Q&A dialogue pairs (do not split by speaker into
                # separate blocks tens of thousands of characters apart)
                s1_mem = "\n".join(m["text"] for m in memories)
                s2_mem = "(All dialogue turns for both speakers are preserved chronologically above.)"
            else:
                a_lines = [m["text"] for m in memories if _speaker_of(m["text"]) == ref.speaker_a]
                b_lines = [m["text"] for m in memories if _speaker_of(m["text"]) == ref.speaker_b]
                other = [
                    m["text"] for m in memories
                    if _speaker_of(m["text"]) not in (ref.speaker_a, ref.speaker_b)
                ]
                s1_mem = "\n".join(a_lines + other)
                s2_mem = "\n".join(b_lines)
            items.append(
                {
                    "id": qa["id"],
                    "question": qa["question"],
                    "gold_answer": (
                        _ABSTAIN_GOLD if qa["category"] == 5 else str(qa["answer"])
                    ),
                    "adversarial_answer": qa.get("adversarial_answer"),
                    "category": qa["category"],
                    "speaker_1_name": ref.speaker_a,
                    "speaker_1_memories": s1_mem,
                    "speaker_2_name": ref.speaker_b,
                    "speaker_2_memories": s2_mem,
                }
            )
            if index % 200 == 0 or index == len(qa_rows):
                print(f"  {index}/{len(qa_rows)} ({time.monotonic() - started:.0f}s)", flush=True)

        items_path = workdir / "items.jsonl"
        items_path.write_text(
            "\n".join(json.dumps(row, ensure_ascii=False) for row in items) + "\n",
            encoding="utf-8",
        )
        print(f"Exported input: {items_path} ({len(items)} questions)", flush=True)

        if args.skip_pipeline:
            answers: list[dict[str, str]] = []
            judged: list[dict[str, Any]] = []
            gate_flags: dict[str, bool] = {}
        else:
            print(f"Answer/Judge: running with concurrency={args.concurrency}...", flush=True)
            started = time.monotonic()
            answers, judged, gate_flags = asyncio.run(
                answer_and_judge(
                    aml_dir=Path(args.aml_dir),
                    items=items,
                    base_url=args.base_url,
                    api_key=args.api_key,
                    answer_model=args.answer_model,
                    judge_model=args.judge_model,
                    concurrency=args.concurrency,
                    use_gate=args.gate,
                )
            )
            print(f"  Answer/Judge finished ({time.monotonic() - started:.0f}s)", flush=True)
            (workdir / "answers.jsonl").write_text(
                "\n".join(json.dumps(row, ensure_ascii=False) for row in answers) + "\n",
                encoding="utf-8",
            )
            (workdir / "judged.jsonl").write_text(
                "\n".join(json.dumps(row, ensure_ascii=False) for row in judged) + "\n",
                encoding="utf-8",
            )

        scorecard = build_scorecard(
            qa_rows=qa_rows,
            items=items,
            answers=answers,
            judged=judged,
            memories_by_id=memories_by_id,
            latencies=latencies,
            gate_flags=gate_flags,
            config={
                "dataset": str(dataset_path),
                "conversations": len(records),
                "questions": len(items),
                "top_k": args.top_k,
                "with_vector": args.with_vector,
                "answer_model": args.answer_model,
                "judge_model": args.judge_model,
                "concurrency": args.concurrency,
                "max_memory_chars": args.max_memory_chars,
                "generated_at": datetime.now(timezone.utc).isoformat(),
            },
        )
        report_path = workdir / "scorecard.json"
        report_path.write_text(json.dumps(scorecard, ensure_ascii=False, indent=2), encoding="utf-8")
        print(
            json.dumps(
                {
                    "accuracy_overall": scorecard["accuracy_overall"],
                    "accuracy_answerable_cat1_4": scorecard["accuracy_answerable_cat1_4"],
                    "accuracy_by_category": scorecard["accuracy_by_category"],
                    "retrieval": scorecard["retrieval"],
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        print(f"Scorecard written to: {report_path}")
    return 0


def build_scorecard(
    *,
    qa_rows: list[dict[str, Any]],
    items: list[dict[str, Any]],
    answers: list[dict[str, str]],
    judged: list[dict[str, Any]],
    memories_by_id: dict[str, list[dict[str, Any]]],
    latencies: dict[str, float],
    config: dict[str, Any],
    gate_flags: dict[str, bool] | None = None,
) -> dict[str, Any]:
    judged_map = {row["id"]: bool(row.get("is_correct")) for row in judged}
    by_category: dict[int, list[bool]] = {}
    answerable: list[bool] = []
    per_item: list[dict[str, Any]] = []
    dia_recalls: list[float] = []
    session_recalls: list[float] = []
    for qa in qa_rows:
        ok = judged_map.get(qa["id"])
        category = int(qa["category"])
        if ok is not None:
            by_category.setdefault(category, []).append(ok)
            if category in (1, 2, 3, 4):
                answerable.append(ok)
        memories = memories_by_id.get(qa["id"], [])
        evidence = set(qa["evidence"])
        retrieved_dias = {m["dia_id"] for m in memories if m.get("dia_id")}
        dia_recall = (
            len(retrieved_dias & evidence) / len(evidence) if evidence else None
        )
        if dia_recall is not None:
            dia_recalls.append(dia_recall)
        evidence_sessions = {e.split(":")[0] for e in evidence if ":" in e}
        retrieved_sessions = {m["session_id"] for m in memories if m.get("session_id")}
        session_recall = (
            len(retrieved_sessions & evidence_sessions) / len(evidence_sessions)
            if evidence_sessions
            else None
        )
        if session_recall is not None:
            session_recalls.append(session_recall)
        per_item.append(
            {
                "id": qa["id"],
                "category": category,
                "category_name": CATEGORY_NAMES.get(category, str(category)),
                "correct": ok,
                "memory_count": len(memories),
                "memory_chars": sum(len(m["text"]) for m in memories),
                "dia_recall": round(dia_recall, 4) if dia_recall is not None else None,
                "session_recall": round(session_recall, 4)
                if session_recall is not None
                else None,
                "search_latency_ms": round(latencies.get(qa["id"], 0.0), 2),
                "gate_abstained": bool(gate_flags.get(qa["id"])) if gate_flags else False,
            }
        )

    def _acc(values: list[bool]) -> float | None:
        return round(sum(1 for v in values if v) / len(values), 4) if values else None

    def _bootstrap_ci(values: list[bool], *, rounds: int = 1000, seed: int = 42) -> list[float] | None:
        if len(values) < 10:
            return None
        import random

        rng = random.Random(seed)
        n = len(values)
        means = sorted(
            sum(1 for _ in range(n) if values[rng.randrange(n)]) / n for _ in range(rounds)
        )
        return [round(means[int(0.025 * rounds)], 4), round(means[int(0.975 * rounds)], 4)]

    def _pct(vals: list[float], p: float) -> float:
        if not vals:
            return 0.0
        s = sorted(vals)
        return round(s[min(len(s) - 1, int(p * (len(s) - 1)))], 2)

    dia_by_cat: dict[int, list[float]] = {}
    for p in per_item:
        if p["dia_recall"] is not None:
            dia_by_cat.setdefault(int(p["category"]), []).append(float(p["dia_recall"]))

    all_values = [v for values in by_category.values() for v in values]
    parsed_values = [bool(row.get("is_correct")) for row in judged if row.get("parsed", True)]
    unparsed_count = sum(1 for row in judged if not row.get("parsed", True))
    lat_vals = list(latencies.values())
    chars_mean = round(sum(p["memory_chars"] for p in per_item) / len(per_item), 1) if per_item else 0.0
    return {
        "evaluation": "AML-local-scorecard (LoCoMo)",
        "dataset": "locomo10 (snap-research/locomo)",
        "config": config,
        "total_questions": len(qa_rows),
        "judged_questions": len(all_values),
        "accuracy_overall": _acc(all_values),
        "accuracy_overall_ci95": _bootstrap_ci(all_values),
        "accuracy_parsed_only": _acc(parsed_values),
        "accuracy_answerable_cat1_4": _acc(answerable),
        "accuracy_answerable_ci95": _bootstrap_ci(answerable),
        "accuracy_by_category": {
            f"cat{k} {CATEGORY_NAMES.get(k, '')}": _acc(v) for k, v in sorted(by_category.items())
        },
        "gate_abstained_count": sum(1 for p in per_item if p.get("gate_abstained")),
        "judge_unparsed_count": unparsed_count,
        "retrieval": {
            "dia_recall_at_k_mean": round(sum(dia_recalls) / len(dia_recalls), 4)
            if dia_recalls
            else None,
            "dia_recall_by_category": {
                f"cat{k} {CATEGORY_NAMES.get(k, '')}": round(sum(v) / len(v), 4)
                for k, v in sorted(dia_by_cat.items())
            },
            "session_recall_at_k_mean": round(sum(session_recalls) / len(session_recalls), 4)
            if session_recalls
            else None,
            "memory_count_mean": round(sum(p["memory_count"] for p in per_item) / len(per_item), 2)
            if per_item
            else 0,
            "memory_chars_mean": chars_mean,
            "est_memory_tokens_mean": round(chars_mean / 4.0, 1),
            "search_latency_ms_mean": round(sum(lat_vals) / len(lat_vals), 2) if lat_vals else 0,
            "search_latency_ms_p50": _pct(lat_vals, 0.50),
            "search_latency_ms_p95": _pct(lat_vals, 0.95),
        },
        "per_item": per_item,
        "caveats": [
            "Non-official AML run: public LoCoMo-10 dataset with local answer/judge models; "
            "official AML runs on a private contract harness.",
            "Adversarial items (cat5) have an unanswerable gold standard; generating "
            "adversarial_answer is marked WRONG.",
            "Judge sensitivity differs from the official platform by roughly +/-10pp "
            "(see LongMemEval cross-judge calibration).",
        ],
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Full LoCoMo evaluation (AML contract-aligned, async concurrency)"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    run_parser = commands.add_parser("run")
    run_parser.add_argument("--dataset", default="data/eval/locomo/locomo10.json")
    run_parser.add_argument(
        "--conversations", type=int, default=0, help="Run first N conversations only (0 = all 10)"
    )
    run_parser.add_argument("--limit", type=int, default=0, help="Run first N questions only (0 = all)")
    run_parser.add_argument(
        "--sample", type=int, default=0, help="Stratified sample of N questions (0 = no sampling)"
    )
    run_parser.add_argument("--sample-seed", type=int, default=20261129)
    run_parser.add_argument(
        "--skip-add", action="store_true", help="Reuse already-ingested data in eval DB"
    )
    run_parser.add_argument("--top-k", type=int, default=100)
    run_parser.add_argument("--max-memory-chars", type=int, default=48000)
    run_parser.add_argument("--max-sessions", type=int, default=12)
    run_parser.add_argument("--max-turns-per-session", type=int, default=60)
    run_parser.add_argument("--dsn", default=None)
    run_parser.add_argument("--data-root", default=None)
    run_parser.add_argument("--workdir", default="data/eval/runs/locomo")
    run_parser.add_argument("--with-vector", action="store_true")
    run_parser.add_argument("--stub-embedding", action="store_true")
    run_parser.add_argument("--embedding-dir", default="models/all-MiniLM-L6-v2")
    run_parser.add_argument("--reset", action="store_true", default=True)
    run_parser.add_argument("--no-reset", dest="reset", action="store_false")
    run_parser.add_argument("--skip-pipeline", action="store_true")
    run_parser.add_argument("--aml-dir", default="data/eval/aml")
    run_parser.add_argument("--base-url", default="http://127.0.0.1:8799/v1")
    run_parser.add_argument("--api-key", default="local-stub")
    run_parser.add_argument(
        "--api-key-env",
        default=None,
        help="Read API key from this env var (recommended to avoid leaking keys in CLI/logs)",
    )
    run_parser.add_argument("--answer-model", default="local-stub")
    run_parser.add_argument("--judge-model", default="local-stub")
    run_parser.add_argument("--concurrency", type=int, default=12)
    # Ablation result: query decomposition and lexical gate default off (net loss on 200-item run)
    run_parser.add_argument(
        "--decompose",
        dest="decompose",
        action="store_true",
        default=False,
        help="Enable query decomposition (experimental; off by default)",
    )
    run_parser.add_argument(
        "--gate",
        dest="gate",
        action="store_true",
        default=False,
        help="Enable entity-presence abstention gate (experimental; off by default)",
    )
    run_parser.add_argument(
        "--answerable-only",
        action="store_true",
        default=False,
        help="Evaluate Cat 1-4 only (1,540 items, aligned with Mem0/Zep/EverMemOS/AML locomo-refined)",
    )
    run_parser.add_argument(
        "--reranker-dir",
        default=None,
        help="Local ONNX Cross-Encoder reranker directory (e.g., models/ms-marco-MiniLM-L-6-v2)",
    )
    run_parser.add_argument(
        "--window-mode",
        action="store_true",
        default=False,
        help="Enable compact dialogue-window assembly instead of full sessions (reduces noise/tokens)",
    )
    run_parser.add_argument(
        "--window-radius", type=int, default=2, help="Neighboring turns on each side of a window hit"
    )
    run_parser.add_argument(
        "--max-window-hits", type=int, default=24, help="Maximum hit turns in window mode"
    )
    run_parser.add_argument(
        "--entity-expand",
        action="store_true",
        default=False,
        help="Enable zero-cost cross-session entity bridging (improves multi-hop recall)",
    )
    run_parser.add_argument(
        "--date-anchors",
        action="store_true",
        default=False,
        help="Append deterministic date and yesterday anchors to timestamps (aids temporal reasoning)",
    )
    run_parser.add_argument(
        "--intact-dialogue",
        action="store_true",
        default=False,
        help="Preserve chronological Q&A dialogue pairs instead of splitting by speaker",
    )
    run_parser.add_argument(
        "--claims-cache",
        default=None,
        help="Path to session-level atomic claim JSONL cache produced by structured_extract.py",
    )
    run_parser.set_defaults(func=run)
    args = parser.parse_args()
    if getattr(args, "api_key_env", None):
        args.api_key = os.environ.get(args.api_key_env, "")
        if not args.api_key:
            raise SystemExit(f"Environment variable {args.api_key_env} is not set")
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
