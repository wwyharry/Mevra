"""Retrieval and context quality benchmark (Design Spec §19.5 starter edition).

Versioned Chinese retrieval benchmark (maintained alongside code in
`tests/evaluation/fixtures_zh`): covers mixed Chinese entities, English terms, numbers,
negation, proper nouns, and long document fragments, plus two architecture-specific
categories: counterevidence recall (negation-bearing refutation evidence) and conflict
recall (same subject under different qualifying conditions).

Metrics (§19.5): key evidence recall, counterevidence/conflict recall, post-filter true
recall, and explainability rate; tests emit a JSON benchmark report. **No universal
optimal constants are hardcoded; thresholds are pre-registered in fixtures.**

Benchmark data is seeded into both canonical tables and projection tables
(`search_documents` / `embeddings` / `checkpoints`), and queries run through the real
`RetrievalQueryService` pipeline (canonical check, watermarks, and package persistence).
"""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Connection

from agent_memory.application.dto import RecallRequest
from agent_memory.domain.ports import EmbeddingGateway, LexicalEngine
from agent_memory.domain.value_objects import sha256_hex

#: Benchmark version (must be bumped whenever corpus, queries, or thresholds change)
BENCHMARK_VERSION = "zh-retrieval-v1"

#: Benchmark projection version (fixed serving checkpoint resolved by pipeline)
BENCH_PROJECTION_VERSION = "v1"

#: Benchmark corpus categories (Design Spec §19.5 coverage matrix)
CATEGORY_MIXED_ENTITY = "mixed_entity"
CATEGORY_ENGLISH_TERM = "english_term"
CATEGORY_NUMBER = "number"
CATEGORY_NEGATION = "negation"
CATEGORY_PROPER_NOUN = "proper_noun"
CATEGORY_LONG_FRAGMENT = "long_fragment"
CATEGORY_COUNTEREVIDENCE = "counterevidence"
CATEGORY_CONFLICT = "conflict"


@dataclass(frozen=True, slots=True)
class BenchmarkDoc:
    """Benchmark short document (also seeds Claim/ClaimVersion when `as_claim=True`)."""

    doc_id: str
    title: str
    text: str
    category: str
    as_claim: bool = False
    subject_key: str | None = None
    predicate: str | None = None
    valid_lower: str | None = None
    valid_upper: str | None = None


@dataclass(frozen=True, slots=True)
class BenchmarkQuery:
    """Benchmark query with pre-registered expectations (never tuned post-hoc)."""

    query_id: str
    query: str
    category: str
    expected_key: tuple[str, ...] = ()
    expected_counterevidence: tuple[str, ...] = ()
    expected_conflict: tuple[str, ...] = ()
    #: Documents that must be filtered out (tombstone/scope, etc.; excluded from true-recall denominator)
    expected_filtered: tuple[str, ...] = ()
    world_as_of: str | None = None
    query_type: str = "research"


@dataclass(frozen=True, slots=True)
class BenchmarkThresholds:
    """Pre-registered thresholds (maintained in fixtures; no cross-dataset global constants)."""

    min_key_evidence_recall: float
    min_counterevidence_recall: float
    min_conflict_recall: float
    min_post_filter_true_recall: float
    min_explainability_rate: float

    def to_json(self) -> dict[str, float]:
        return {
            "min_key_evidence_recall": self.min_key_evidence_recall,
            "min_counterevidence_recall": self.min_counterevidence_recall,
            "min_conflict_recall": self.min_conflict_recall,
            "min_post_filter_true_recall": self.min_post_filter_true_recall,
            "min_explainability_rate": self.min_explainability_rate,
        }


@dataclass(frozen=True, slots=True)
class BenchmarkCorpus:
    """Versioned benchmark corpus: documents, queries, and pre-registered thresholds."""

    version: str
    docs: tuple[BenchmarkDoc, ...]
    queries: tuple[BenchmarkQuery, ...]
    thresholds: BenchmarkThresholds


@dataclass
class SeededIds:
    """Mapping from benchmark document IDs to seeded database identifiers."""

    scope_id: str
    other_scope_id: str
    segment_to_doc: dict[str, str] = field(default_factory=dict)
    claim_version_to_doc: dict[str, str] = field(default_factory=dict)
    doc_to_claim_version: dict[str, str] = field(default_factory=dict)
    tombstoned_docs: set[str] = field(default_factory=set)
    max_event_seq: int = 0


def _deterministic_id(kind: str, key: str) -> uuid.UUID:
    return uuid.uuid5(uuid.NAMESPACE_URL, f"agent-memory-bench:{kind}:{key}")


def _range_sql(lower: str | None, upper: str | None) -> str:
    lo = lower or ""
    up = upper or "infinity"
    return f"'[{lo},{up})'::tstzrange"


def _event_sql(
    conn: Connection,
    *,
    event_seq: int,
    aggregate_type: str,
    aggregate_id: str,
    scope_id: str,
    actor_id: str,
) -> None:
    conn.execute(
        text(
            "INSERT INTO core.domain_events "
            "(event_seq, event_id, event_type, event_version, aggregate_type, "
            " aggregate_id, scope_id, actor_id, occurred_at, recorded_at, "
            " correlation_id, causation_id, idempotency_key, payload_json, "
            " payload_sha256, commit_kind) "
            "VALUES (:eseq, :eid, 'benchmark.seeded', 1, :agg_type, :agg_id, "
            " :sid, :aid, now(), now(), NULL, NULL, :idem, '{}'::jsonb, NULL, 'normal')"
        ),
        {
            "eseq": event_seq,
            "eid": uuid.uuid4(),
            "agg_type": aggregate_type,
            "agg_id": aggregate_id,
            "sid": scope_id,
            "aid": actor_id,
            "idem": f"bench-{event_seq}",
        },
    )


def seed_benchmark(
    conn: Connection,
    corpus: BenchmarkCorpus,
    *,
    lexical: LexicalEngine,
    embedding: EmbeddingGateway,
    scope_id: str | None = None,
    other_scope_id: str | None = None,
) -> SeededIds:
    """Seed benchmark corpus (canonical rows, projection rows, and checkpoints; §19.5 real retrieval path).

    - Each document -> artifact + segment + lexical/vector projection rows (`normalized_text`
      from the same-version tokenizer, §10.3);
    - `as_claim` documents additionally seed claim / claim_version / evidence_link + projections;
    - Conflict samples share `subject_key` + `predicate` + overlapping `valid_range`;
    - Documents listed in `expected_filtered` receive Tombstone entries (§6.10);
    - Embeddings are computed in bulk before any SQL (INV-016: external calls outside tx).
    """
    # Compute embeddings up front (local hash gateway here; production gateways also run outside tx)
    vectors = [tuple(r.vector) for r in embedding.embed([doc.text for doc in corpus.docs])]
    identity = embedding.identity()
    tokenizer_version = lexical.tokenizer_version()
    lexical_identity = lexical.algorithm_identity().render()
    normalized_texts = [" ".join(lexical.tokenize(doc.text)) for doc in corpus.docs]

    sid = str(scope_id or _deterministic_id("scope", "main"))
    other_sid = str(other_scope_id or _deterministic_id("scope", "other"))
    actor_id = str(_deterministic_id("actor", "bench"))
    seeded = SeededIds(scope_id=sid, other_scope_id=other_sid)
    seq = 0

    conn.execute(
        text(
            "INSERT INTO core.scopes (scope_id, scope_type, name, policy_json, "
            " created_event_seq, recorded_at) VALUES (:sid, 'project', 'bench-scope', "
            " '{}'::jsonb, 1, now())"
        ),
        {"sid": sid},
    )
    conn.execute(
        text(
            "INSERT INTO core.scopes (scope_id, scope_type, name, policy_json, "
            " created_event_seq, recorded_at) VALUES (:sid, 'project', 'bench-other-scope', "
            " '{}'::jsonb, 1, now())"
        ),
        {"sid": other_sid},
    )
    conn.execute(
        text(
            "INSERT INTO core.actors (actor_id, scope_id, actor_type, display_name, "
            " external_key, created_event_seq, recorded_at) "
            "VALUES (:aid, :sid, 'agent', 'bench', 'bench-1', 1, now())"
        ),
        {"aid": actor_id, "sid": sid},
    )

    for idx, doc in enumerate(corpus.docs):
        normalized = normalized_texts[idx]
        vector_text = "[" + ",".join(str(v) for v in vectors[idx]) + "]"
        artifact_id = _deterministic_id("artifact", doc.doc_id)
        segment_id = _deterministic_id("segment", doc.doc_id)
        seq += 1
        artifact_seq = seq
        seq += 1
        segment_seq = seq
        conn.execute(
            text(
                "INSERT INTO core.artifacts (artifact_id, scope_id, artifact_type, "
                " media_type, sha256, size_bytes, storage_key, encryption_json, "
                " original_name, captured_at, parser_version, event_seq, recorded_at) "
                "VALUES (:aid, :sid, 'file', 'text/plain', :sha, :size, :key, NULL, "
                " :name, now(), NULL, :eseq, now())"
            ),
            {
                "aid": artifact_id,
                "sid": sid,
                "sha": sha256_hex(doc.text),
                "size": len(doc.text.encode("utf-8")),
                "key": f"bench/{doc.doc_id}",
                "name": f"{doc.title}.txt",
                "eseq": artifact_seq,
            },
        )
        conn.execute(
            text(
                "INSERT INTO core.artifact_segments (segment_id, artifact_id, scope_id, "
                " segment_ordinal, locator_json, content_text, content_sha256, "
                " normalization_version, observed_at, event_seq, recorded_at) "
                "VALUES (:seg, :aid, :sid, 0, :loc, :content, :sha, 'norm-v1', now(), "
                " :eseq, now())"
            ),
            {
                "seg": segment_id,
                "aid": artifact_id,
                "sid": sid,
                "loc": json.dumps(
                    {"page": 1, "span": [0, len(doc.text)]}, ensure_ascii=False
                ),
                "content": doc.text,
                "sha": sha256_hex(doc.text),
                "eseq": segment_seq,
            },
        )
        _event_sql(
            conn,
            event_seq=artifact_seq,
            aggregate_type="artifact",
            aggregate_id=str(artifact_id),
            scope_id=sid,
            actor_id=actor_id,
        )
        _event_sql(
            conn,
            event_seq=segment_seq,
            aggregate_type="artifact_segment",
            aggregate_id=str(segment_id),
            scope_id=sid,
            actor_id=actor_id,
        )

        # Lexical projection row (segment: token stream + to_tsvector('simple'), §10.3)
        conn.execute(
            text(
                "INSERT INTO projection.search_documents "
                "(projection_version, search_document_id, scope_id, target_type, target_id, "
                " target_version_id, content_text, normalized_text, lexical_vector, "
                " tokenizer_version, algorithm_identity, source_segment_id, "
                " availability_status, valid_range, recorded_at, last_event_seq) "
                "VALUES (:pv, :sdid, :sid, 'artifact_segment', :seg, NULL, :content, "
                " :normalized, to_tsvector('simple', :normalized), :tokv, :alg, :seg, "
                " 'active', "
                + _range_sql(doc.valid_lower, None)
                + ", now(), :eseq)"
            ),
            {
                "pv": BENCH_PROJECTION_VERSION,
                "sdid": _deterministic_id("sdoc", doc.doc_id),
                "sid": sid,
                "seg": segment_id,
                "content": doc.text,
                "normalized": normalized,
                "tokv": tokenizer_version,
                "alg": lexical_identity,
                "eseq": segment_seq,
            },
        )
        # Vector projection row (segment: algorithm identity 4-tuple, §6.15-6)
        conn.execute(
            text(
                "INSERT INTO projection.embeddings "
                "(projection_version, embedding_id, scope_id, target_type, target_id, "
                " target_version_id, source_segment_id, embedding_model, model_revision, "
                " dimensions, normalization_version, vector, content_hash, last_event_seq, "
                " created_at) "
                "VALUES (:pv, :eid, :sid, 'artifact_segment', :seg, NULL, :seg, :emodel, "
                " :mrev, :dims, :normv, CAST(:vec AS vector), :hash, :eseq, now())"
            ),
            {
                "pv": BENCH_PROJECTION_VERSION,
                "eid": _deterministic_id("emb", doc.doc_id),
                "sid": sid,
                "seg": segment_id,
                "emodel": identity.embedding_model,
                "mrev": identity.model_revision,
                "dims": identity.dimensions,
                "normv": identity.normalization_version,
                "vec": vector_text,
                "hash": sha256_hex(doc.text),
                "eseq": segment_seq,
            },
        )
        seeded.segment_to_doc[str(segment_id)] = doc.doc_id

        if not doc.as_claim:
            continue
        claim_id = _deterministic_id("claim", doc.doc_id)
        claim_version_id = _deterministic_id("claim_version", doc.doc_id)
        seq += 1
        claim_seq = seq
        seq += 1
        cv_seq = seq
        seq += 1
        link_seq = seq
        content_json = {}
        if doc.predicate:
            content_json["predicate"] = doc.predicate
        conn.execute(
            text(
                "INSERT INTO core.claims (claim_id, scope_id, subject_key, claim_type, "
                " created_by_actor_id, created_event_seq, recorded_at) "
                "VALUES (:cid, :sid, :subject, 'fact', :aid, :eseq, now())"
            ),
            {
                "cid": claim_id,
                "sid": sid,
                "subject": doc.subject_key or doc.doc_id,
                "aid": actor_id,
                "eseq": claim_seq,
            },
        )
        conn.execute(
            text(
                "INSERT INTO core.claim_versions (claim_version_id, claim_id, scope_id, "
                " version_no, content_text, content_json, valid_range, language, "
                " content_hash, change_reason, based_on_version_id, event_seq, recorded_at) "
                "VALUES (:cvid, :cid, :sid, 1, :content, CAST(:cjson AS jsonb), "
                + _range_sql(doc.valid_lower, doc.valid_upper)
                + ", 'zh', :hash, 'init', NULL, :eseq, now())"
            ),
            {
                "cvid": claim_version_id,
                "cid": claim_id,
                "sid": sid,
                "content": doc.text,
                "cjson": json.dumps(content_json, ensure_ascii=False),
                "hash": sha256_hex(doc.text),
                "eseq": cv_seq,
            },
        )
        conn.execute(
            text(
                "INSERT INTO core.evidence_links (evidence_link_id, link_group_id, "
                " previous_link_id, claim_version_id, segment_id, scope_id, polarity, "
                " directness, evidence_role, assertion_status, source_group_id, "
                " rationale_json, observed_at, event_seq, recorded_at) "
                "VALUES (:lid, :gid, NULL, :cvid, :seg, :sid, 'supports', 'direct', "
                " 'observation', 'active', NULL, '{}'::jsonb, now(), :eseq, now())"
            ),
            {
                "lid": _deterministic_id("link", doc.doc_id),
                "gid": _deterministic_id("link_group", doc.doc_id),
                "cvid": claim_version_id,
                "seg": segment_id,
                "sid": sid,
                "eseq": link_seq,
            },
        )
        _event_sql(
            conn,
            event_seq=claim_seq,
            aggregate_type="claim",
            aggregate_id=str(claim_id),
            scope_id=sid,
            actor_id=actor_id,
        )
        _event_sql(
            conn,
            event_seq=cv_seq,
            aggregate_type="claim_version",
            aggregate_id=str(claim_version_id),
            scope_id=sid,
            actor_id=actor_id,
        )
        _event_sql(
            conn,
            event_seq=link_seq,
            aggregate_type="evidence_link",
            aggregate_id=str(_deterministic_id("link", doc.doc_id)),
            scope_id=sid,
            actor_id=actor_id,
        )

        conn.execute(
            text(
                "INSERT INTO projection.search_documents "
                "(projection_version, search_document_id, scope_id, target_type, target_id, "
                " target_version_id, content_text, normalized_text, lexical_vector, "
                " tokenizer_version, algorithm_identity, source_segment_id, "
                " availability_status, valid_range, recorded_at, last_event_seq) "
                "VALUES (:pv, :sdid, :sid, 'claim', :cid, :cvid, :content, "
                " :normalized, to_tsvector('simple', :normalized), :tokv, :alg, NULL, "
                " 'active', "
                + _range_sql(doc.valid_lower, doc.valid_upper)
                + ", now(), :eseq)"
            ),
            {
                "pv": BENCH_PROJECTION_VERSION,
                "sdid": _deterministic_id("sdoc_claim", doc.doc_id),
                "sid": sid,
                "cid": claim_id,
                "cvid": claim_version_id,
                "content": doc.text,
                "normalized": normalized,
                "tokv": tokenizer_version,
                "alg": lexical_identity,
                "eseq": cv_seq,
            },
        )
        conn.execute(
            text(
                "INSERT INTO projection.embeddings "
                "(projection_version, embedding_id, scope_id, target_type, target_id, "
                " target_version_id, source_segment_id, embedding_model, model_revision, "
                " dimensions, normalization_version, vector, content_hash, last_event_seq, "
                " created_at) "
                "VALUES (:pv, :eid, :sid, 'claim', :cid, :cvid, :seg, :emodel, "
                " :mrev, :dims, :normv, CAST(:vec AS vector), :hash, :eseq, now())"
            ),
            {
                "pv": BENCH_PROJECTION_VERSION,
                "eid": _deterministic_id("emb_claim", doc.doc_id),
                "sid": sid,
                "cid": claim_id,
                "cvid": claim_version_id,
                "seg": segment_id,
                "emodel": identity.embedding_model,
                "mrev": identity.model_revision,
                "dims": identity.dimensions,
                "normv": identity.normalization_version,
                "vec": vector_text,
                "hash": sha256_hex(doc.text),
                "eseq": cv_seq,
            },
        )
        seeded.claim_version_to_doc[str(claim_version_id)] = doc.doc_id
        seeded.doc_to_claim_version[doc.doc_id] = str(claim_version_id)

    # Tombstone samples: documents listed in expected_filtered receive tombstones (§6.10)
    tombstoned: set[str] = set()
    for query in corpus.queries:
        tombstoned.update(query.expected_filtered)
    for doc_id in sorted(tombstoned):
        seq += 1
        segment_token = str(_deterministic_id("segment", doc_id))
        conn.execute(
            text(
                "INSERT INTO core.tombstones (tombstone_id, scope_id, target_type, "
                " target_token, deletion_type, deleted_at, deletion_request_id, event_seq) "
                "VALUES (:tid, :sid, 'artifact_segment', :token, 'target', now(), "
                " :rid, :eseq)"
            ),
            {
                "tid": _deterministic_id("tombstone", doc_id),
                "sid": sid,
                "token": segment_token,
                "rid": _deterministic_id("deletion_request", doc_id),
                "eseq": seq,
            },
        )
        claim_token = str(_deterministic_id("claim", doc_id))
        seq += 1
        conn.execute(
            text(
                "INSERT INTO core.tombstones (tombstone_id, scope_id, target_type, "
                " target_token, deletion_type, deleted_at, deletion_request_id, event_seq) "
                "VALUES (:tid, :sid, 'claim', :token, 'claim', now(), :rid, :eseq)"
            ),
            {
                "tid": _deterministic_id("tombstone_claim", doc_id),
                "sid": sid,
                "token": claim_token,
                "rid": _deterministic_id("deletion_request", doc_id),
                "eseq": seq,
            },
        )
        seeded.tombstoned_docs.add(doc_id)

    # Ledger and projection checkpoints (serving): unified watermark (§7.5)
    seeded.max_event_seq = seq
    conn.execute(
        text(
            "INSERT INTO ops.ledger_checkpoints (checkpoint_name, "
            " last_committed_event_seq, updated_at) VALUES ('canonical', :seq, now())"
        ),
        {"seq": seq},
    )
    for name in ("current_belief", "search_documents", "embeddings", "graph_edges"):
        conn.execute(
            text(
                "INSERT INTO ops.projection_checkpoints (projection_name, "
                " projection_version, last_event_seq, last_event_id, status, build_id, "
                " source_schema_version, algorithm_identity_json, started_at, updated_at, "
                " completed_at, validation_json) "
                "VALUES (:name, :pv, :seq, NULL, 'serving', :bid, 'bench-v1', "
                " '{}'::jsonb, now(), now(), now(), '{}'::jsonb)"
            ),
            {"name": name, "pv": BENCH_PROJECTION_VERSION, "seq": seq, "bid": uuid.uuid4()},
        )
    return seeded


def _doc_retrieved_ids(package: Any, seeded: SeededIds) -> tuple[set[str], set[str], set[str]]:
    """Map package contents to `(item_docs, conflict_docs, all_referenced_docs)`."""
    item_docs: set[str] = set()
    conflict_docs: set[str] = set()
    all_docs: set[str] = set()
    for item in package.items:
        if item.claim_version_id and item.claim_version_id in seeded.claim_version_to_doc:
            doc_id = seeded.claim_version_to_doc[item.claim_version_id]
            item_docs.add(doc_id)
            all_docs.add(doc_id)
        for prov in item.provenance:
            if prov.segment_id and prov.segment_id in seeded.segment_to_doc:
                doc_id = seeded.segment_to_doc[prov.segment_id]
                item_docs.add(doc_id)
                all_docs.add(doc_id)
    for conflict in package.conflicts:
        for vid in conflict.claim_version_ids:
            if vid in seeded.claim_version_to_doc:
                doc_id = seeded.claim_version_to_doc[vid]
                conflict_docs.add(doc_id)
                all_docs.add(doc_id)
    return item_docs, conflict_docs, all_docs


def _explainable(item: Any) -> bool:
    return bool(item.selection_reason) and (bool(item.provenance) or item.unverified_inference)


def run_benchmark(
    service: Any,
    corpus: BenchmarkCorpus,
    seeded: SeededIds,
    *,
    vector_index_mode: str = "exact_scan",
) -> dict[str, Any]:
    """Run full benchmark (§19.5): recall per query -> metrics -> report dict (persisted as JSON)."""
    per_query: list[dict[str, Any]] = []
    explainable_items = 0
    total_items = 0
    latency_ms_all: list[float] = []

    for query in corpus.queries:
        started = time.monotonic()
        package = service.recall(
            RecallRequest(
                scope_id=seeded.scope_id,
                query=query.query,
                query_type=query.query_type,
                world_as_of=(
                    datetime.fromisoformat(query.world_as_of) if query.world_as_of else None
                ),
            )
        )
        latency_ms = (time.monotonic() - started) * 1000
        latency_ms_all.append(latency_ms)
        item_docs, conflict_docs, all_docs = _doc_retrieved_ids(package, seeded)

        expected_key = set(query.expected_key)
        expected_counter = set(query.expected_counterevidence)
        expected_conflict = set(query.expected_conflict)
        expected_filtered = set(query.expected_filtered)

        key_recall = (
            len(item_docs & expected_key) / len(expected_key) if expected_key else None
        )
        counter_recall = (
            len(all_docs & expected_counter) / len(expected_counter)
            if expected_counter
            else None
        )
        conflict_recall = (
            len((item_docs | conflict_docs) & expected_conflict) / len(expected_conflict)
            if expected_conflict
            else None
        )
        visible = expected_key | expected_counter | expected_conflict
        post_filter_recall = len(all_docs & visible) / len(visible) if visible else None
        filtered_leaks = sorted(all_docs & expected_filtered)
        for item in package.items:
            total_items += 1
            if _explainable(item):
                explainable_items += 1

        per_query.append(
            {
                "query_id": query.query_id,
                "category": query.category,
                "query": query.query,
                "key_evidence_recall": key_recall,
                "counterevidence_recall": counter_recall,
                "conflict_recall": conflict_recall,
                "post_filter_true_recall": post_filter_recall,
                "filtered_leak_count": len(filtered_leaks),
                "filtered_leaks": filtered_leaks,
                "item_count": len(package.items),
                "latency_ms": round(latency_ms, 3),
                "degraded_capabilities": list(package.degraded_capabilities),
            }
        )

    def _mean(values: list[float]) -> float:
        return round(sum(values) / len(values), 4) if values else 1.0

    key_vals = [
        float(q["key_evidence_recall"])
        for q in per_query
        if q["key_evidence_recall"] is not None
    ]
    counter_vals = [
        float(q["counterevidence_recall"])
        for q in per_query
        if q["counterevidence_recall"] is not None
    ]
    conflict_vals = [
        float(q["conflict_recall"]) for q in per_query if q["conflict_recall"] is not None
    ]
    post_filter_vals = [
        float(q["post_filter_true_recall"])
        for q in per_query
        if q["post_filter_true_recall"] is not None
    ]
    metrics = {
        "key_evidence_recall": _mean(key_vals),
        "counterevidence_recall": _mean(counter_vals),
        "conflict_recall": _mean(conflict_vals),
        "post_filter_true_recall": _mean(post_filter_vals),
        "explainability_rate": (
            round(explainable_items / total_items, 4) if total_items else 1.0
        ),
    }
    thresholds = corpus.thresholds.to_json()
    threshold_results = {
        "key_evidence_recall": metrics["key_evidence_recall"]
        >= corpus.thresholds.min_key_evidence_recall,
        "counterevidence_recall": metrics["counterevidence_recall"]
        >= corpus.thresholds.min_counterevidence_recall,
        "conflict_recall": metrics["conflict_recall"] >= corpus.thresholds.min_conflict_recall,
        "post_filter_true_recall": metrics["post_filter_true_recall"]
        >= corpus.thresholds.min_post_filter_true_recall,
        "explainability_rate": metrics["explainability_rate"]
        >= corpus.thresholds.min_explainability_rate,
    }
    return {
        "benchmark_version": corpus.version,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "doc_count": len(corpus.docs),
        "query_count": len(corpus.queries),
        "vector_index_mode": vector_index_mode,
        "metrics": metrics,
        "thresholds": thresholds,
        "threshold_results": threshold_results,
        "all_thresholds_passed": all(threshold_results.values()),
        "filtered_leak_total": sum(q["filtered_leak_count"] for q in per_query),
        "latency_ms_mean": round(sum(latency_ms_all) / len(latency_ms_all), 3)
        if latency_ms_all
        else 0.0,
        "items_per_query_mean": round(total_items / len(per_query), 3) if per_query else 0.0,
        "per_query": per_query,
    }


def write_report(path: Path, report: dict[str, Any]) -> Path:
    """Write benchmark report JSON (§19.5: includes sample counts and failures; never keep best-only)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8"
    )
    return path


__all__ = [
    "BENCHMARK_VERSION",
    "BENCH_PROJECTION_VERSION",
    "CATEGORY_CONFLICT",
    "CATEGORY_COUNTEREVIDENCE",
    "CATEGORY_ENGLISH_TERM",
    "CATEGORY_LONG_FRAGMENT",
    "CATEGORY_MIXED_ENTITY",
    "CATEGORY_NEGATION",
    "CATEGORY_NUMBER",
    "CATEGORY_PROPER_NOUN",
    "BenchmarkCorpus",
    "BenchmarkDoc",
    "BenchmarkQuery",
    "BenchmarkThresholds",
    "SeededIds",
    "run_benchmark",
    "seed_benchmark",
    "write_report",
]
