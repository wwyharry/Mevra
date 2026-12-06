"""Outcome adapters (Design Spec §11.3): deterministic-first, with model assistance only for ambiguous
outcomes.

- Deterministic adapters take priority: local tests, numeric comparison, explicit tool
  results, human annotations, and cited document fields (Design Spec §11.3); pure
  functions safe to run outside transactions;
- Model-assisted adapter (`model_assisted`) is restricted to ambiguous outcome
  classification and must retain quoted snippets, rubric version, and an undecidable
  option (Design Spec §11.3); model calls must never run inside a DB transaction
  (INV-016, callers must invoke `evaluate` outside transactions);
- Adapter output includes at least `outcome_status`, result value, evidence snippets,
  observed timestamp, external event key, and adapter version (Design Spec §11.3).

This module does not touch the database: pure adapter logic; `judgment/outcomes.py`
handles persistence and deduplication.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol, Sequence

from agent_memory.domain.enums import OutcomeStatus
from agent_memory.domain.errors import ValidationError
from agent_memory.domain.ports import ModelGateway

#: Adapter kinds (Design Spec §11.3: deterministic-first)
ADAPTER_KIND_DETERMINISTIC = "deterministic"
ADAPTER_KIND_MODEL_ASSISTED = "model_assisted"

#: Model-assisted rubric version (versioned scoring mapping; upgrades preserve prior provenance)
MODEL_RUBRIC_VERSION = "outcome-rubric-v1"
#: Model-assisted structured output schema / prompt version (Design Spec §5.5 provenance)
MODEL_SCHEMA_VERSION = "outcome-classify-v1"
MODEL_PROMPT_VERSION = "outcome-classify-p1"

#: Model-assisted task name
MODEL_TASK = "outcome_classify"


@dataclass(frozen=True, slots=True)
class AdapterVerdict:
    """Adapter verdict (Design Spec §11.3: status, value, snippets, external key, version)."""

    outcome_status: OutcomeStatus
    #: Result value / score / failure reason (written to outcome_value_json)
    result_value: dict[str, Any]
    #: Quoted evidence snippets (mandatory for model-assisted; provided when available for deterministic)
    evidence_snippets: tuple[str, ...] = ()
    #: Rubric version (mandatory for model-assisted; defaults to adapter_version for deterministic)
    rubric_version: str = ""
    #: Whether the rubric offers an "undecidable" option (must be True for model-assisted)
    undecidable_option: bool = False
    #: Whether the undecidable option was selected on this evaluation
    undecidable_used: bool = False
    adapter_key: str = ""
    adapter_version: str = ""
    #: Suggested external event key (used when caller omits external_event_key)
    external_event_key: str | None = None
    notes: tuple[str, ...] = field(default_factory=tuple)

    def to_artifact_json(self) -> dict[str, Any]:
        """Serialize adapter artifact for `outcome_value_json` (auditable and replayable)."""
        return {
            "adapter_key": self.adapter_key,
            "adapter_version": self.adapter_version,
            "rubric_version": self.rubric_version,
            "evidence_snippets": list(self.evidence_snippets),
            "undecidable_option": self.undecidable_option,
            "undecidable_used": self.undecidable_used,
            "verdict_status": self.outcome_status.value,
            "notes": list(self.notes),
        }


class OutcomeAdapter(Protocol):
    """Outcome adapter protocol (Design Spec §11.3). `evaluate` must run outside DB transactions (INV-016)."""

    key: str
    kind: str
    adapter_version: str

    def evaluate(
        self,
        *,
        metric_json: dict[str, Any],
        result: dict[str, Any],
        model_gateway: ModelGateway | None = None,
    ) -> AdapterVerdict: ...


# --------------------------------------------------------------------------- #
# Deterministic adapters
# --------------------------------------------------------------------------- #
def _require_number(value: Any, *, field_name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValidationError(
            f"result.{field_name} must be numeric", context={"field_name": field_name}
        )
    return float(value)


class NumericCompareAdapter:
    """Numeric comparison: compares observed value against threshold (Design Spec §11.3
    deterministic-first).
    """

    key = "numeric_compare"
    kind = ADAPTER_KIND_DETERMINISTIC
    adapter_version = "numeric-compare-v1"

    def evaluate(
        self,
        *,
        metric_json: dict[str, Any],
        result: dict[str, Any],
        model_gateway: ModelGateway | None = None,
    ) -> AdapterVerdict:
        if "observed" not in result:
            return _verdict(self, OutcomeStatus.INCONCLUSIVE, {}, note="missing_observed_value")
        observed = _require_number(result["observed"], field_name="observed")
        threshold = metric_json.get("threshold")
        if threshold is None:
            raise ValidationError("metric_json.threshold is required for numeric_compare")
        threshold_f = _require_number(threshold, field_name="metric_json.threshold")
        comparison = str(metric_json.get("comparison", "gte"))
        tolerance = float(metric_json.get("tolerance") or 0.0)
        status = _compare(observed, threshold_f, comparison)
        if status is OutcomeStatus.MISS and tolerance > 0:
            delta = abs(observed - threshold_f)
            if delta <= tolerance:
                status = OutcomeStatus.PARTIAL
        value = {
            "observed": observed,
            "threshold": threshold_f,
            "comparison": comparison,
            "unit": metric_json.get("unit"),
        }
        return _verdict(self, status, value, external_key=f"num:{comparison}:{observed}")


class LocalTestAdapter:
    """Local test adapter: pass / fail / partial pass (Design Spec §11.3 deterministic-first)."""

    key = "local_test"
    kind = ADAPTER_KIND_DETERMINISTIC
    adapter_version = "local-test-v1"

    def evaluate(
        self,
        *,
        metric_json: dict[str, Any],
        result: dict[str, Any],
        model_gateway: ModelGateway | None = None,
    ) -> AdapterVerdict:
        if "passed" in result:
            status = OutcomeStatus.HIT if bool(result["passed"]) else OutcomeStatus.MISS
        elif "total" in result and "failed" in result:
            total = int(result["total"])
            failed = int(result["failed"])
            if total <= 0:
                status = OutcomeStatus.INCONCLUSIVE
            elif failed == 0:
                status = OutcomeStatus.HIT
            elif failed >= total:
                status = OutcomeStatus.MISS
            else:
                status = OutcomeStatus.PARTIAL
        else:
            return _verdict(self, OutcomeStatus.INCONCLUSIVE, {}, note="missing_test_result")
        value = {k: result[k] for k in ("passed", "total", "failed", "report_ref") if k in result}
        return _verdict(self, status, value, external_key=f"test:{result.get('report_ref', '')}")


class ToolResultAdapter:
    """Explicit tool result adapter: success / failure / inconclusive (Design Spec §11.3
    deterministic-first).
    """

    key = "tool_result"
    kind = ADAPTER_KIND_DETERMINISTIC
    adapter_version = "tool-result-v1"

    def evaluate(
        self,
        *,
        metric_json: dict[str, Any],
        result: dict[str, Any],
        model_gateway: ModelGateway | None = None,
    ) -> AdapterVerdict:
        tool_status = str(result.get("tool_status", "")).lower()
        mapping = {
            "success": OutcomeStatus.HIT,
            "ok": OutcomeStatus.HIT,
            "failure": OutcomeStatus.MISS,
            "failed": OutcomeStatus.MISS,
            "error": OutcomeStatus.INCONCLUSIVE,
            "timeout": OutcomeStatus.INCONCLUSIVE,
            "unknown": OutcomeStatus.INCONCLUSIVE,
        }
        if tool_status not in mapping:
            return _verdict(self, OutcomeStatus.INCONCLUSIVE, {}, note="unknown_tool_status")
        value = {
            "tool_status": tool_status,
            "output_summary": result.get("output_summary"),
        }
        return _verdict(self, mapping[tool_status], value, external_key=f"tool:{tool_status}")


class HumanAnnotationAdapter:
    """Human annotation adapter: label directly determines outcome; quote required (Design Spec §11.3)."""

    key = "human_annotation"
    kind = ADAPTER_KIND_DETERMINISTIC
    adapter_version = "human-annotation-v1"

    def evaluate(
        self,
        *,
        metric_json: dict[str, Any],
        result: dict[str, Any],
        model_gateway: ModelGateway | None = None,
    ) -> AdapterVerdict:
        label = result.get("label")
        if label is None:
            raise ValidationError("human_annotation requires result.label")
        status = OutcomeStatus.safe_parse(str(label))
        quote = str(result.get("quote") or "")
        if not quote.strip():
            raise ValidationError(
                "human_annotation requires result.quote (quoted evidence snippet is mandatory)"
            )
        value = {"label": status.value, "annotator": result.get("annotator")}
        return _verdict(
            self,
            status,
            value,
            snippets=(quote,),
            external_key=f"human:{result.get('annotator', '')}:{status.value}",
        )


class DocumentFieldAdapter:
    """Cited document field adapter: compares field value to threshold; citation required (Design Spec
    §11.3).
    """

    key = "document_field"
    kind = ADAPTER_KIND_DETERMINISTIC
    adapter_version = "document-field-v1"

    def evaluate(
        self,
        *,
        metric_json: dict[str, Any],
        result: dict[str, Any],
        model_gateway: ModelGateway | None = None,
    ) -> AdapterVerdict:
        citation = str(result.get("source_citation") or "")
        if not citation.strip():
            raise ValidationError(
                "document_field requires result.source_citation (provenance citation is mandatory)"
            )
        quote = str(result.get("quote") or citation)
        if "field_value" not in result:
            return _verdict(
                self, OutcomeStatus.INCONCLUSIVE, {}, snippets=(quote,), note="missing_field_value"
            )
        observed = _require_number(result["field_value"], field_name="field_value")
        threshold = metric_json.get("threshold")
        if threshold is None:
            status = (
                OutcomeStatus.HIT if result.get("field_matches_expected") else OutcomeStatus.MISS
            )
            value = {"field_value": observed, "expected": metric_json.get("expected")}
        else:
            comparison = str(metric_json.get("comparison", "gte"))
            threshold_f = _require_number(threshold, field_name="threshold")
            status = _compare(observed, threshold_f, comparison)
            value = {"field_value": observed, "threshold": threshold, "comparison": comparison}
        value["source_citation"] = citation
        return _verdict(self, status, value, snippets=(quote,), external_key=f"doc:{citation}")


class DeterministicUmbrellaAdapter:
    """`deterministic` umbrella entry point (default DTO adapter_key): dispatches by `metric_json.method`."""

    key = "deterministic"
    kind = ADAPTER_KIND_DETERMINISTIC
    adapter_version = "deterministic-umbrella-v1"

    def evaluate(
        self,
        *,
        metric_json: dict[str, Any],
        result: dict[str, Any],
        model_gateway: ModelGateway | None = None,
    ) -> AdapterVerdict:
        method = str(metric_json.get("method") or "numeric_compare")
        if method == "human_annotation":
            return HumanAnnotationAdapter().evaluate(
                metric_json=metric_json, result=result, model_gateway=model_gateway
            )
        if method == "local_test":
            return LocalTestAdapter().evaluate(
                metric_json=metric_json, result=result, model_gateway=model_gateway
            )
        if method == "tool_result":
            return ToolResultAdapter().evaluate(
                metric_json=metric_json, result=result, model_gateway=model_gateway
            )
        if method == "document_field":
            return DocumentFieldAdapter().evaluate(
                metric_json=metric_json, result=result, model_gateway=model_gateway
            )
        return NumericCompareAdapter().evaluate(
            metric_json=metric_json, result=result, model_gateway=model_gateway
        )


# --------------------------------------------------------------------------- #
# Model-assisted adapter
# --------------------------------------------------------------------------- #
class ModelAssistedAdapter:
    """Model-assisted classification (Design Spec §11.3): retains quotes, rubric version, and undecidable
    option.

    `evaluate` invokes `ModelGateway`; callers must ensure invocation occurs outside DB
    transactions (INV-016). Restricted to ambiguous outcomes: uncertain results must take
    the undecidable option (`inconclusive`) rather than silently guessing hit/miss.
    """

    key = "model_assisted"
    kind = ADAPTER_KIND_MODEL_ASSISTED
    adapter_version = "model-assisted-v1"

    def evaluate(
        self,
        *,
        metric_json: dict[str, Any],
        result: dict[str, Any],
        model_gateway: ModelGateway | None = None,
    ) -> AdapterVerdict:
        quotes = [str(q) for q in (result.get("quotes") or []) if str(q).strip()]
        result_text = str(result.get("result_text") or "")
        if not quotes:
            # Evidence snippets must come from the source material (Design Spec §11.3); model cannot
            # fabricate provenance
            raise ValidationError(
                "model_assisted requires result.quotes (quoted evidence snippets are mandatory)"
            )
        if model_gateway is None:
            raise ValidationError("model_assisted adapter requires a model gateway")
        model_result = model_gateway.extract_structured(
            task=MODEL_TASK,
            input_text=result_text or "\n".join(quotes),
            schema_version=MODEL_SCHEMA_VERSION,
            prompt_version=MODEL_PROMPT_VERSION,
        )
        data = model_result.data if isinstance(model_result.data, dict) else {}
        undecidable = bool(data.get("undecidable"))
        raw_status = data.get("outcome_status")
        if undecidable or raw_status is None or not model_result.parse_ok:
            status = OutcomeStatus.INCONCLUSIVE
            undecidable_used = True
        else:
            status = OutcomeStatus.safe_parse(str(raw_status))
            undecidable_used = False
        # Model quotes must ground in source material (no fabricated citations); preserve input quotes
        model_quote = str(data.get("quote") or "").strip()
        snippets = tuple(quotes)
        if model_quote and model_quote not in quotes:
            snippets = (*quotes, model_quote)
        value = {
            "result_text": result_text,
            "model_identity": model_result.model_identity,
            "prompt_version": model_result.prompt_version,
            "input_hash": model_result.input_hash,
            "output_schema_version": model_result.output_schema_version,
            "raw_response_ref": model_result.raw_response_ref,
            "parse_ok": model_result.parse_ok,
            "model_notes": data.get("notes"),
        }
        return AdapterVerdict(
            outcome_status=status,
            result_value=value,
            evidence_snippets=snippets,
            rubric_version=MODEL_RUBRIC_VERSION,
            undecidable_option=True,
            undecidable_used=undecidable_used,
            adapter_key=self.key,
            adapter_version=self.adapter_version,
            notes=("model_assisted",),
        )


# --------------------------------------------------------------------------- #
# Registry
# --------------------------------------------------------------------------- #
_ADAPTERS: dict[str, OutcomeAdapter] = {
    adapter.key: adapter
    for adapter in (
        DeterministicUmbrellaAdapter(),
        NumericCompareAdapter(),
        LocalTestAdapter(),
        ToolResultAdapter(),
        HumanAnnotationAdapter(),
        DocumentFieldAdapter(),
        ModelAssistedAdapter(),
    )
}


def get_adapter(key: str) -> OutcomeAdapter:
    """Look up adapter by `adapter_key`; raises VALIDATION_FAILED on unknown keys (Design Spec §5.4)."""
    adapter = _ADAPTERS.get(key)
    if adapter is None:
        raise ValidationError(
            "unknown outcome adapter_key",
            context={"adapter_key": key, "known": sorted(_ADAPTERS)},
        )
    return adapter


def adapter_keys() -> tuple[str, ...]:
    return tuple(sorted(_ADAPTERS))


# --------------------------------------------------------------------------- #
# Internal
# --------------------------------------------------------------------------- #
def _compare(observed: float, threshold: float, comparison: str) -> OutcomeStatus:
    if comparison == "gte":
        return OutcomeStatus.HIT if observed >= threshold else OutcomeStatus.MISS
    if comparison == "lte":
        return OutcomeStatus.HIT if observed <= threshold else OutcomeStatus.MISS
    if comparison == "eq":
        return OutcomeStatus.HIT if observed == threshold else OutcomeStatus.MISS
    if comparison == "between":
        raise ValidationError("comparison 'between' requires metric_json.lower/upper")
    raise ValidationError("unknown comparison", context={"comparison": comparison})


def _verdict(
    adapter: OutcomeAdapter,
    status: OutcomeStatus,
    value: dict[str, Any],
    *,
    snippets: Sequence[str] = (),
    note: str | None = None,
    external_key: str | None = None,
) -> AdapterVerdict:
    return AdapterVerdict(
        outcome_status=status,
        result_value=dict(value),
        evidence_snippets=tuple(snippets),
        rubric_version=adapter.adapter_version,
        undecidable_option=False,
        undecidable_used=status is OutcomeStatus.INCONCLUSIVE,
        adapter_key=adapter.key,
        adapter_version=adapter.adapter_version,
        external_event_key=external_key,
        notes=(note,) if note else (),
    )


__all__ = [
    "ADAPTER_KIND_DETERMINISTIC",
    "ADAPTER_KIND_MODEL_ASSISTED",
    "MODEL_PROMPT_VERSION",
    "MODEL_RUBRIC_VERSION",
    "MODEL_SCHEMA_VERSION",
    "AdapterVerdict",
    "DeterministicUmbrellaAdapter",
    "DocumentFieldAdapter",
    "HumanAnnotationAdapter",
    "LocalTestAdapter",
    "ModelAssistedAdapter",
    "NumericCompareAdapter",
    "OutcomeAdapter",
    "ToolResultAdapter",
    "adapter_keys",
    "get_adapter",
]
