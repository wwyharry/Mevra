"""结构化日志单元测试（文档 18.1：正文过滤、correlation/causation 传递）。

重点：
- log_content_disabled=True 时过滤 payload/content 正文字段；
- 密钥/凭据字段始终过滤，定位字段（fence_token 等）永不过滤；
- bind_correlation 用 contextvars 传递 correlation_id/causation_id，退出后恢复。
"""

from __future__ import annotations

import io
import json

from agent_memory.observability.logging import (
    REDACTED,
    LogConfig,
    StructuredLogger,
    bind_correlation,
    current_causation_id,
    current_correlation_id,
    filter_fields,
    get_logger,
)


def _make_logger(**config_kwargs: object) -> tuple[StructuredLogger, io.StringIO]:
    stream = io.StringIO()
    config = LogConfig(stream=stream, **config_kwargs)  # type: ignore[arg-type]
    return StructuredLogger(component="test-component", config=config), stream


def _last_json(stream: io.StringIO) -> dict:
    return json.loads(stream.getvalue().strip().splitlines()[-1])


class TestContentFiltering:
    """正文与密钥过滤（文档 18.1：默认不输出正文与密钥）。"""

    def test_payload_and_content_filtered_by_default(self) -> None:
        logger, stream = _make_logger()  # 默认 log_content_disabled=True
        logger.info("capture", "ok", payload="原始文档正文", content="秘密内容", content_hash="abc")
        record = _last_json(stream)
        assert record["payload"] == REDACTED
        assert record["content"] == REDACTED
        assert "原始文档正文" not in stream.getvalue()
        assert "秘密内容" not in stream.getvalue()
        # 非正文字段保留
        assert record["content_hash"] == "abc"

    def test_content_allowed_when_filter_disabled(self) -> None:
        logger, stream = _make_logger(log_content_disabled=False)
        logger.info("debug_view", "ok", payload="受控调试视图正文")
        record = _last_json(stream)
        assert record["payload"] == "受控调试视图正文"

    def test_secrets_always_filtered(self) -> None:
        for disabled in (True, False):
            logger, stream = _make_logger(log_content_disabled=disabled)
            logger.info(
                "model_call",
                "ok",
                api_key="sk-123",
                password="pw",
                dsn="postgresql://user:pass@host/db",
            )
            record = _last_json(stream)
            assert record["api_key"] == REDACTED
            assert record["password"] == REDACTED
            assert record["dsn"] == REDACTED
            assert "sk-123" not in stream.getvalue()
            assert "pass@host" not in stream.getvalue()

    def test_locating_fields_never_filtered(self) -> None:
        logger, stream = _make_logger()
        logger.info(
            "job_attempt",
            "ok",
            event_seq=7,
            job_id="job-1",
            attempt_id="att-1",
            fence_token=42,
            proposal_id="prop-1",
        )
        record = _last_json(stream)
        assert record["event_seq"] == 7
        assert record["job_id"] == "job-1"
        assert record["attempt_id"] == "att-1"
        assert record["fence_token"] == 42
        assert record["proposal_id"] == "prop-1"

    def test_filter_fields_direct(self) -> None:
        out = filter_fields(
            {"payload": "x", "api_key": "y", "fence_token": 9, "note": "z"},
            log_content_disabled=True,
        )
        assert out == {"payload": REDACTED, "api_key": REDACTED, "fence_token": 9, "note": "z"}


class TestCorrelation:
    """correlation_id / causation_id 用 contextvars 传递（文档 18.1）。"""

    def test_bind_correlation_sets_context(self) -> None:
        assert current_correlation_id() is None
        with bind_correlation("cid-1", causation_id="cause-1"):
            assert current_correlation_id() == "cid-1"
            assert current_causation_id() == "cause-1"
        assert current_correlation_id() is None
        assert current_causation_id() is None

    def test_nested_binding_restores_outer(self) -> None:
        with bind_correlation("outer"):
            with bind_correlation("inner", causation_id="outer"):
                assert current_correlation_id() == "inner"
                assert current_causation_id() == "outer"
            assert current_correlation_id() == "outer"
            assert current_causation_id() is None

    def test_log_records_carry_correlation(self) -> None:
        logger, stream = _make_logger()
        with bind_correlation("cid-42", causation_id="evt-7"):
            logger.info("commit", "ok", event_seq=1)
        logger.info("commit", "ok", event_seq=2)
        first, second = stream.getvalue().strip().splitlines()
        r1, r2 = json.loads(first), json.loads(second)
        assert r1["correlation_id"] == "cid-42"
        assert r1["causation_id"] == "evt-7"
        # 上下文退出后不再携带
        assert r2["correlation_id"] is None
        assert r2["causation_id"] is None

    def test_bind_restores_after_exception(self) -> None:
        with bind_correlation("cid-x"):
            try:
                raise RuntimeError("boom")
            except RuntimeError:
                pass
        assert current_correlation_id() is None


class TestRecordFormat:
    """统一字段与输出格式（时间、级别、组件、操作、结果；UTF-8）。"""

    def test_unified_fields_present(self) -> None:
        logger, stream = _make_logger()
        logger.warning("projection_catch_up", "lag", projection="search_document")
        record = _last_json(stream)
        assert set(record) >= {
            "time",
            "level",
            "component",
            "operation",
            "result",
            "correlation_id",
            "causation_id",
        }
        assert record["level"] == "WARNING"
        assert record["component"] == "test-component"
        assert record["operation"] == "projection_catch_up"
        assert record["result"] == "lag"
        assert record["projection"] == "search_document"

    def test_utf8_json_lines(self) -> None:
        logger, stream = _make_logger()
        logger.info("capture", "成功", note="中文备注")
        raw = stream.getvalue()
        assert raw.endswith("\n")
        record = json.loads(raw.strip())
        assert record["note"] == "中文备注"

    def test_level_filtering(self) -> None:
        logger, stream = _make_logger(level="WARNING")
        assert logger.debug("op", "ok") is None
        assert logger.info("op", "ok") is None
        assert logger.warning("op", "ok") is not None
        assert stream.getvalue().count("\n") == 1

    def test_kv_format(self) -> None:
        logger, stream = _make_logger(format="kv")
        with bind_correlation("cid-kv"):
            logger.info("op name", "ok", fence_token=3, note="带 空格")
        line = stream.getvalue().strip()
        assert line.startswith("time=")
        assert "level=INFO" in line
        assert "component=test-component" in line
        assert "correlation_id=cid-kv" in line
        assert "fence_token=3" in line
        assert 'note="带 空格"' in line

    def test_get_logger_uses_component(self) -> None:
        logger = get_logger("worker")
        assert logger.component == "worker"
