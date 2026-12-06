"""CLI DSN 归一回归测试（/code-review 发现的 db init 缺陷）。

覆盖：
- `_libpq_url` 逐组件百分号编码（空格不能渲染为 `+`，libpq 不解码 `+`）；
- `_libpq_url` 去掉 SQLAlchemy 驱动后缀（psycopg.connect 不接受 `+psycopg`）；
- `_normalize_dsn` 统一 psycopg3 驱动。
"""

from __future__ import annotations

import psycopg.conninfo
from sqlalchemy.engine import make_url

from agent_memory.cli.commands_db import _libpq_url, _normalize_dsn


def test_libpq_url_roundtrip_parses_with_spaces() -> None:
    url = make_url(
        "postgresql+psycopg://user:correct horse battery staple@127.0.0.1:5432/my db"
    )
    conninfo = _libpq_url(url)
    # pg 连接串可被 libpq 解析回原值（空格经 %20 编码）
    parsed = psycopg.conninfo.conninfo_to_dict(conninfo)
    assert parsed["user"] == "user"
    assert parsed["password"] == "correct horse battery staple"
    assert parsed["dbname"] == "my db"
    assert "+psycopg" not in conninfo


def test_libpq_url_strips_driver_and_defaults_host() -> None:
    url = make_url("postgresql+psycopg://u:p@localhost:5432/app")
    conninfo = _libpq_url(url)
    assert conninfo.startswith("postgresql://")
    assert "localhost:5432/app" in conninfo
    assert "u:p@" in conninfo


def test_libpq_url_encodes_query_values() -> None:
    url = make_url(
        "postgresql+psycopg://u:p@127.0.0.1:5432/app?options=-c%20search_path=a%20b"
    )
    conninfo = _libpq_url(url)
    assert "+" not in conninfo  # 空格不渲染为 +
    parsed = psycopg.conninfo.conninfo_to_dict(conninfo)
    assert parsed.get("options") == "-c search_path=a b"


def test_normalize_dsn_adds_psycopg_driver() -> None:
    assert _normalize_dsn("postgresql://u:p@h/db") == "postgresql+psycopg://u:p@h/db"
    assert _normalize_dsn("postgresql+psycopg://u:p@h/db") == "postgresql+psycopg://u:p@h/db"
