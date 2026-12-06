# Contributing to Mevra

Thank you for your interest in contributing to **Mevra**!

## Engineering Principles

Before submitting a PR, please review our core invariants in [docs/design/ARCHITECTURE_EN.md](docs/design/ARCHITECTURE_EN.md) and [docs/ACCEPTANCE.md](docs/ACCEPTANCE.md):

1. **Strict Layer Boundaries**: `domain/` must have zero dependencies on outer layers (`infrastructure`, `api`, `cli`, `workers`). `api/` and `cli/` delegate all business logic to `application/`.
2. **No Model Calls Inside DB Transactions (INV-016)**: External LLM/Embedding calls must always execute outside database transactions (read → compute → write separation).
3. **Capability Honesty**: Never claim a feature or benchmark gain without reproducible tests and pre-registered criteria. Negative results are documented honestly (see `docs/adr/0015-bm25-variant-decision.md`).
4. **Cross-Platform Hygiene**: Keep LF line endings (`UTF-8`), use Python scripts instead of bash-only maintenance paths, and avoid OS-specific filesystem assumptions outside `platform/`.

## Local Development Setup

```bash
python3 -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -e ".[dev]"

# Start PostgreSQL 17 + pgvector
docker compose -f deploy/compose.yaml up -d postgres

# Run fast unit / contract / platform tests (no DB required)
pytest tests/unit tests/contract tests/platform

# Run full suite (requires PostgreSQL + pgvector)
export AGENT_MEMORY_TEST_DSN=postgresql+psycopg://agent_memory_migrator:agent_memory_dev@127.0.0.1:5432/agent_memory_test
pytest
```

## Lint & Type Checks

```bash
ruff check --select F,E src tests
mypy src/mevra src/agent_memory
```

## Submitting a Pull Request

- Keep PRs focused and well-scoped.
- Add or update unit/integration tests for any behavioral change.
- For architectural changes, include a short ADR under `docs/adr/`.
- Ensure `ruff check src tests` and relevant `pytest` suites pass before requesting review.
