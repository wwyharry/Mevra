"""CLI command layer (Design Spec §3.1 packaging/entrypoint, §3.6 lifecycle & graceful shutdown).

All operational commands are exposed via the `console_scripts` entry point `agent-memory`
(pyproject.toml) with no Unix-only shell wrapper scripts; operational logic is written
entirely in Python for consistent behavior across all three platforms.
"""
