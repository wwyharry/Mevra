"""S1 isolated-instance shadow (Design Spec §14.1): local standalone PostgreSQL cluster.

Isolation strength: strongest (dedicated process and data directory, loopback-only
listener, read-only tools by default, no real side effects). Supports all risk gates
R0–R4 including adversarial suites. Implementation notes:

- Initializes an isolated data directory with `initdb` and starts it via `pg_ctl` on
  loopback (`127.0.0.1`) with an ephemeral free port;
- Network-isolated from the primary cluster; uses the same migration and replay protocol
  as S2;
- Destruction must actually stop the process and remove the data directory; never report
  `destroyed=True` on failure (Design Spec §14.5);
- Cross-platform: locates `initdb`/`pg_ctl` via `AGENT_MEMORY_PG_BINDIR` or `PATH` and
  invokes subprocess with an argument list without a shell (Design Spec §3.10).

Note: the shadow process listens only on `127.0.0.1` with `auth=trust` (ephemeral local
sandbox never exposed externally); no production credentials or side-effecting tool
capabilities are wired into the shadow.
"""

from __future__ import annotations

import contextlib
import os
import shutil
import socket
import subprocess
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from agent_memory.platform.fs import retry_on_handle_occupied

SHADOW_DB = "shadow_agent"
SHADOW_ROLE = "shadow"

#: Startup timeout for an S1 shadow cluster (seconds)
START_TIMEOUT_SECONDS = 120


def _pg_bin(name: str) -> str | None:
    """Locate a PostgreSQL binary: AGENT_MEMORY_PG_BINDIR first, then PATH."""
    bindir = os.environ.get("AGENT_MEMORY_PG_BINDIR")
    if bindir:
        suffix = ".exe" if os.name == "nt" else ""
        candidate = Path(bindir) / f"{name}{suffix}"
        if candidate.is_file():
            return str(candidate)
    return shutil.which(name)


def s1_available() -> tuple[bool, str]:
    """Check whether initdb and pg_ctl are available (returning explicit degradation guidance if not)."""
    missing = [name for name in ("initdb", "pg_ctl") if _pg_bin(name) is None]
    if missing:
        return False, (
            "Missing PostgreSQL tools: " + ", ".join(missing)
            + " (install PostgreSQL binaries or set AGENT_MEMORY_PG_BINDIR)"
        )
    return True, ""


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _run(args: list[str], *, timeout: int = START_TIMEOUT_SECONDS) -> None:
    """Execute an external command and raise with stderr on non-zero exit."""
    proc = subprocess.run(  # noqa: S603 - explicit arg list, no shell
        args,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"command failed ({proc.returncode}): {' '.join(args)}\n"
            f"stdout: {proc.stdout[-2000:]}\nstderr: {proc.stderr[-2000:]}"
        )


@dataclass(slots=True)
class S1Cluster:
    """Runtime handle for an isolated S1 PostgreSQL cluster."""

    shadow_id: str
    data_dir: Path
    port: int
    host: str = "127.0.0.1"
    database: str = SHADOW_DB
    log_path: Path = field(default_factory=Path)

    @property
    def dsn(self) -> str:
        return f"postgresql+psycopg://{SHADOW_ROLE}@{self.host}:{self.port}/{self.database}"

    @property
    def libpq_dsn(self) -> str:
        return f"postgresql://{SHADOW_ROLE}@{self.host}:{self.port}/{self.database}"

    @property
    def database_key(self) -> str:
        """Internal password-free locator key (Design Spec §6.11)."""
        return f"s1:{self.host}:{self.port}/{self.database}"


class S1ClusterManager:
    """Create and destroy isolated S1 clusters (Design Spec §14.1, §14.5)."""

    def __init__(self, base_dir: Path | None = None) -> None:
        self._base = base_dir or (Path(tempfile.gettempdir()) / "agent-memory-shadows")

    # ------------------------------------------------------------------ #
    # Create
    # ------------------------------------------------------------------ #
    def create(self, shadow_id: str) -> S1Cluster:
        available, reason = s1_available()
        if not available:
            from agent_memory.domain.errors import CapabilityUnavailableError

            raise CapabilityUnavailableError(
                f"S1 isolated-instance shadow unavailable: {reason}",
                context={"degradation_path": "Fall back to S2 (R0-R3) or S3 (R0-R2) shadow"},
            )
        data_dir = self._base / "s1" / shadow_id
        data_dir.parent.mkdir(parents=True, exist_ok=True)
        log_path = data_dir.with_suffix(".log")

        initdb = _pg_bin("initdb")
        pg_ctl = _pg_bin("pg_ctl")
        assert initdb is not None and pg_ctl is not None
        _run(
            [
                initdb,
                "-D",
                str(data_dir),
                "-U",
                SHADOW_ROLE,
                "--auth=trust",
                "-E",
                "UTF8",
                "--no-locale",
            ]
        )

        last_error: Exception | None = None
        for _ in range(3):
            port = _free_port()
            # Loopback only; fsync/full_page_writes disabled only for disposable shadow instances
            options = (
                f"-p {port} -c listen_addresses=127.0.0.1"
                " -c fsync=off -c full_page_writes=off"
            )
            try:
                _run(
                    [
                        pg_ctl,
                        "-D",
                        str(data_dir),
                        "-l",
                        str(log_path),
                        "-o",
                        options,
                        "-w",
                        "-t",
                        str(START_TIMEOUT_SECONDS),
                        "start",
                    ]
                )
            except Exception as exc:  # noqa: BLE001 - retry on another port if port races
                last_error = exc
                continue
            cluster = S1Cluster(
                shadow_id=shadow_id,
                data_dir=data_dir,
                port=port,
                log_path=log_path,
            )
            try:
                self._create_database(cluster)
            except Exception as exc:  # noqa: BLE001 - stop and clean up if createdb fails
                self.destroy(cluster)
                raise RuntimeError(f"S1 shadow database creation failed: {exc}") from exc
            return cluster

        # Startup failed: do not leave a half-initialized data directory behind
        with contextlib.suppress(OSError):
            shutil.rmtree(data_dir, ignore_errors=True)
        raise RuntimeError(f"S1 shadow startup failed: {last_error}")

    def _create_database(self, cluster: S1Cluster) -> None:
        import psycopg

        with psycopg.connect(
            f"postgresql://{SHADOW_ROLE}@{cluster.host}:{cluster.port}/postgres",
            autocommit=True,
        ) as conn:
            conn.execute(f'CREATE DATABASE "{cluster.database}"')

    # ------------------------------------------------------------------ #
    # Destroy (Design Spec §14.5: never report destroyed if cleanup fails)
    # ------------------------------------------------------------------ #
    def destroy(self, cluster: S1Cluster) -> dict[str, Any]:
        report: dict[str, Any] = {"destroyed": False, "shadow_id": cluster.shadow_id}
        pg_ctl = _pg_bin("pg_ctl")
        stop_error: str | None = None
        if pg_ctl is not None and cluster.data_dir.exists():
            try:
                _run([pg_ctl, "-D", str(cluster.data_dir), "-m", "fast", "-w", "-t", "60", "stop"])
            except Exception as exc:  # noqa: BLE001 - already stopped / gone counts as stopped
                message = str(exc)
                if "not running" not in message.lower() and "no server running" not in message.lower():
                    stop_error = message
        if stop_error is not None:
            report["error"] = f"cluster stop failed: {stop_error}"
            return report
        try:
            retry_on_handle_occupied(
                lambda: shutil.rmtree(cluster.data_dir) if cluster.data_dir.exists() else None
            )
        except OSError as exc:
            report["error"] = f"data directory cleanup failed: {exc}"
            return report
        with contextlib.suppress(OSError):
            cluster.log_path.unlink(missing_ok=True)
        report["destroyed"] = True
        return report
