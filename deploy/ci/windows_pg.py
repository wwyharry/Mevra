"""Windows portable PostgreSQL bootstrapper (Design Spec §3.10: initdb/start/stop driven by Python).

Purpose: Windows integration test work package for cross-platform CI -- downloads the EDB portable
zip, runs initdb into a temporary directory, starts PostgreSQL on a loopback port, and creates the
test database; also provides an installation hook for pgvector artifacts (--pgvector-dir).

Usage (Windows):

    python deploy/ci/windows_pg.py start --base-dir C:/pg-ci --port 55432
    # Prints AGENT_MEMORY_TEST_DSN for pytest
    python deploy/ci/windows_pg.py stop --base-dir C:/pg-ci

pgvector: No official prebuilt Windows binaries are published. If you built pgvector with Visual
Studio (`nmake /F Makefile.win`), pass `--pgvector-dir` pointing to the build output (`vector.dll`,
`vector.control`, `vector--*.sql`); this script copies them into PostgreSQL's `lib/` and
`share/extension/` directories so `CREATE EXTENSION` can succeed.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import urllib.request
import zipfile
from pathlib import Path

DEFAULT_VERSION = "17.6-1"
DEFAULT_URL = (
    "https://get.enterprisedb.com/postgresql/"
    f"postgresql-{DEFAULT_VERSION}-windows-x64-binaries.zip"
)
DEFAULT_ROLE = "agent_memory_migrator"
TEST_DB = "agent_memory_test"


def _run(args: list[str], *, timeout: int = 300) -> None:
    proc = subprocess.run(args, capture_output=True, text=True, timeout=timeout, check=False)
    if proc.returncode != 0:
        raise RuntimeError(
            f"command failed ({proc.returncode}): {' '.join(args)}\n"
            f"stdout: {proc.stdout[-2000:]}\nstderr: {proc.stderr[-2000:]}"
        )


def _download(url: str, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    print(f"Downloading {url}")
    with urllib.request.urlopen(url, timeout=300) as resp, open(target, "wb") as out:
        shutil.copyfileobj(resp, out, length=1024 * 1024)
    print(f"Downloaded: {target} ({target.stat().st_size} bytes)")


def _ensure_binaries(base: Path, *, version: str, url: str) -> Path:
    """Download and extract the portable zip; return the directory containing bin/initdb.exe."""
    extract_dir = base / f"pgsql-{version}"
    initdb = extract_dir / "bin" / "initdb.exe"
    if initdb.is_file():
        return extract_dir
    zip_path = base / f"postgresql-{version}-binaries.zip"
    if not zip_path.is_file():
        _download(url, zip_path)
    print("Extracting...")
    with zipfile.ZipFile(zip_path) as archive:
        archive.extractall(base)
    # EDB zip top-level directory is pgsql/
    edb = base / "pgsql"
    if edb.is_dir() and edb != extract_dir:
        if extract_dir.exists():
            shutil.rmtree(extract_dir)
        edb.rename(extract_dir)
    if not initdb.is_file():
        raise RuntimeError(f"Expected binary not found after extraction: {initdb}")
    return extract_dir


def _install_pgvector(pg_home: Path, pgvector_dir: Path) -> None:
    """Copy prebuilt pgvector extension files into the portable PostgreSQL installation."""
    lib_dir = pg_home / "lib"
    extension_dir = pg_home / "share" / "extension"
    lib_dir.mkdir(parents=True, exist_ok=True)
    extension_dir.mkdir(parents=True, exist_ok=True)
    copied = 0
    for pattern in ("vector.dll", "vector.lib"):
        for path in pgvector_dir.rglob(pattern):
            shutil.copy2(path, lib_dir / path.name)
            copied += 1
    for pattern in ("vector.control", "vector--*.sql"):
        for path in pgvector_dir.rglob(pattern):
            shutil.copy2(path, extension_dir / path.name)
            copied += 1
    if copied == 0:
        raise RuntimeError(f"No vector.dll/control/sql files found in pgvector dir: {pgvector_dir}")
    print(f"Installed pgvector files ({copied} files)")


def start(
    base: Path,
    *,
    port: int,
    version: str,
    url: str,
    pgvector_dir: Path | None,
) -> int:
    pg_home = _ensure_binaries(base, version=version, url=url)
    if pgvector_dir is not None:
        _install_pgvector(pg_home, pgvector_dir)
    data_dir = base / "data"
    if not data_dir.is_dir():
        _run(
            [
                str(pg_home / "bin" / "initdb.exe"),
                "-D",
                str(data_dir),
                "-U",
                DEFAULT_ROLE,
                "--auth=trust",
                "-E",
                "UTF8",
                "--no-locale",
            ]
        )
    log = base / "postgres.log"
    _run(
        [
            str(pg_home / "bin" / "pg_ctl.exe"),
            "-D",
            str(data_dir),
            "-l",
            str(log),
            "-o",
            f"-p {port} -c listen_addresses=127.0.0.1",
            "-w",
            "-t",
            "120",
            "start",
        ]
    )
    _run(
        [
            str(pg_home / "bin" / "createdb.exe"),
            "-h",
            "127.0.0.1",
            "-p",
            str(port),
            "-U",
            DEFAULT_ROLE,
            TEST_DB,
        ]
    )
    dsn = (
        f"postgresql+psycopg://{DEFAULT_ROLE}@127.0.0.1:{port}/{TEST_DB}"
    )
    print(f"\nAGENT_MEMORY_TEST_DSN={dsn}")
    if pgvector_dir is None:
        print(
            "Warning: no pgvector artifacts provided (--pgvector-dir). Migration 0001 requires the "
            "vector extension; build it with VS/nmake and pass --pgvector-dir, or keep integration "
            "tests disabled in the workflow (partial INV-022)."
        )
    return 0


def stop(base: Path, *, version: str) -> int:
    pg_home = base / f"pgsql-{version}"
    data_dir = base / "data"
    if not (pg_home / "bin" / "pg_ctl.exe").is_file() or not data_dir.is_dir():
        print("No running portable cluster found; skipping stop.")
        return 0
    _run(
        [
            str(pg_home / "bin" / "pg_ctl.exe"),
            "-D",
            str(data_dir),
            "-m",
            "fast",
            "-w",
            "-t",
            "120",
            "stop",
        ]
    )
    print("Stopped.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Windows portable PostgreSQL bootstrapper (Design Spec §3.10)"
    )
    parser.add_argument("action", choices=("start", "stop"))
    parser.add_argument("--base-dir", type=Path, default=Path(os.environ.get("TEMP", ".")) / "pg-ci")
    parser.add_argument("--port", type=int, default=55432)
    parser.add_argument("--version", default=DEFAULT_VERSION)
    parser.add_argument("--url", default=DEFAULT_URL)
    parser.add_argument("--pgvector-dir", type=Path, default=None)
    args = parser.parse_args()
    if args.action == "start":
        return start(
            args.base_dir,
            port=args.port,
            version=args.version,
            url=args.url,
            pgvector_dir=args.pgvector_dir,
        )
    return stop(args.base_dir, version=args.version)


if __name__ == "__main__":
    if sys.platform != "win32":
        print("Note: this script targets Windows CI (CLI argument parsing can still be previewed).")
    raise SystemExit(main())
