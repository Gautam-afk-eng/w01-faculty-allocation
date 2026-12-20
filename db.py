from __future__ import annotations

import random
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

PROJECT_ROOT = Path(__file__).resolve().parent
DEFAULT_DB_PATH = PROJECT_ROOT / "data" / "w01_allocation.db"
DEFAULT_SCHEMA_PATH = PROJECT_ROOT / "schema.sql"
DEFAULT_SEED_PATH = PROJECT_ROOT / "data" / "seed_data.json"


class LockTimeoutError(RuntimeError):
    """Raised when SQLite write-lock retries are exhausted."""


def utc_now() -> str:
    """Return current UTC time in ISO-8601 format with millisecond precision."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def connect(db_path: Path | str = DEFAULT_DB_PATH, busy_timeout_ms: int = 5000) -> sqlite3.Connection:
    """Open an independent SQLite connection with manual transaction control."""
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        str(path),
        timeout=busy_timeout_ms / 1000.0,
        isolation_level=None,  # Explicit BEGIN IMMEDIATE / COMMIT / ROLLBACK
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    conn.execute(f"PRAGMA busy_timeout = {int(busy_timeout_ms)};")
    return conn


def init_db(
    db_path: Path | str = DEFAULT_DB_PATH,
    schema_path: Path | str = DEFAULT_SCHEMA_PATH,
    *,
    reset: bool = False,
) -> Path:
    """Initialize SQLite schema and enable WAL journal mode."""
    path = Path(db_path)
    if reset:
        for candidate in (path, Path(f"{path}-wal"), Path(f"{path}-shm")):
            if candidate.exists():
                candidate.unlink()

    sql = Path(schema_path).read_text(encoding="utf-8")
    conn = connect(path)
    try:
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.executescript(sql)
        conn.execute("PRAGMA foreign_keys = ON;")
    finally:
        conn.close()
    return path


def _is_lock_error(exc: sqlite3.OperationalError) -> bool:
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


def run_write_tx(
    db_path: Path | str,
    fn: Callable[[sqlite3.Connection, str], Any],
    *,
    max_retries: int = 5,
    base_delay_s: float = 0.02,
    busy_timeout_ms: int = 5000,
    connection_id: str | None = None,
) -> Any:
    """Execute fn(conn, conn_id) inside an explicit BEGIN IMMEDIATE transaction.

    Retries ONLY on transient SQLite lock contention (SQLITE_BUSY / locked).
    Integrity errors and business-guard rejections are never retried.
    """
    conn_id = connection_id or f"conn-{uuid.uuid4().hex[:8]}"
    conn = connect(db_path, busy_timeout_ms=busy_timeout_ms)
    try:
        for attempt in range(max_retries + 1):
            try:
                conn.execute("BEGIN IMMEDIATE;")
                result = fn(conn, conn_id)
                conn.execute("COMMIT;")
                if isinstance(result, dict):
                    result.setdefault("retries", attempt)
                    result.setdefault("connection_id", conn_id)
                return result
            except sqlite3.OperationalError as exc:
                if conn.in_transaction:
                    try:
                        conn.execute("ROLLBACK;")
                    except sqlite3.Error:
                        pass
                if _is_lock_error(exc):
                    if attempt < max_retries:
                        delay = min(0.5, base_delay_s * (2 ** attempt) + random.uniform(0.0, base_delay_s))
                        time.sleep(delay)
                        continue
                    raise LockTimeoutError(
                        f"LOCK_TIMEOUT after {max_retries} retries on {conn_id}: {exc}"
                    ) from exc
                raise
            except BaseException:
                if conn.in_transaction:
                    try:
                        conn.execute("ROLLBACK;")
                    except sqlite3.Error:
                        pass
                raise
    finally:
        conn.close()


def run_read(
    db_path: Path | str,
    fn: Callable[[sqlite3.Connection], Any],
    *,
    busy_timeout_ms: int = 5000,
) -> Any:
    """Run a read-only query callback on a short-lived connection."""
    conn = connect(db_path, busy_timeout_ms=busy_timeout_ms)
    try:
        return fn(conn)
    finally:
        conn.close()