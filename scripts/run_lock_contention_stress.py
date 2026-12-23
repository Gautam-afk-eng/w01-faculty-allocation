from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import platform
import sqlite3
import statistics
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from db import DEFAULT_SCHEMA_PATH, init_db, run_read, run_write_tx, utc_now
from workflow import accept_request, submit_request

OUT_DIR = PROJECT_ROOT / "results" / "eval"
TMP_DIR = PROJECT_ROOT / "data" / "eval_tmp"


def _git_short_commit() -> str:
    try:
        return (
            subprocess.check_output(
                ["git", "rev-parse", "--short", "HEAD"],
                cwd=PROJECT_ROOT,
                stderr=subprocess.DEVNULL,
            )
            .decode("utf-8")
            .strip()
        )
    except Exception:
        return "UNKNOWN"


def _hold_lock_worker(db_path_str: str, hold_s: float, ready_evt: Any) -> None:
    conn = sqlite3.connect(db_path_str, timeout=5.0, isolation_level=None)
    try:
        conn.execute("PRAGMA busy_timeout = 5000;")
        conn.execute("BEGIN IMMEDIATE;")
        ready_evt.set()
        time.sleep(hold_s)
        conn.execute("COMMIT;")
    finally:
        conn.close()


def _seed_race_db(name: str, n_writers: int) -> tuple[Path, list[tuple[int, str]]]:
    db_path = TMP_DIR / f"{name}.db"
    init_db(db_path, DEFAULT_SCHEMA_PATH, reset=True)

    def _seed(conn: sqlite3.Connection, _cid: str) -> None:
        conn.execute(
            "INSERT INTO faculty (faculty_id, faculty_code, display_name, research_area, max_capacity, is_accepting) VALUES ('F01', 'F01', 'Synth F01', 'AIML', 1, 1)"
        )
        for i in range(1, n_writers + 1):
            sid = f"S{i:02d}"
            conn.execute(
                "INSERT INTO students (student_id, student_code, full_name, stream, is_eligible) VALUES (?, ?, ?, 'AIML', 1)",
                (sid, sid, f"Synth {sid}"),
            )
            conn.execute(
                "INSERT INTO ranked_preferences (student_id, faculty_id, rank_order, is_active) VALUES (?, 'F01', 1, 1)",
                (sid,),
            )

    run_write_tx(db_path, _seed, connection_id=f"seed-{name}")
    submitted: list[tuple[int, str]] = []
    for i in range(1, n_writers + 1):
        sub = submit_request(
            db_path,
            request_id=f"{name}-R{i:02d}",
            student_id=f"S{i:02d}",
            project_title=f"Race {i}",
            evidence_summary="v1",
            evidence_ref=f"synth://r-{i}",
            mode="revision_bound",
            review_window_seconds=3600,
        )
        submitted.append((int(sub["attempt_id"]), str(sub["faculty_id"])))
    return db_path, submitted


def _run_multiwriter_race(name: str, n_writers: int) -> dict[str, Any]:
    db_path, submitted = _seed_race_db(name, n_writers)
    barrier = threading.Barrier(n_writers)
    results: list[dict[str, Any]] = []
    lock = threading.Lock()

    def _worker(idx: int, att_id: int, fac_id: str) -> None:
        barrier.wait()
        t0 = time.perf_counter()
        rec: dict[str, Any] = {"writer": idx, "attempt_id": att_id}
        try:
            res = accept_request(
                db_path,
                attempt_id=att_id,
                faculty_id=fac_id,
                target_revision_no=1,
                mode="revision_bound",
                decision_id=f"{name}-d-{idx}",
                connection_id=f"{name}-conn-{idx}",
            )
            rec["accepted"] = bool(res.get("accepted"))
            rec["outcome"] = str(res.get("outcome"))
        except Exception as exc:
            rec["accepted"] = False
            rec["outcome"] = f"EXCEPTION:{type(exc).__name__}"
            rec["error"] = str(exc)
        rec["elapsed_ms"] = round((time.perf_counter() - t0) * 1000.0, 2)
        with lock:
            results.append(rec)

    with ThreadPoolExecutor(max_workers=n_writers) as ex:
        futs = [ex.submit(_worker, i, att, fid) for i, (att, fid) in enumerate(submitted)]
        for f in futs:
            f.result()

    db_state = run_read(
        db_path,
        lambda c: {
            "allocations": int(c.execute("SELECT COUNT(*) AS n FROM allocations").fetchone()["n"]),
            "f01_allocated_count": int(c.execute("SELECT allocated_count FROM faculty WHERE faculty_id='F01'").fetchone()["allocated_count"]),
            "audit_rows": int(c.execute("SELECT COUNT(*) AS n FROM audit_diary").fetchone()["n"]),
        },
    )
    outcomes: dict[str, int] = {}
    for r in results:
        outcomes[r["outcome"]] = outcomes.get(r["outcome"], 0) + 1
    latencies = [r["elapsed_ms"] for r in results]
    invariants_ok = db_state["allocations"] == 1 and db_state["f01_allocated_count"] == 1
    winners = sum(1 for r in results if r.get("accepted"))
    return {
        "test_id": name,
        "n_writers": n_writers,
        "winners": winners,
        "outcomes": outcomes,
        "db_state": db_state,
        "median_ms": round(statistics.median(latencies), 2),
        "max_ms": round(max(latencies), 2),
        "passed": invariants_ok and winners == 1,
    }


def _run_lock_timeout_probe(hold_seconds: float) -> dict[str, Any]:
    db_path, submitted = _seed_race_db("S03_lock_timeout_probe", 1)
    att_id, fac_id = submitted[0]

    ctx = mp.get_context("spawn")
    ready_evt = ctx.Event()
    blocker = ctx.Process(target=_hold_lock_worker, args=(str(db_path), hold_seconds, ready_evt))
    blocker.start()
    ready_ok = ready_evt.wait(timeout=5.0)
    if not ready_ok:
        blocker.terminate()
        blocker.join(timeout=5.0)
        raise AssertionError("Lock-holder worker did not signal readiness within 5.0 s")

    t_start = utc_now()
    t0 = time.perf_counter()
    call_outcome = ""
    exc_type = None
    exc_msg = None
    try:
        res = accept_request(
            db_path,
            attempt_id=att_id,
            faculty_id=fac_id,
            target_revision_no=1,
            mode="revision_bound",
            decision_id="probe-lock-001",
            connection_id="probe-writer",
        )
        call_outcome = str(res.get("outcome"))
    except Exception as exc:
        exc_type = type(exc).__name__
        exc_msg = str(exc)
        call_outcome = f"EXCEPTION:{exc_type}"
    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    t_end = utc_now()

    blocker.join(timeout=hold_seconds + 10.0)
    worker_exit = blocker.exitcode

    db_state = run_read(
        db_path,
        lambda c: {
            "allocations": int(c.execute("SELECT COUNT(*) AS n FROM allocations").fetchone()["n"]),
            "f01_allocated_count": int(c.execute("SELECT allocated_count FROM faculty WHERE faculty_id='F01'").fetchone()["allocated_count"]),
        },
    )

    msg_l = (exc_msg or "").lower() + " " + call_outcome.lower()
    hit_lock_timeout = ("lock_timeout" in msg_l) or ("locked" in msg_l) or ("busy" in msg_l)

    # Confirm clean recovery if the probe exhausted retries (no leftover partial allocation)
    recovery_outcome = None
    if hit_lock_timeout and db_state["allocations"] == 0:
        rec_res = accept_request(
            db_path,
            attempt_id=att_id,
            faculty_id=fac_id,
            target_revision_no=1,
            mode="revision_bound",
            decision_id="probe-lock-001",
            connection_id="probe-recovery",
        )
        recovery_outcome = str(rec_res.get("outcome"))

    final_state = run_read(
        db_path,
        lambda c: {
            "allocations": int(c.execute("SELECT COUNT(*) AS n FROM allocations").fetchone()["n"]),
            "f01_allocated_count": int(c.execute("SELECT allocated_count FROM faculty WHERE faculty_id='F01'").fetchone()["allocated_count"]),
        },
    )
    return {
        "test_id": "S03_lock_timeout_probe",
        "hold_seconds": hold_seconds,
        "worker_ready": ready_ok,
        "worker_exitcode": worker_exit,
        "started_at": t_start,
        "finished_at": t_end,
        "elapsed_ms": elapsed_ms,
        "call_outcome": call_outcome,
        "exception_type": exc_type,
        "exception_message": exc_msg,
        "hit_lock_timeout": hit_lock_timeout,
        "db_state_immediately_after": db_state,
        "recovery_outcome_same_decision_id": recovery_outcome,
        "final_db_state": final_state,
        "passed": ready_ok and worker_exit == 0 and final_state["allocations"] == 1 and final_state["f01_allocated_count"] == 1,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--hold-seconds", type=float, default=12.0)
    args = parser.parse_args()

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    TMP_DIR.mkdir(parents=True, exist_ok=True)

    r8 = _run_multiwriter_race("S01_last_seat_8_writers", 8)
    r16 = _run_multiwriter_race("S02_last_seat_16_writers", 16)
    r_to = _run_lock_timeout_probe(args.hold_seconds)

    tests = [r8, r16, r_to]
    commit = _git_short_commit()
    summary = {
        "git_commit": commit,
        "os": platform.platform(),
        "python": sys.version.split()[0],
        "sqlite": sqlite3.sqlite_version,
        "reproduction_command": f"python scripts\\run_lock_contention_stress.py --hold-seconds {args.hold_seconds}",
        "results": tests,
    }
    (OUT_DIR / "lock_contention_results.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    md = [
        "# W01 Multiwriter Contention & Lock-Timeout Stress Report",
        "",
        f"* **Source commit:** `{commit}`",
        f"* **Environment:** `{summary['os']}` | Python `{summary['python']}` | SQLite `{summary['sqlite']}`",
        f"* **Command:** `{summary['reproduction_command']}`",
        "",
        "| Test ID | Passed | Details |",
        "| :--- | :---: | :--- |",
        f"| `{r8['test_id']}` | **{'PASS' if r8['passed'] else 'FAIL'}** | winners={r8['winners']}/8, alloc={r8['db_state']['allocations']}, outcomes=`{json.dumps(r8['outcomes'])}`, median={r8['median_ms']} ms, max={r8['max_ms']} ms |",
        f"| `{r16['test_id']}` | **{'PASS' if r16['passed'] else 'FAIL'}** | winners={r16['winners']}/16, alloc={r16['db_state']['allocations']}, outcomes=`{json.dumps(r16['outcomes'])}`, median={r16['median_ms']} ms, max={r16['max_ms']} ms |",
        f"| `{r_to['test_id']}` | **{'PASS' if r_to['passed'] else 'FAIL'}** | hit_lock_timeout={r_to['hit_lock_timeout']}, elapsed={r_to['elapsed_ms']} ms, outcome=`{r_to['call_outcome']}`, recovery=`{r_to['recovery_outcome_same_decision_id']}`, final_alloc={r_to['final_db_state']['allocations']} |",
    ]
    (OUT_DIR / "lock_contention_report.md").write_text("\n".join(md) + "\n", encoding="utf-8")

    print("=== LOCK CONTENTION STRESS COMPLETE ===")
    for t in tests:
        print(f"- {t['test_id']}: {'PASS' if t['passed'] else 'FAIL'}")
    print(f"  S01 (8 writers):  outcomes={r8['outcomes']} | max={r8['max_ms']} ms")
    print(f"  S02 (16 writers): outcomes={r16['outcomes']} | max={r16['max_ms']} ms")
    print(f"  S03 (lock hold {args.hold_seconds}s): hit_lock_timeout={r_to['hit_lock_timeout']} | outcome={r_to['call_outcome']} | elapsed={r_to['elapsed_ms']} ms | recovery={r_to['recovery_outcome_same_decision_id']}")
    if not r_to["hit_lock_timeout"]:
        print("  NOTE: db.py waited out the lock instead of exhausting retries; re-run with a larger --hold-seconds (e.g., 25) to force LOCK_TIMEOUT.")
    if not all(t["passed"] for t in tests):
        sys.exit(1)


if __name__ == "__main__":
    main()