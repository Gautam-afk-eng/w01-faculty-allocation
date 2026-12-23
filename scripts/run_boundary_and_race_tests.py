from __future__ import annotations

import json
import multiprocessing as mp
import sqlite3
import sys
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from db import DEFAULT_SCHEMA_PATH, init_db, run_read, run_write_tx, utc_now
from workflow import (
    _parse_utc_instant,
    accept_request,
    submit_request,
    timeout_request,
)

OUT_DIR = PROJECT_ROOT / "results" / "regression"
TMP_DB_DIR = PROJECT_ROOT / "data" / "regression_tmp"


def _add_ms(ts: str, ms: int) -> str:
    dt = _parse_utc_instant(ts)
    return (dt + timedelta(milliseconds=ms)).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _fresh_db(name: str, faculty: list[tuple[str, int, int]], students: list[tuple[str, int, list[str]]]) -> Path:
    db_path = TMP_DB_DIR / f"{name}.db"
    init_db(db_path, DEFAULT_SCHEMA_PATH, reset=True)

    def _seed(conn: sqlite3.Connection, _cid: str) -> None:
        for fid, cap, acc in faculty:
            conn.execute(
                "INSERT INTO faculty (faculty_id, faculty_code, display_name, research_area, max_capacity, is_accepting) VALUES (?, ?, ?, ?, ?, ?)",
                (fid, fid, f"Synth {fid}", "AI", cap, acc),
            )
        for sid, elig, prefs in students:
            conn.execute(
                "INSERT INTO students (student_id, student_code, full_name, stream, is_eligible) VALUES (?, ?, ?, ?, ?)",
                (sid, sid, f"Synth {sid}", "AIML", elig),
            )
            for idx, fid in enumerate(prefs, start=1):
                conn.execute(
                    "INSERT INTO ranked_preferences (student_id, faculty_id, rank_order, is_active) VALUES (?, ?, ?, 1)",
                    (sid, fid, idx),
                )

    run_write_tx(db_path, _seed, connection_id="seed-br")
    return db_path


def _snapshot(db_path: Path, request_id: str) -> dict[str, Any]:
    def _q(conn: sqlite3.Connection) -> dict[str, Any]:
        return {
            "request": dict(conn.execute("SELECT request_id, request_status, current_revision_no FROM project_requests WHERE request_id = ?", (request_id,)).fetchone()),
            "hops": [dict(r) for r in conn.execute("SELECT attempt_id, faculty_id, status, review_deadline, decided_at FROM faculty_requests WHERE request_id = ? ORDER BY attempt_id", (request_id,))],
            "faculty": [dict(r) for r in conn.execute("SELECT faculty_id, allocated_count, max_capacity FROM faculty ORDER BY faculty_id")],
            "allocations": [dict(r) for r in conn.execute("SELECT request_id, faculty_id, revision_no, allocation_source FROM allocations WHERE request_id = ?", (request_id,))],
            "audit_events": [r["event_type"] for r in conn.execute("SELECT event_type FROM audit_diary WHERE request_id = ? ORDER BY log_id", (request_id,))],
        }

    return run_read(db_path, _q)


def _hold_lock_and_expire_worker(db_path_str: str, hold_s: float, ready_evt: Any) -> None:
    """Hold a SQLite write lock so a competing accept() must wait until after expiry."""
    conn = sqlite3.connect(db_path_str, timeout=5.0, isolation_level=None)
    try:
        conn.execute("PRAGMA busy_timeout = 5000;")
        conn.execute("BEGIN IMMEDIATE;")
        ready_evt.set()
        time.sleep(hold_s)
        conn.execute("COMMIT;")
    finally:
        conn.close()


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    TMP_DB_DIR.mkdir(parents=True, exist_ok=True)
    tests: list[dict[str, Any]] = []

    def _add(tid: str, inp: dict[str, Any], exp: dict[str, Any], obs: dict[str, Any], ok: bool, state: dict[str, Any] | None = None) -> None:
        tests.append({"test_id": tid, "passed": ok, "input": inp, "expected": exp, "observed": obs, "state": state})

    # 1. Independent Acceptance Boundary: BEFORE expiry (succeeds)
    db_b = _fresh_db("br_accept_before", [("F01", 1, 1)], [("S01", 1, ["F01"])])
    sub_b = submit_request(db_b, request_id="RB1", student_id="S01", project_title="TB", evidence_summary="v1", evidence_ref="e1", mode="revision_bound", review_window_seconds=60)
    dl_b = _snapshot(db_b, "RB1")["hops"][0]["review_deadline"]
    ts_b = _add_ms(dl_b, -1)
    res_b = accept_request(db_b, attempt_id=sub_b["attempt_id"], faculty_id="F01", target_revision_no=1, now_utc=ts_b, decision_id="d-bef-1", mode="revision_bound")
    st_b = _snapshot(db_b, "RB1")
    _add(
        "C2_accept_immediately_before_expiry",
        {"deadline": dl_b, "now_utc": ts_b},
        {"accepted": True, "request_status": "ALLOCATED", "allocations": 1, "faculty_allocated_count": 1, "audit_has_accepted": True},
        {"accepted": res_b["accepted"], "outcome": res_b["outcome"], "request_status": st_b["request"]["request_status"], "allocations": len(st_b["allocations"]), "faculty_allocated_count": st_b["faculty"][0]["allocated_count"], "audit_has_accepted": "FACULTY_ACCEPTED" in st_b["audit_events"]},
        res_b["accepted"] is True and st_b["request"]["request_status"] == "ALLOCATED" and len(st_b["allocations"]) == 1 and st_b["faculty"][0]["allocated_count"] == 1 and "FACULTY_ACCEPTED" in st_b["audit_events"],
        st_b,
    )

    # 2. Independent Acceptance Boundary: AT expiry (rejected)
    db_a = _fresh_db("br_accept_at", [("F01", 1, 1)], [("S01", 1, ["F01"])])
    sub_a = submit_request(db_a, request_id="RA1", student_id="S01", project_title="TA", evidence_summary="v1", evidence_ref="e1", mode="revision_bound", review_window_seconds=60)
    dl_a = _snapshot(db_a, "RA1")["hops"][0]["review_deadline"]
    res_a = accept_request(db_a, attempt_id=sub_a["attempt_id"], faculty_id="F01", target_revision_no=1, now_utc=dl_a, decision_id="d-at-1", mode="revision_bound")
    st_a = _snapshot(db_a, "RA1")
    _add(
        "C2_accept_at_exact_expiry_independent",
        {"deadline": dl_a, "now_utc": dl_a},
        {"accepted": False, "outcome": "REJECTED_DEADLINE_EXPIRED", "allocations": 0},
        {"accepted": res_a["accepted"], "outcome": res_a["outcome"], "allocations": len(st_a["allocations"])},
        res_a["accepted"] is False and res_a["outcome"] == "REJECTED_DEADLINE_EXPIRED" and len(st_a["allocations"]) == 0,
        st_a,
    )

    # 3. Independent Acceptance Boundary: AFTER expiry (rejected)
    db_p = _fresh_db("br_accept_after", [("F01", 1, 1)], [("S01", 1, ["F01"])])
    sub_p = submit_request(db_p, request_id="RP1", student_id="S01", project_title="TP", evidence_summary="v1", evidence_ref="e1", mode="revision_bound", review_window_seconds=60)
    dl_p = _snapshot(db_p, "RP1")["hops"][0]["review_deadline"]
    ts_p = _add_ms(dl_p, 1)
    res_p = accept_request(db_p, attempt_id=sub_p["attempt_id"], faculty_id="F01", target_revision_no=1, now_utc=ts_p, decision_id="d-aft-1", mode="revision_bound")
    st_p = _snapshot(db_p, "RP1")
    _add(
        "C2_accept_after_expiry_independent",
        {"deadline": dl_p, "now_utc": ts_p},
        {"accepted": False, "outcome": "REJECTED_DEADLINE_EXPIRED", "allocations": 0},
        {"accepted": res_p["accepted"], "outcome": res_p["outcome"], "allocations": len(st_p["allocations"])},
        res_p["accepted"] is False and res_p["outcome"] == "REJECTED_DEADLINE_EXPIRED" and len(st_p["allocations"]) == 0,
        st_p,
    )

    # 4. Separate-connection order A: valid approval BEFORE expiry -> followed by timeout
    db_o1 = _fresh_db("br_order_accept_first", [("F01", 1, 1), ("F02", 1, 1)], [("S01", 1, ["F01", "F02"])])
    sub_o1 = submit_request(db_o1, request_id="RO1", student_id="S01", project_title="O1", evidence_summary="v1", evidence_ref="e1", mode="revision_bound", review_window_seconds=60)
    dl_o1 = _snapshot(db_o1, "RO1")["hops"][0]["review_deadline"]
    r_acc1 = accept_request(db_o1, attempt_id=sub_o1["attempt_id"], faculty_id="F01", target_revision_no=1, now_utc=_add_ms(dl_o1, -100), decision_id="d-o1-acc", mode="revision_bound", connection_id="conn-order1-accept")
    r_to1 = timeout_request(db_o1, attempt_id=sub_o1["attempt_id"], expected_revision_no=1, now_utc=_add_ms(dl_o1, 100), force=False, decision_id="d-o1-to", mode="revision_bound", connection_id="conn-order1-timeout")
    st_o1 = _snapshot(db_o1, "RO1")
    _add(
        "C2_order_approval_then_timeout",
        {"accept_ts": _add_ms(dl_o1, -100), "timeout_ts": _add_ms(dl_o1, 100), "deadline": dl_o1},
        {"accept_outcome": "ALLOCATED", "timeout_outcome": "IGNORED_NOT_ACTIVE", "allocations": 1},
        {"accept_outcome": r_acc1["outcome"], "timeout_outcome": r_to1["outcome"], "allocations": len(st_o1["allocations"])},
        r_acc1["outcome"] == "ALLOCATED" and r_to1["outcome"] == "IGNORED_NOT_ACTIVE" and len(st_o1["allocations"]) == 1,
        st_o1,
    )

    # 5. Separate-connection order B: timeout AT expiry -> followed by approval
    db_o2 = _fresh_db("br_order_timeout_first", [("F01", 1, 1), ("F02", 1, 1)], [("S01", 1, ["F01", "F02"])])
    sub_o2 = submit_request(db_o2, request_id="RO2", student_id="S01", project_title="O2", evidence_summary="v1", evidence_ref="e1", mode="revision_bound", review_window_seconds=60)
    dl_o2 = _snapshot(db_o2, "RO2")["hops"][0]["review_deadline"]
    r_to2 = timeout_request(db_o2, attempt_id=sub_o2["attempt_id"], expected_revision_no=1, now_utc=dl_o2, force=False, decision_id="d-o2-to", mode="revision_bound", connection_id="conn-order2-timeout")
    r_acc2 = accept_request(db_o2, attempt_id=sub_o2["attempt_id"], faculty_id="F01", target_revision_no=1, now_utc=_add_ms(dl_o2, 50), decision_id="d-o2-acc", mode="revision_bound", connection_id="conn-order2-accept")
    st_o2 = _snapshot(db_o2, "RO2")
    _add(
        "C2_order_timeout_then_approval",
        {"timeout_ts": dl_o2, "accept_ts": _add_ms(dl_o2, 50), "deadline": dl_o2},
        {"timeout_outcome": "TIMED_OUT", "accept_accepted": False, "allocations": 0, "routed_to": "F02"},
        {"timeout_outcome": r_to2["outcome"], "accept_outcome": r_acc2["outcome"], "allocations": len(st_o2["allocations"]), "routed_to": r_to2.get("faculty_id")},
        r_to2["outcome"] == "TIMED_OUT" and r_acc2["accepted"] is False and len(st_o2["allocations"]) == 0 and r_to2.get("faculty_id") == "F02",
        st_o2,
    )

    # 6. Lock-wait test: approval waits for SQLite write lock until AFTER expiry (uses real wall clock)
    db_lw = _fresh_db("br_lock_wait_expiry", [("F01", 1, 1)], [("S01", 1, ["F01"])])
    sub_lw = submit_request(db_lw, request_id="RLW", student_id="S01", project_title="LW", evidence_summary="v1",
                            evidence_ref="e1", mode="revision_bound", review_window_seconds=1)
    dl_lw = _snapshot(db_lw, "RLW")["hops"][0]["review_deadline"]
    ctx = mp.get_context("spawn")
    ready_evt = ctx.Event()
    blocker = ctx.Process(target=_hold_lock_and_expire_worker, args=(str(db_lw), 1.5, ready_evt))
    blocker.start()
    ready_ok = ready_evt.wait(timeout=5.0)
    if not ready_ok:
        blocker.terminate()
        blocker.join(timeout=5.0)
        raise AssertionError("Lock-holder worker did not signal readiness within 5.0 s")
    # Ordinary application path (no now_utc injected) blocks on BEGIN IMMEDIATE until lock releases after deadline
    t_start = utc_now()
    r_lw = accept_request(db_lw, attempt_id=sub_lw["attempt_id"], faculty_id="F01", target_revision_no=1,
                          decision_id="d-lw-acc", mode="revision_bound", connection_id="conn-lock-wait-accept")
    t_end = utc_now()
    blocker.join(timeout=10.0)
    assert blocker.exitcode == 0, f"Lock-holder worker exited with status {blocker.exitcode}"

    dl_dt = _parse_utc_instant(dl_lw)
    started_before_expiry = _parse_utc_instant(t_start) < dl_dt
    finished_after_expiry = _parse_utc_instant(t_end) >= dl_dt
    st_lw = _snapshot(db_lw, "RLW")
    _add(
        "C2_approval_waits_for_lock_until_after_expiry",
        {"deadline": dl_lw, "call_started_at": t_start, "call_finished_at": t_end, "lock_hold_s": 1.5},
        {
            "worker_ready": True,
            "started_before_expiry": True,
            "finished_after_expiry": True,
            "accepted": False,
            "outcome": "REJECTED_DEADLINE_EXPIRED",
            "allocations": 0,
        },
        {
            "worker_ready": ready_ok,
            "started_before_expiry": started_before_expiry,
            "finished_after_expiry": finished_after_expiry,
            "accepted": r_lw["accepted"],
            "outcome": r_lw["outcome"],
            "allocations": len(st_lw["allocations"]),
        },
        ready_ok
        and started_before_expiry
        and finished_after_expiry
        and r_lw["accepted"] is False
        and r_lw["outcome"] == "REJECTED_DEADLINE_EXPIRED"
        and len(st_lw["allocations"]) == 0,
        st_lw,
    )
    assert started_before_expiry, f"Approval did not start before deadline ({t_start} >= {dl_lw})"
    assert finished_after_expiry, f"Approval did not finish at/after deadline ({t_end} < {dl_lw})"

    # 7. Timestamp handling: canonical UTC, equal instants, subsecond boundaries, and invalid/noncanonical inputs
    bad_inputs = [
        "2026-12-21 10:00:00.000Z",      # space instead of T
        "2026-12-21T10:00:00Z",          # missing milliseconds
        "2026-12-21T10:00:00.000",       # missing Z (naive)
        "2026-12-21T15:30:00.000+05:30", # non-UTC offset
        "not-a-timestamp",
    ]
    rejected_all = True
    bad_results: dict[str, str] = {}
    for bad in bad_inputs:
        try:
            _parse_utc_instant(bad)
            rejected_all = False
            bad_results[bad] = "ACCEPTED"
        except ValueError:
            bad_results[bad] = "REJECTED"

    eq_ok = _parse_utc_instant("2026-12-21T10:00:00.500Z") == _parse_utc_instant("2026-12-21T10:00:00.500Z")
    subsec_ok = _parse_utc_instant("2026-12-21T10:00:00.499Z") < _parse_utc_instant("2026-12-21T10:00:00.500Z")
    _add(
        "C6_canonical_utc_timestamp_validation",
        {"bad_inputs": bad_inputs},
        {"all_bad_rejected": True, "equal_instants": True, "subsecond_order": True},
        {"bad_results": bad_results, "equal_instants": eq_ok, "subsecond_order": subsec_ok},
        rejected_all and eq_ok and subsec_ok,
    )

    failures = [t for t in tests if not t["passed"]]
    summary = {"total_tests": len(tests), "passed": len(tests) - len(failures), "failures": len(failures), "tests": tests}
    (OUT_DIR / "boundary_and_race_results.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    md = [
        "# W01 Boundary, Race & Timestamp Verification Results",
        "",
        "| Test ID | Pass | Expected | Observed |",
        "| :--- | :---: | :--- | :--- |",
    ]
    for t in tests:
        md.append(f"| `{t['test_id']}` | **{'PASS' if t['passed'] else 'FAIL'}** | `{json.dumps(t['expected'])}` | `{json.dumps(t['observed'])}` |")
    (OUT_DIR / "boundary_and_race_report.md").write_text("\n".join(md) + "\n", encoding="utf-8")

    print(f"=== BOUNDARY & RACE SUITE COMPLETE: {summary['passed']}/{summary['total_tests']} passed ===")
    if failures:
        sys.exit(1)


if __name__ == "__main__":
    main()