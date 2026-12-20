from __future__ import annotations

import json
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from db import DEFAULT_SCHEMA_PATH, init_db, run_read, run_write_tx
from workflow import (
    accept_request,
    close_unresolved,
    coordinator_override,
    coordinator_reassign,
    reject_request,
    resubmit_evidence,
    return_request,
    submit_request,
    timeout_request,
)

OUT_DIR = PROJECT_ROOT / "results" / "regression"
TMP_DB_DIR = PROJECT_ROOT / "data" / "regression_tmp"


def _add_iso_seconds(ts: str, seconds: float) -> str:
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc)
    return (dt + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _fresh_db(name: str, faculty: list[tuple[str, int, int]], students: list[tuple[str, int, list[str]]]) -> Path:
    db_path = TMP_DB_DIR / f"{name}.db"
    init_db(db_path, DEFAULT_SCHEMA_PATH, reset=True)

    def _seed(conn: sqlite3.Connection, _conn_id: str) -> None:
        for fid, cap, accepting in faculty:
            conn.execute(
                "INSERT INTO faculty (faculty_id, faculty_code, display_name, research_area, max_capacity, is_accepting) VALUES (?, ?, ?, ?, ?, ?)",
                (fid, fid, f"Synth {fid}", "AI", cap, accepting),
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

    run_write_tx(db_path, _seed, connection_id="seed-reg")
    return db_path


def _db_state(db_path: Path, request_id: str | None = None) -> dict[str, Any]:
    def _q(conn: sqlite3.Connection) -> dict[str, Any]:
        reqs = [
            dict(r)
            for r in (
                conn.execute("SELECT request_id, request_status, current_revision_no FROM project_requests WHERE request_id = ?", (request_id,))
                if request_id
                else conn.execute("SELECT request_id, request_status, current_revision_no FROM project_requests ORDER BY request_id")
            )
        ]
        hops = [
            dict(r)
            for r in conn.execute(
                "SELECT attempt_id, request_id, faculty_id, status, review_deadline FROM faculty_requests ORDER BY attempt_id"
            )
        ]
        fac = [
            dict(r)
            for r in conn.execute("SELECT faculty_id, allocated_count, max_capacity FROM faculty ORDER BY faculty_id")
        ]
        allocs = [
            dict(r)
            for r in conn.execute("SELECT request_id, faculty_id, revision_no, allocation_source FROM allocations ORDER BY allocation_id")
        ]
        return {"requests": reqs, "hops": hops, "faculty": fac, "allocations": allocs}

    return run_read(db_path, _q)


def _compute_split_coverage(db_path: Path) -> dict[str, Any]:
    """Separate preference-based allocations (bipartite denominator) from coordinator overrides."""
    def _q(conn: sqlite3.Connection) -> dict[str, Any]:
        students = [r["student_id"] for r in conn.execute("SELECT student_id FROM students WHERE is_eligible = 1 ORDER BY student_id")]
        fac_caps = {r["faculty_id"]: int(r["max_capacity"]) for r in conn.execute("SELECT faculty_id, max_capacity FROM faculty WHERE is_accepting = 1")}
        adj: dict[str, list[str]] = {s: [] for s in students}
        for r in conn.execute(
            """
            SELECT rp.student_id, rp.faculty_id
            FROM ranked_preferences rp
            JOIN students s ON s.student_id = rp.student_id
            WHERE s.is_eligible = 1 AND rp.is_active = 1
            ORDER BY rp.student_id, rp.rank_order
            """
        ):
            if r["faculty_id"] in fac_caps:
                adj[r["student_id"]].append(r["faculty_id"])
        allocs = [
            dict(r)
            for r in conn.execute(
                """
                SELECT a.request_id, a.allocation_source, a.revision_no, pr.current_revision_no, s.is_eligible
                FROM allocations a
                JOIN project_requests pr ON pr.request_id = a.request_id
                JOIN students s ON s.student_id = a.student_id
                """
            )
        ]
        return {"students": students, "fac_caps": fac_caps, "adj": adj, "allocs": allocs}

    data = run_read(db_path, _q)
    slots = [f"{fid}#{i}" for fid, cap in data["fac_caps"].items() for i in range(cap)]
    slot_owner: dict[str, str] = {}

    def _dfs(stu: str, seen: set[str]) -> bool:
        for fid in data["adj"][stu]:
            for slot in slots:
                if not slot.startswith(f"{fid}#") or slot in seen:
                    continue
                seen.add(slot)
                if slot not in slot_owner or _dfs(slot_owner[slot], seen):
                    slot_owner[slot] = stu
                    return True
        return False

    pref_feasible = sum(1 for stu in data["students"] if _dfs(stu, set()))
    pref_valid = sum(
        1
        for a in data["allocs"]
        if a["allocation_source"] == "FACULTY_ACCEPT"
        and int(a["is_eligible"]) == 1
        and int(a["revision_no"]) == int(a["current_revision_no"])
    )
    override_valid = sum(
        1
        for a in data["allocs"]
        if a["allocation_source"] == "COORDINATOR_OVERRIDE"
        and int(a["is_eligible"]) == 1
        and int(a["revision_no"]) == int(a["current_revision_no"])
    )
    pref_cov_pct = round((pref_valid / pref_feasible) * 100.0, 2) if pref_feasible > 0 else None
    return {
        "preference_feasible_capacity": pref_feasible,
        "preference_valid_allocations": pref_valid,
        "preference_coverage_pct": pref_cov_pct,
        "coordinator_override_valid_allocations": override_valid,
    }


def _reconcile_faculty_counters(db_path: Path) -> dict[str, Any]:
    """Compare stored faculty.allocated_count against actual COUNT(*) in allocations."""
    def _q(conn: sqlite3.Connection) -> list[dict[str, Any]]:
        rows = conn.execute(
            """
            SELECT f.faculty_id,
                   f.allocated_count AS stored_count,
                   COUNT(a.allocation_id) AS actual_count
            FROM faculty f
            LEFT JOIN allocations a ON a.faculty_id = f.faculty_id
            GROUP BY f.faculty_id
            ORDER BY f.faculty_id
            """
        ).fetchall()
        return [dict(r) for r in rows]

    rows = run_read(db_path, _q)
    mismatches = [r for r in rows if int(r["stored_count"]) != int(r["actual_count"])]
    return {"all_match": len(mismatches) == 0, "mismatches": mismatches, "rows": rows}


def _check_completeness(diary_rows: list[dict[str, Any]], expected_events: list[str]) -> dict[str, Any]:
    req_fields = ("request_id", "revision_no", "actor", "created_at", "outcome", "reason")
    filled = sum(1 for r in diary_rows if all(r.get(k) is not None and str(r.get(k)).strip() != "" for k in req_fields))
    field_pct = round((filled / len(diary_rows)) * 100.0, 2) if diary_rows else 0.0

    observed_events = [r["event_type"] for r in diary_rows]
    missing_events = [ev for ev in expected_events if ev not in observed_events]
    seq_matches = observed_events == expected_events
    reconstructed_state = diary_rows[-1]["to_state"] if diary_rows else None
    return {
        "field_completeness_pct": field_pct,
        "row_count": len(diary_rows),
        "expected_count": len(expected_events),
        "sequence_exact_match": seq_matches,
        "missing_events": missing_events,
        "reconstructed_state": reconstructed_state,
    }


def _record(
    results: list[dict[str, Any]],
    *,
    test_id: str,
    category: str,
    mode: str,
    test_input: dict[str, Any],
    expected: dict[str, Any],
    observed: dict[str, Any],
    passed: bool,
    db_state: dict[str, Any] | None = None,
    baseline_expected_diff: bool = False,
) -> None:
    results.append(
        {
            "test_id": test_id,
            "category": category,
            "mode": mode,
            "baseline_expected_diff": baseline_expected_diff,
            "passed": passed,
            "input": test_input,
            "expected": expected,
            "observed": observed,
            "db_state": db_state,
        }
    )


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    TMP_DB_DIR.mkdir(parents=True, exist_ok=True)
    results: list[dict[str, Any]] = []

    # C1a: Stale return(rev=1) after resubmit(rev=2) rejected in revision_bound
    db = _fresh_db("c1_stale_return", [("F01", 1, 1)], [("S01", 1, ["F01"])])
    sub = submit_request(db, request_id="R1", student_id="S01", project_title="T1", evidence_summary="v1", evidence_ref="e1", mode="revision_bound")
    return_request(db, attempt_id=sub["attempt_id"], faculty_id="F01", reason="Revise", expected_revision_no=1, decision_id="d-ret-1", mode="revision_bound")
    resubmit_evidence(db, request_id="R1", student_id="S01", evidence_summary="v2", evidence_ref="e2", mode="revision_bound")
    obs = return_request(db, attempt_id=sub["attempt_id"], faculty_id="F01", reason="Delayed old return", expected_revision_no=1, decision_id="d-ret-stale", mode="revision_bound")
    st = _db_state(db, "R1")
    _record(
        results,
        test_id="C1_stale_return_rejected",
        category="revision_binding",
        mode="revision_bound",
        test_input={"attempt_id": sub["attempt_id"], "expected_revision_no": 1, "current_revision_no": 2},
        expected={"returned": False, "outcome": "REJECTED_STALE_REVISION", "request_status": "ACTIVE_REVIEW"},
        observed={"returned": obs["returned"], "outcome": obs["outcome"], "request_status": st["requests"][0]["request_status"]},
        passed=obs["returned"] is False and obs["outcome"] == "REJECTED_STALE_REVISION" and st["requests"][0]["request_status"] == "ACTIVE_REVIEW",
        db_state=st,
    )

    # C1b: Stale reject(rev=1) after resubmit(rev=2) rejected in revision_bound
    obs_rej = reject_request(db, attempt_id=sub["attempt_id"], faculty_id="F01", reason="Old reject", expected_revision_no=1, decision_id="d-rej-stale", mode="revision_bound")
    st = _db_state(db, "R1")
    _record(
        results,
        test_id="C1_stale_reject_rejected",
        category="revision_binding",
        mode="revision_bound",
        test_input={"attempt_id": sub["attempt_id"], "expected_revision_no": 1, "current_revision_no": 2},
        expected={"rejected": False, "outcome": "REJECTED_STALE_REVISION", "request_status": "ACTIVE_REVIEW"},
        observed={"rejected": obs_rej["rejected"], "outcome": obs_rej["outcome"], "request_status": st["requests"][0]["request_status"]},
        passed=obs_rej["rejected"] is False and obs_rej["outcome"] == "REJECTED_STALE_REVISION" and st["requests"][0]["request_status"] == "ACTIVE_REVIEW",
        db_state=st,
    )

    # C1c: Stale coordinator reassign, override, and duplicate decision_id ignored
    obs_reassign = coordinator_reassign(db, request_id="R1", target_faculty_id="F01", reason="Old reassign", expected_revision_no=1, decision_id="d-coord-reass-stale", mode="revision_bound")
    obs_over = coordinator_override(db, request_id="R1", target_faculty_id="F01", reason="Old override", expected_revision_no=1, decision_id="d-coord-over-stale", mode="revision_bound")
    _record(
        results,
        test_id="C1_stale_coordinator_decisions_rejected",
        category="revision_binding",
        mode="revision_bound",
        test_input={"request_id": "R1", "expected_revision_no": 1, "current_revision_no": 2},
        expected={"reassign_outcome": "REJECTED_STALE_REVISION", "override_outcome": "REJECTED_STALE_REVISION"},
        observed={"reassign_outcome": obs_reassign["outcome"], "override_outcome": obs_over["outcome"]},
        passed=obs_reassign["outcome"] == "REJECTED_STALE_REVISION" and obs_over["outcome"] == "REJECTED_STALE_REVISION",
        db_state=_db_state(db, "R1"),
    )

    # Duplicate decision_id replay returns DUPLICATE_IGNORED with no second allocation
    accept_request(db, attempt_id=sub["attempt_id"], faculty_id="F01", target_revision_no=2, decision_id="d-acc-once", mode="revision_bound")
    dup_obs = accept_request(db, attempt_id=sub["attempt_id"], faculty_id="F01", target_revision_no=2, decision_id="d-acc-once", mode="revision_bound")
    st_dup = _db_state(db, "R1")
    _record(
        results,
        test_id="C1_duplicate_decision_id_ignored",
        category="idempotency",
        mode="revision_bound",
        test_input={"decision_id": "d-acc-once", "replayed": True},
        expected={"duplicate": True, "outcome": "DUPLICATE_IGNORED", "allocations_count": 1},
        observed={"duplicate": dup_obs.get("duplicate"), "outcome": dup_obs["outcome"], "allocations_count": len(st_dup["allocations"])},
        passed=dup_obs.get("duplicate") is True and dup_obs["outcome"] == "DUPLICATE_IGNORED" and len(st_dup["allocations"]) == 1,
        db_state=st_dup,
    )

    # Baseline expected comparison: stale accept(rev=1) after rev=2 succeeds in baseline
    db_b = _fresh_db("c1_baseline_stale", [("F01", 1, 1)], [("S01", 1, ["F01"])])
    sub_b = submit_request(db_b, request_id="RB1", student_id="S01", project_title="TB", evidence_summary="v1", evidence_ref="e1", mode="baseline")
    return_request(db_b, attempt_id=sub_b["attempt_id"], faculty_id="F01", reason="Revise", mode="baseline")
    resubmit_evidence(db_b, request_id="RB1", student_id="S01", evidence_summary="v2", evidence_ref="e2", mode="baseline")
    obs_b = accept_request(db_b, attempt_id=sub_b["attempt_id"], faculty_id="F01", target_revision_no=1, mode="baseline")
    _record(
        results,
        test_id="C1_baseline_stale_accept_comparison",
        category="baseline_comparison",
        mode="baseline",
        baseline_expected_diff=True,
        test_input={"target_revision_no": 1, "current_revision_no": 2},
        expected={"accepted": True, "stale_accepted": True},
        observed={"accepted": obs_b["accepted"], "stale_accepted": obs_b.get("stale_accepted")},
        passed=obs_b["accepted"] is True and obs_b.get("stale_accepted") is True,
        db_state=_db_state(db_b, "RB1"),
    )

    # C2: Authoritative deadline tests (before, at, after, normal timeout path, stale timeout after resubmit)
    db_d = _fresh_db("c2_deadline", [("F01", 1, 1), ("F02", 1, 1)], [("S01", 1, ["F01", "F02"])])
    sub_d = submit_request(db_d, request_id="RD1", student_id="S01", project_title="TD", evidence_summary="v1", evidence_ref="e1", mode="revision_bound", review_window_seconds=60)
    deadline_str = _db_state(db_d, "RD1")["hops"][0]["review_deadline"]
    before_ts = _add_iso_seconds(deadline_str, -0.5)
    after_ts = _add_iso_seconds(deadline_str, 0.5)

    # At exact deadline: accept blocked; normal timeout succeeds (no force=True)
    acc_at = accept_request(db_d, attempt_id=sub_d["attempt_id"], faculty_id="F01", target_revision_no=1, now_utc=deadline_str, mode="revision_bound")
    acc_after = accept_request(db_d, attempt_id=sub_d["attempt_id"], faculty_id="F01", target_revision_no=1, now_utc=after_ts, mode="revision_bound")
    to_before = timeout_request(db_d, attempt_id=sub_d["attempt_id"], now_utc=before_ts, force=False, mode="revision_bound")
    to_at = timeout_request(db_d, attempt_id=sub_d["attempt_id"], now_utc=deadline_str, force=False, mode="revision_bound")
    _record(
        results,
        test_id="C2_deadline_authoritative_boundary",
        category="deadline_policy",
        mode="revision_bound",
        test_input={"deadline": deadline_str, "before_ts": before_ts, "after_ts": after_ts},
        expected={
            "accept_at_deadline": "REJECTED_DEADLINE_EXPIRED",
            "accept_after_deadline": "REJECTED_DEADLINE_EXPIRED",
            "timeout_before": False,
            "timeout_at_deadline": True,
            "routed_to": "F02",
        },
        observed={
            "accept_at_deadline": acc_at["outcome"],
            "accept_after_deadline": acc_after["outcome"],
            "timeout_before": to_before["timed_out"],
            "timeout_at_deadline": to_at["timed_out"],
            "routed_to": to_at.get("faculty_id"),
        },
        passed=(
            acc_at["outcome"] == "REJECTED_DEADLINE_EXPIRED"
            and acc_after["outcome"] == "REJECTED_DEADLINE_EXPIRED"
            and to_before["timed_out"] is False
            and to_at["timed_out"] is True
            and to_at.get("faculty_id") == "F02"
        ),
        db_state=_db_state(db_d, "RD1"),
    )

    # Stale timeout referencing rev=1 after resubmission to rev=2
    return_request(db_d, attempt_id=to_at["attempt_id"], faculty_id="F02", reason="Revise", expected_revision_no=1, mode="revision_bound")
    resubmit_evidence(db_d, request_id="RD1", student_id="S01", evidence_summary="v2", evidence_ref="e2", mode="revision_bound")
    to_stale = timeout_request(db_d, attempt_id=to_at["attempt_id"], expected_revision_no=1, now_utc=_add_iso_seconds(deadline_str, 120), force=False, mode="revision_bound")
    _record(
        results,
        test_id="C2_stale_timeout_after_resubmit_rejected",
        category="deadline_policy",
        mode="revision_bound",
        test_input={"expected_revision_no": 1, "current_revision_no": 2},
        expected={"timed_out": False, "outcome": "REJECTED_STALE_REVISION"},
        observed={"timed_out": to_stale["timed_out"], "outcome": to_stale["outcome"]},
        passed=to_stale["timed_out"] is False and to_stale["outcome"] == "REJECTED_STALE_REVISION",
        db_state=_db_state(db_d, "RD1"),
    )

    # C3: Separate preference coverage vs. coordinator overrides (avoid 200% bug)
    db_c = _fresh_db("c3_override_coverage", [("F01", 1, 1), ("F02", 2, 1)], [("S01", 1, ["F01"]), ("S02", 1, ["F01"])])
    submit_request(db_c, request_id="RC1", student_id="S01", project_title="C1", evidence_summary="v1", evidence_ref="e1", mode="revision_bound")
    submit_request(db_c, request_id="RC2", student_id="S02", project_title="C2", evidence_summary="v1", evidence_ref="e1", mode="revision_bound")
    coordinator_override(db_c, request_id="RC1", target_faculty_id="F02", reason="Override outside prefs 1", mode="revision_bound")
    coordinator_override(db_c, request_id="RC2", target_faculty_id="F02", reason="Override outside prefs 2", mode="revision_bound")
    cov = _compute_split_coverage(db_c)
    _record(
        results,
        test_id="C3_override_coverage_separated",
        category="coverage_metric",
        mode="revision_bound",
        test_input={"pref_feasible_capacity": 1, "coordinator_overrides": 2},
        expected={"preference_valid_allocations": 0, "preference_coverage_pct": 0.0, "coordinator_override_valid_allocations": 2},
        observed=cov,
        passed=(
            cov["preference_feasible_capacity"] == 1
            and cov["preference_valid_allocations"] == 0
            and cov["preference_coverage_pct"] == 0.0
            and cov["coordinator_override_valid_allocations"] == 2
        ),
        db_state=_db_state(db_c),
    )

    # C4: Field completeness vs. history completeness & counter reconciliation
    diary_rows = run_read(db_c, lambda conn: [dict(r) for r in conn.execute("SELECT * FROM audit_diary WHERE request_id = 'RC1' ORDER BY log_id")])
    partial_check = _check_completeness(diary_rows[:1], ["REQUEST_CREATED", "REQUEST_SUBMITTED", "PREFERENCE_ACTIVATED", "COORDINATOR_OVERRIDE"])
    full_check = _check_completeness(diary_rows, ["REQUEST_CREATED", "REQUEST_SUBMITTED", "PREFERENCE_ACTIVATED", "COORDINATOR_OVERRIDE"])
    recon_ok = _reconcile_faculty_counters(db_c)
    run_write_tx(db_c, lambda conn, _cid: conn.execute("UPDATE faculty SET allocated_count = 0 WHERE faculty_id = 'F02'"))
    recon_bad = _reconcile_faculty_counters(db_c)
    _record(
        results,
        test_id="C4_field_vs_history_and_counter_reconciliation",
        category="traceability_and_invariants",
        mode="revision_bound",
        test_input={"partial_rows": 1, "full_rows": len(diary_rows), "tampered_faculty_counter": "F02=0"},
        expected={
            "partial_field_pct": 100.0,
            "partial_exact_match": False,
            "full_exact_match": True,
            "recon_ok": True,
            "recon_catches_tamper": False,
        },
        observed={
            "partial_field_pct": partial_check["field_completeness_pct"],
            "partial_exact_match": partial_check["sequence_exact_match"],
            "full_exact_match": full_check["sequence_exact_match"],
            "recon_ok": recon_ok["all_match"],
            "recon_catches_tamper": recon_bad["all_match"],
        },
        passed=(
            partial_check["field_completeness_pct"] == 100.0
            and partial_check["sequence_exact_match"] is False
            and full_check["sequence_exact_match"] is True
            and recon_ok["all_match"] is True
            and recon_bad["all_match"] is False
        ),
    )

    unexpected_failures = [r for r in results if r["mode"] == "revision_bound" and not r["passed"]]
    summary = {
        "total_tests": len(results),
        "passed": sum(1 for r in results if r["passed"]),
        "revision_bound_failures": len(unexpected_failures),
        "tests": results,
    }
    (OUT_DIR / "regression_results.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    md_lines = [
        "# W01 Regression Test Report (Post-Review Corrections 1–5)",
        "",
        "| Test ID | Category | Mode | Pass | Expected | Observed |",
        "| :--- | :--- | :--- | :---: | :--- | :--- |",
    ]
    for r in results:
        status = "PASS" if r["passed"] else "FAIL"
        md_lines.append(
            f"| `{r['test_id']}` | `{r['category']}` | `{r['mode']}` | **{status}** | "
            f"`{json.dumps(r['expected'])}` | `{json.dumps(r['observed'])}` |"
        )
    (OUT_DIR / "regression_report.md").write_text("\n".join(md_lines) + "\n", encoding="utf-8")

    print(f"=== REGRESSION COMPLETE: {summary['passed']}/{summary['total_tests']} passed ===")
    if unexpected_failures:
        print(f"ERROR: {len(unexpected_failures)} unexpected revision_bound failure(s).", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()