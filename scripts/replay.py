from __future__ import annotations

import csv
import json
import multiprocessing as mp
import sqlite3
import statistics
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from db import DEFAULT_SCHEMA_PATH, DEFAULT_SEED_PATH, init_db, run_read
from workflow import (
    accept_request,
    close_unresolved,
    coordinator_override,
    coordinator_reassign,
    get_snapshot,
    reject_request,
    resubmit_evidence,
    return_request,
    seed_database,
    submit_request,
    timeout_request,
)

RESULTS_DIR = PROJECT_ROOT / "results"
DATA_DIR = PROJECT_ROOT / "data"


def _race_worker(
    db_path_str: str,
    attempt_id: int,
    faculty_id: str,
    target_revision_no: int,
    mode: str,
    conn_id: str,
    ready_q: Any,
    start_event: Any,
    out_q: Any,
) -> None:
    """Run one faculty accept() inside an isolated OS process and SQLite connection."""
    ready_q.put(conn_id)
    if not start_event.wait(timeout=5.0):
        out_q.put({"connection_id": conn_id, "error": "Start barrier timeout"})
        return

    t0 = time.perf_counter()
    try:
        res = accept_request(
            db_path_str,
            attempt_id=attempt_id,
            faculty_id=faculty_id,
            target_revision_no=target_revision_no,
            mode=mode,
            reason=f"Concurrent last-slot claim by {conn_id}",
            simulate_delay_s=0.15,
            connection_id=conn_id,
        )
        res["elapsed_ms"] = round((time.perf_counter() - t0) * 1000, 2)
        out_q.put(res)
    except Exception as exc:
        out_q.put(
            {
                "connection_id": conn_id,
                "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2),
                "accepted": False,
                "error": f"{type(exc).__name__}: {exc}",
            }
        )


def _run_last_slot_race(
    db_path: Path,
    attempt_a: int,
    attempt_b: int,
    faculty_id: str,
    mode: str,
) -> list[dict[str, Any]]:
    """Launch two independent processes racing for the final slot of faculty_id."""
    ctx = mp.get_context("spawn")
    ready_q = ctx.Queue()
    start_event = ctx.Event()
    out_q = ctx.Queue()

    p_a = ctx.Process(
        target=_race_worker,
        args=(str(db_path), attempt_a, faculty_id, 1, mode, "proc-race-A", ready_q, start_event, out_q),
    )
    p_b = ctx.Process(
        target=_race_worker,
        args=(str(db_path), attempt_b, faculty_id, 1, mode, "proc-race-B", ready_q, start_event, out_q),
    )
    p_a.start()
    p_b.start()

    # Release both processes together once both workers are ready
    ready_q.get(timeout=5.0)
    ready_q.get(timeout=5.0)
    start_event.set()

    p_a.join(timeout=15.0)
    p_b.join(timeout=15.0)

    results = [out_q.get(timeout=5.0), out_q.get(timeout=5.0)]
    results.sort(key=lambda r: r.get("connection_id", ""))
    return results


def _max_feasible_allocations(db_path: Path) -> int:
    """Compute exact bipartite maximum matching capacity over eligible students."""
    def _q(conn: sqlite3.Connection) -> tuple[list[str], dict[str, list[str]], dict[str, int]]:
        students = [
            r["student_id"]
            for r in conn.execute("SELECT student_id FROM students WHERE is_eligible = 1 ORDER BY student_id")
        ]
        fac_caps = {
            r["faculty_id"]: int(r["max_capacity"])
            for r in conn.execute("SELECT faculty_id, max_capacity FROM faculty WHERE is_accepting = 1")
        }
        adj: dict[str, list[str]] = {s: [] for s in students}
        rows = conn.execute(
            """
            SELECT rp.student_id, rp.faculty_id
            FROM ranked_preferences rp
            JOIN students s ON s.student_id = rp.student_id
            WHERE s.is_eligible = 1 AND rp.is_active = 1
            ORDER BY rp.student_id, rp.rank_order
            """
        ).fetchall()
        for r in rows:
            if r["faculty_id"] in fac_caps:
                adj[r["student_id"]].append(r["faculty_id"])
        return students, adj, fac_caps

    students, adj, fac_caps = run_read(db_path, _q)

    # Expand each faculty f into max_capacity unit slots
    slots = [f"{fid}#{i}" for fid, cap in fac_caps.items() for i in range(cap)]
    slot_owner: dict[str, str] = {}

    def _dfs(stu: str, seen: set[str]) -> bool:
        for fid in adj[stu]:
            for slot in slots:
                if not slot.startswith(f"{fid}#") or slot in seen:
                    continue
                seen.add(slot)
                if slot not in slot_owner or _dfs(slot_owner[slot], seen):
                    slot_owner[slot] = stu
                    return True
        return False

    matched = 0
    for stu in students:
        if _dfs(stu, set()):
            matched += 1
    return matched


def _export_diary_csv(db_path: Path, out_csv: Path) -> list[dict[str, Any]]:
    def _q(conn: sqlite3.Connection) -> list[dict[str, Any]]:
        rows = conn.execute(
            """
            SELECT log_id, request_id, attempt_id, revision_no, actor, actor_role,
                   event_type, from_state, to_state, outcome, reason, mode,
                   connection_id, created_at
            FROM audit_diary
            ORDER BY log_id ASC
            """
        ).fetchall()
        return [dict(r) for r in rows]

    diary = run_read(db_path, _q)
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "log_id",
        "request_id",
        "attempt_id",
        "revision_no",
        "actor",
        "actor_role",
        "event_type",
        "from_state",
        "to_state",
        "outcome",
        "reason",
        "mode",
        "connection_id",
        "created_at",
    ]
    with out_csv.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(diary)
    return diary


def _check_immutability_triggers(db_path: Path) -> dict[str, bool]:
    """Confirm SQLite triggers block UPDATE and DELETE on audit_diary and evidence_revisions."""
    conn = sqlite3.connect(str(db_path))
    checks: dict[str, bool] = {}
    try:
        for table, stmt in (
            ("audit_diary_no_update", "UPDATE audit_diary SET reason = 'tampered' WHERE log_id = 1"),
            ("audit_diary_no_delete", "DELETE FROM audit_diary WHERE log_id = 1"),
            ("evidence_no_update", "UPDATE evidence_revisions SET summary_text = 'tampered' WHERE revision_id = 1"),
            ("evidence_no_delete", "DELETE FROM evidence_revisions WHERE revision_id = 1"),
        ):
            try:
                conn.execute(stmt)
                conn.rollback()
                checks[table] = False
            except sqlite3.IntegrityError:
                conn.rollback()
                checks[table] = True
    finally:
        conn.close()
    return checks


def _parse_utc(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def _compute_metrics(db_path: Path, diary: list[dict[str, Any]], mode: str) -> dict[str, Any]:
    def _q(conn: sqlite3.Connection) -> dict[str, Any]:
        faculty = [dict(r) for r in conn.execute("SELECT * FROM faculty ORDER BY faculty_id")]
        allocs = [
            dict(r)
            for r in conn.execute(
                """
                SELECT a.*, pr.current_revision_no, s.is_eligible
                FROM allocations a
                JOIN project_requests pr ON pr.request_id = a.request_id
                JOIN students s ON s.student_id = a.student_id
                ORDER BY a.allocation_id
                """
            )
        ]
        eligible_with_pref = int(
            conn.execute(
                """
                SELECT COUNT(DISTINCT s.student_id) AS c
                FROM students s
                JOIN ranked_preferences rp ON rp.student_id = s.student_id
                WHERE s.is_eligible = 1 AND rp.is_active = 1
                """
            ).fetchone()["c"]
        )
        unresolved = [
            dict(r)
            for r in conn.execute(
                """
                SELECT pr.request_id,
                       (
                         SELECT ad.outcome
                         FROM audit_diary ad
                         WHERE ad.request_id = pr.request_id AND ad.event_type = 'CLOSED_UNRESOLVED'
                         ORDER BY ad.log_id DESC LIMIT 1
                       ) AS root_cause
                FROM project_requests pr
                WHERE pr.request_status = 'UNRESOLVED'
                ORDER BY pr.request_id
                """
            )
        ]
        decided_hops = [
            dict(r)
            for r in conn.execute(
                "SELECT activated_at, decided_at FROM faculty_requests WHERE decided_at IS NOT NULL"
            )
        ]
        open_hops = int(
            conn.execute(
                "SELECT COUNT(*) AS c FROM faculty_requests WHERE status IN ('ACTIVE_REVIEW', 'RETURNED', 'RESUBMITTED')"
            ).fetchone()["c"]
        )
        return {
            "faculty": faculty,
            "allocs": allocs,
            "eligible_with_pref": eligible_with_pref,
            "unresolved": unresolved,
            "decided_hops": decided_hops,
            "open_hops": open_hops,
        }

    data = run_read(db_path, _q)
    feasible_cap = _max_feasible_allocations(db_path)

    over_capacity = sum(1 for f in data["faculty"] if int(f["allocated_count"]) > int(f["max_capacity"]))
    stale_accepted = sum(1 for a in data["allocs"] if int(a["revision_no"]) < int(a["current_revision_no"]))
    valid_allocs = sum(
        1
        for a in data["allocs"]
        if int(a["is_eligible"]) == 1 and int(a["revision_no"]) == int(a["current_revision_no"])
    )

    cap_adj_cov = round((valid_allocs / feasible_cap) * 100.0, 2) if feasible_cap > 0 else None
    unadj_rate = (
        round((valid_allocs / data["eligible_with_pref"]) * 100.0, 2)
        if data["eligible_with_pref"] > 0
        else None
    )

    unresolved_breakdown: dict[str, int] = {
        "CAPACITY_EXHAUSTED": 0,
        "INELIGIBLE_STUDENT": 0,
        "POLICY_CLOSURE": 0,
    }
    for u in data["unresolved"]:
        key = u["root_cause"] or "UNKNOWN"
        unresolved_breakdown[key] = unresolved_breakdown.get(key, 0) + 1

    latencies_ms = [
        round((_parse_utc(h["decided_at"]) - _parse_utc(h["activated_at"])).total_seconds() * 1000.0, 2)
        for h in data["decided_hops"]
    ]
    latency_summary = {
        "count": len(latencies_ms),
        "median_ms": round(statistics.median(latencies_ms), 2) if latencies_ms else None,
        "min_ms": min(latencies_ms) if latencies_ms else None,
        "max_ms": max(latencies_ms) if latencies_ms else None,
    }

    required_fields = ("request_id", "revision_no", "actor", "created_at", "outcome", "reason")
    complete_rows = sum(
        1 for row in diary if all(row.get(k) is not None and str(row.get(k)).strip() != "" for k in required_fields)
    )
    traceability_pct = round((complete_rows / len(diary)) * 100.0, 2) if diary else 0.0

    return {
        "mode": mode,
        "total_allocations": len(data["allocs"]),
        "valid_allocations": valid_allocs,
        "feasible_capacity_limit": feasible_cap,
        "eligible_students_with_prefs": data["eligible_with_pref"],
        "over_capacity_allocations": over_capacity,
        "stale_decisions_accepted": stale_accepted,
        "capacity_adjusted_valid_coverage_pct": cap_adj_cov,
        "unadjusted_eligible_allocation_rate_pct": unadj_rate,
        "unresolved_total": len(data["unresolved"]),
        "unresolved_breakdown": unresolved_breakdown,
        "dangling_open_hops": data["open_hops"],
        "decision_latency_ms": latency_summary,
        "diary_rows": len(diary),
        "diary_traceability_pct": traceability_pct,
    }


def run_scenario_suite(mode: str) -> dict[str, Any]:
    db_path = DATA_DIR / f"w01_replay_{mode}.db"
    init_db(db_path, DEFAULT_SCHEMA_PATH, reset=True)
    seed = seed_database(db_path, DEFAULT_SEED_PATH)
    by_stu = {s["student_id"]: s for s in seed["students"]}

    def _sub(req_id: str, stu_id: str) -> dict[str, Any]:
        s = by_stu[stu_id]
        return submit_request(
            db_path,
            request_id=req_id,
            student_id=stu_id,
            project_title=s["project_title"],
            evidence_summary=s["initial_evidence_summary"],
            evidence_ref=s["initial_evidence_ref"],
            scenario_tag=s["scenario_tag"],
            mode=mode,
            connection_id=f"conn-submit-{stu_id}",
        )

    # Phase 1: Submit initial requests (hold S05 for exhaustion demo)
    r01 = _sub("R01", "S01")  # F01 (race A)
    r02 = _sub("R02", "S02")  # F01 (race B)
    r03 = _sub("R03", "S03")  # F02 (return/resubmit/stale approval)
    r04 = _sub("R04", "S04")  # F01 (timeout -> advance to F02)
    r06 = _sub("R06", "S06")  # F02 (reassign to F03 + coordinator override)
    r07 = _sub("R07", "S07")  # ineligible -> COORDINATOR_REVIEW
    r08 = _sub("R08", "S08")  # F03 (blocked after R06 takes F03)

    # Demo 1: Two separate processes / SQLite connections racing for F01's last slot
    race_results = _run_last_slot_race(db_path, r01["attempt_id"], r02["attempt_id"], "F01", mode)
    winners = [r for r in race_results if r.get("accepted") is True]
    losers = [r for r in race_results if r.get("accepted") is False]
    race_loser_next_hop: dict[str, Any] | None = None
    if len(losers) == 1:
        loser = losers[0]
        race_loser_next_hop = reject_request(
            db_path,
            attempt_id=loser["attempt_id"],
            faculty_id="F01",
            reason="F01 reached capacity after concurrent award",
            mode=mode,
            connection_id="conn-f01-advance-loser",
        )

    # Demo 2: Return -> revise (rev 2) -> delayed stale approval targeting rev 1
    return_request(
        db_path,
        attempt_id=r03["attempt_id"],
        faculty_id="F02",
        reason="Add dataset and evaluation metrics plan",
        mode=mode,
        connection_id="conn-f02-return",
    )
    resub_r03 = resubmit_evidence(
        db_path,
        request_id="R03",
        student_id="S03",
        evidence_summary="Updated scope with synthetic evaluation plan v2.",
        evidence_ref="syn_evidence_S03_v2.txt",
        mode=mode,
        connection_id="conn-s03-resubmit",
    )
    stale_attempt = accept_request(
        db_path,
        attempt_id=r03["attempt_id"],
        faculty_id="F02",
        target_revision_no=1,
        mode=mode,
        reason="Delayed approval referencing obsolete rev 1",
        connection_id="conn-stale-rev1",
    )
    r03_rev2_accept: dict[str, Any] | None = None
    if not stale_attempt["accepted"]:
        r03_rev2_accept = accept_request(
            db_path,
            attempt_id=r03["attempt_id"],
            faculty_id="F02",
            target_revision_no=resub_r03["new_revision_no"],
            mode=mode,
            reason="Approved after reviewing revised evidence v2",
            connection_id="conn-f02-accept-rev2",
        )

    # Demo 3: Review timeout on F01 advances R04 to rank-2 preference F02
    r04_timeout = timeout_request(
        db_path,
        attempt_id=r04["attempt_id"],
        reason="Simulated review window expiration on F01",
        force=True,
        mode=mode,
        connection_id="conn-sys-timeout",
    )
    r04_accept = None
    if r04_timeout.get("status") == "ACTIVE_REVIEW":
        r04_accept = accept_request(
            db_path,
            attempt_id=r04_timeout["attempt_id"],
            faculty_id=r04_timeout["faculty_id"],
            target_revision_no=1,
            mode=mode,
            reason="Accepted by next actionable preference after timeout",
            connection_id="conn-f02-accept-r04",
        )

    # Demo 4: Coordinator reassignment from F02 to F03 + coordinator override (fills F03: 1/1)
    r06_reassign = coordinator_reassign(
        db_path,
        request_id="R06",
        target_faculty_id="F03",
        reason="Load-balanced reassignment from F02 to F03",
        mode=mode,
        connection_id="conn-coord-reassign",
    )
    r06_override = coordinator_override(
        db_path,
        request_id="R06",
        target_faculty_id="F03",
        reason="Confirmed manual allocation following reassignment check",
        mode=mode,
        connection_id="conn-coord-override-r06",
    )

    # R08 attempts F03 (now full 1/1) -> rejected capacity -> F02 also full -> UNRESOLVED
    r08_cap_reject = accept_request(
        db_path,
        attempt_id=r08["attempt_id"],
        faculty_id="F03",
        target_revision_no=1,
        mode=mode,
        reason="Attempted acceptance after F03 filled",
        connection_id="conn-f03-full-check",
    )
    reject_request(
        db_path,
        attempt_id=r08["attempt_id"],
        faculty_id="F03",
        reason="No remaining capacity on F03",
        mode=mode,
        connection_id="conn-f03-decline-r08",
    )
    close_unresolved(
        db_path,
        request_id="R08",
        root_cause="CAPACITY_EXHAUSTED",
        mode=mode,
        connection_id="conn-coord-close-r08",
    )

    # Close race loser hop on F02 (now full 2/2) -> checks F03 (full 1/1) -> UNRESOLVED
    if race_loser_next_hop and race_loser_next_hop.get("status") == "ACTIVE_REVIEW":
        loser_req_id = race_loser_next_hop["request_id"]
        reject_request(
            db_path,
            attempt_id=race_loser_next_hop["attempt_id"],
            faculty_id=race_loser_next_hop["faculty_id"],
            reason="F02 reached capacity",
            mode=mode,
            connection_id="conn-f02-decline-loser",
        )
        close_unresolved(
            db_path,
            request_id=loser_req_id,
            root_cause="CAPACITY_EXHAUSTED",
            mode=mode,
            connection_id="conn-coord-close-loser",
        )

    # Demo 5: Exhausted preferences on submit (all 3 faculty full) + blocked coordinator override
    r05 = _sub("R05", "S05")
    r05_override_blocked = coordinator_override(
        db_path,
        request_id="R05",
        target_faculty_id="F02",
        reason="Verify override cannot breach full faculty capacity",
        mode=mode,
        connection_id="conn-coord-override-full",
    )
    close_unresolved(
        db_path,
        request_id="R05",
        root_cause="CAPACITY_EXHAUSTED",
        mode=mode,
        connection_id="conn-coord-close-r05",
    )

    # Close ineligible student R07
    close_unresolved(
        db_path,
        request_id="R07",
        root_cause="INELIGIBLE_STUDENT",
        mode=mode,
        connection_id="conn-coord-close-r07",
    )

    diary_csv = RESULTS_DIR / f"audit_diary_{mode}.csv"
    diary = _export_diary_csv(db_path, diary_csv)
    metrics = _compute_metrics(db_path, diary, mode)
    trigger_checks = _check_immutability_triggers(db_path)
    snapshot = get_snapshot(db_path)

    demo_checks = {
        "last_slot_race_exactly_one_accepted": len(winners) == 1 and len(losers) == 1,
        "stale_rev1_decision_rejected": stale_attempt["accepted"] is False,
        "timeout_advanced_to_next_preference": (
            r04_timeout.get("timed_out") is True and r04_timeout.get("faculty_id") == "F02"
        ),
        "diary_reconstructs_full_history": metrics["diary_traceability_pct"] == 100.0,
        "override_blocked_when_full": r05_override_blocked["outcome"] == "REJECTED_CAPACITY",
        "no_over_capacity_allocations": metrics["over_capacity_allocations"] == 0,
        "append_only_triggers_active": all(trigger_checks.values()),
    }

    return {
        "mode": mode,
        "dataset_label": seed["dataset_label"],
        "db_file": str(db_path.relative_to(PROJECT_ROOT)),
        "audit_diary_csv": str(diary_csv.relative_to(PROJECT_ROOT)),
        "demo_checks": demo_checks,
        "metrics": metrics,
        "race_workers": race_results,
        "stale_approval_attempt": stale_attempt,
        "r03_rev2_accept": r03_rev2_accept,
        "r04_timeout_transition": r04_timeout,
        "r04_accept": r04_accept,
        "r06_reassign": r06_reassign,
        "r06_override": r06_override,
        "r08_capacity_block": r08_cap_reject,
        "r05_exhaustion_submit": r05,
        "r05_override_blocked": r05_override_blocked,
        "r07_ineligible_submit": r07,
        "immutability_triggers": trigger_checks,
        "faculty_final_state": snapshot["faculty"],
    }


def _write_markdown_report(summary: dict[str, Any], out_md: Path) -> None:
    b = summary["modes"]["baseline"]
    rb = summary["modes"]["revision_bound"]
    bm = b["metrics"]
    rbm = rb["metrics"]

    lines = [
        "# W01 Initial Test Results & Known Failures (Week 2 Baseline)",
        "",
        f"**Dataset:** `{summary['dataset_label']}` (3 synthetic faculty, total capacity 4; 8 starter scenarios)  ",
        "**Concurrency Mode:** Two separate OS processes (`spawn`) opening independent SQLite connections (`BEGIN IMMEDIATE` + WAL + `busy_timeout = 5000 ms`).",
        "",
        "## 1. Side-by-Side Comparison (`baseline` vs. `revision_bound`)",
        "",
        "| Metric | Baseline | Revision-Bound | Target / Note |",
        "| :--- | ---: | ---: | :--- |",
        f"| Total finalized allocations | {bm['total_allocations']} | {rbm['total_allocations']} | Bounded by capacity = {rbm['feasible_capacity_limit']} |",
        f"| Valid allocations (capacity + current rev) | {bm['valid_allocations']} | {rbm['valid_allocations']} | Higher is better |",
        f"| Over-capacity allocations | {bm['over_capacity_allocations']} | {rbm['over_capacity_allocations']} | Target: 0 |",
        f"| Stale decisions accepted | {bm['stale_decisions_accepted']} | {rbm['stale_decisions_accepted']} | Target: 0 (`revision_bound`) |",
        f"| Capacity-adjusted valid coverage | {bm['capacity_adjusted_valid_coverage_pct']}% | {rbm['capacity_adjusted_valid_coverage_pct']}% | `valid / feasible_cap ({rbm['feasible_capacity_limit']})` |",
        f"| Unadjusted eligible rate (reference) | {bm['unadjusted_eligible_allocation_rate_pct']}% | {rbm['unadjusted_eligible_allocation_rate_pct']}% | `valid / eligible ({rbm['eligible_students_with_prefs']})` |",
        f"| Unresolved — `CAPACITY_EXHAUSTED` | {bm['unresolved_breakdown'].get('CAPACITY_EXHAUSTED', 0)} | {rbm['unresolved_breakdown'].get('CAPACITY_EXHAUSTED', 0)} | Seat shortage (not software failure) |",
        f"| Unresolved — `INELIGIBLE_STUDENT` | {bm['unresolved_breakdown'].get('INELIGIBLE_STUDENT', 0)} | {rbm['unresolved_breakdown'].get('INELIGIBLE_STUDENT', 0)} | Eligibility guard |",
        f"| Dangling open hops | {bm['dangling_open_hops']} | {rbm['dangling_open_hops']} | Target: 0 |",
        f"| Decision latency median (min–max, ms) | {bm['decision_latency_ms']['median_ms']} ({bm['decision_latency_ms']['min_ms']}–{bm['decision_latency_ms']['max_ms']}) | {rbm['decision_latency_ms']['median_ms']} ({rbm['decision_latency_ms']['min_ms']}–{rbm['decision_latency_ms']['max_ms']}) | Wall-clock hop time |",
        f"| Audit diary rows / completeness | {bm['diary_rows']} ({bm['diary_traceability_pct']}%) | {rbm['diary_rows']} ({rbm['diary_traceability_pct']}%) | Target: 100% |",
        "",
        "## 2. Mandatory Demo Pass Criteria",
        "",
        "| Check | Baseline | Revision-Bound |",
        "| :--- | :---: | :---: |",
    ]
    for key in rb["demo_checks"]:
        b_status = "PASS" if b["demo_checks"][key] else "FAIL"
        r_status = "PASS" if rb["demo_checks"][key] else "FAIL"
        lines.append(f"| `{key}` | {b_status} | {r_status} |")

    lines.extend(
        [
            "",
            "## 3. Separate-Connection Last-Slot Race Trace (`F01`, capacity = 1)",
            "",
            "| Mode | Connection ID | Attempt | Accepted | Outcome | Retries | Elapsed (ms) |",
            "| :--- | :--- | ---: | :---: | :--- | ---: | ---: |",
        ]
    )
    for mode_key in ("baseline", "revision_bound"):
        for w in summary["modes"][mode_key]["race_workers"]:
            lines.append(
                f"| `{mode_key}` | `{w.get('connection_id')}` | {w.get('attempt_id')} | "
                f"{w.get('accepted')} | `{w.get('outcome')}` | {w.get('retries', 0)} | {w.get('elapsed_ms')} |"
            )

    lines.extend(
        [
            "",
            "## 4. Known Failures & Open Gaps (Planned for Week 3)",
            "",
            "1. **Baseline fails `stale_rev1_decision_rejected` (expected by design):** Without revision binding, `baseline` accepts `R03` at obsolete `rev=1` after `S03` resubmitted `rev=2`, dropping valid coverage from 100.0% to 75.0%.",
            "2. **Small starter dataset only (8 histories):** Full 150-history benchmark (30 development / 120 held-out test) with randomized contention bursts, mid-review reassignments, and delayed approvals is scheduled for Week 3–4.",
            "3. **No web UI or CLI interactive layer yet:** Current Week 2 deliverable validates the headless SQLite engine and automated replay harness; student/faculty/coordinator views follow next.",
            "4. **Synthetic timer trigger (`force=True`):** Timeout advancement is tested with deterministic replay forcing rather than a wall-clock background scheduler; automatic deadline sweep replay is slated for Week 3.",
            "5. **Retry path not forced to `LOCK_TIMEOUT`:** With `busy_timeout=5000 ms`, the 2-process race serialized inside SQLite without exhausting `max_retries=5`. Heavy multi-writer lock-contention tests (e.g., 8+ concurrent writers and short busy timeouts) remain to be tested in Week 3.",
            "",
        ]
    )
    out_md.write_text("\n".join(lines), encoding="utf-8")


def main() -> None:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    summary: dict[str, Any] = {
        "dataset_label": json.loads(DEFAULT_SEED_PATH.read_text(encoding="utf-8"))["dataset_label"],
        "modes": {},
    }
    for mode in ("baseline", "revision_bound"):
        summary["modes"][mode] = run_scenario_suite(mode)

    out_json = RESULTS_DIR / "replay_summary.json"
    out_json.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    out_md = RESULTS_DIR / "initial_test_results.md"
    _write_markdown_report(summary, out_md)

    print("=== W01 REPLAY COMPLETE ===")
    for mode in ("baseline", "revision_bound"):
        m = summary["modes"][mode]["metrics"]
        c = summary["modes"][mode]["demo_checks"]
        print(
            f"[{mode}] alloc={m['total_allocations']}, valid={m['valid_allocations']}/{m['feasible_capacity_limit']} "
            f"({m['capacity_adjusted_valid_coverage_pct']}%), over_cap={m['over_capacity_allocations']}, "
            f"stale={m['stale_decisions_accepted']}, diary={m['diary_rows']} ({m['diary_traceability_pct']}%), "
            f"stale_rejected={c['stale_rev1_decision_rejected']}, race_one_winner={c['last_slot_race_exactly_one_accepted']}"
        )
    print(f"Saved: {out_json.relative_to(PROJECT_ROOT)}")
    print(f"Saved: {out_md.relative_to(PROJECT_ROOT)}")


if __name__ == "__main__":
    main()