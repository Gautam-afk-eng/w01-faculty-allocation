from __future__ import annotations

import json
import re
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from db import DEFAULT_DB_PATH, DEFAULT_SEED_PATH, run_read, run_write_tx, utc_now

VALID_MODES = ("baseline", "revision_bound")
VALID_UNRESOLVED_CAUSES = ("CAPACITY_EXHAUSTED", "INELIGIBLE_STUDENT", "POLICY_CLOSURE")
DEFAULT_REVIEW_WINDOW_SECONDS = 3600

_CANONICAL_UTC_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")


def _validate_mode(mode: str) -> None:
    if mode not in VALID_MODES:
        raise ValueError(f"mode must be one of {VALID_MODES}, got {mode!r}")


def _parse_utc_instant(ts: str) -> datetime:
    """Validate strict canonical UTC format (YYYY-MM-DDTHH:MM:SS.mmmZ) and return aware datetime."""
    if not isinstance(ts, str) or not _CANONICAL_UTC_RE.match(ts):
        raise ValueError(
            f"Timestamp must be canonical UTC (YYYY-MM-DDTHH:MM:SS.mmmZ), got {ts!r}"
        )
    dt = datetime.fromisoformat(ts[:-1] + "+00:00")
    if dt.tzinfo is None or dt.utcoffset() != timedelta(0):
        raise ValueError(f"Timestamp must be UTC: {ts!r}")
    return dt


def _deadline_iso(now_str: str, window_seconds: int = DEFAULT_REVIEW_WINDOW_SECONDS) -> str:
    dt = _parse_utc_instant(now_str)
    return (dt + timedelta(seconds=window_seconds)).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _log_event(
    conn: sqlite3.Connection,
    *,
    request_id: str,
    attempt_id: int | None,
    revision_no: int | None,
    actor: str,
    actor_role: str,
    event_type: str,
    from_state: str | None,
    to_state: str | None,
    outcome: str,
    reason: str,
    mode: str,
    connection_id: str,
    created_at: str | None = None,
) -> None:
    conn.execute(
        """
        INSERT INTO audit_diary (
            request_id, attempt_id, revision_no, actor, actor_role,
            event_type, from_state, to_state, outcome, reason,
            mode, connection_id, created_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            request_id,
            attempt_id,
            revision_no,
            actor,
            actor_role,
            event_type,
            from_state,
            to_state,
            outcome,
            reason,
            mode,
            connection_id,
            created_at or utc_now(),
        ),
    )


def _check_duplicate_decision(
    conn: sqlite3.Connection,
    *,
    decision_id: str | None,
    mode: str,
    connection_id: str,
    now_str: str,
) -> dict[str, Any] | None:
    """Return prior result if decision_id was already processed; never mutate state twice."""
    if not decision_id:
        return None
    existing = conn.execute(
        "SELECT * FROM processed_decisions WHERE decision_id = ?",
        (decision_id,),
    ).fetchone()
    if existing is None:
        return None

    prior = json.loads(existing["response_json"])
    _log_event(
        conn,
        request_id=existing["request_id"],
        attempt_id=existing["attempt_id"],
        revision_no=existing["target_revision_no"],
        actor=existing["actor"],
        actor_role=existing["actor_role"],
        event_type="DUPLICATE_DECISION_IGNORED",
        from_state=None,
        to_state=None,
        outcome="DUPLICATE_IGNORED",
        reason=f"Duplicate decision_id={decision_id} ignored (original outcome={existing['outcome']})",
        mode=mode,
        connection_id=connection_id,
        created_at=now_str,
    )
    return {
        **prior,
        "duplicate": True,
        "decision_id": decision_id,
        "original_outcome": existing["outcome"],
        "outcome": "DUPLICATE_IGNORED",
    }


def _record_decision(
    conn: sqlite3.Connection,
    *,
    decision_id: str | None,
    request_id: str,
    attempt_id: int | None,
    target_revision_no: int | None,
    decision_type: str,
    actor: str,
    actor_role: str,
    outcome: str,
    response: dict[str, Any],
    now_str: str,
) -> None:
    if not decision_id:
        return
    conn.execute(
        """
        INSERT INTO processed_decisions (
            decision_id, request_id, attempt_id, target_revision_no,
            decision_type, actor, actor_role, outcome, response_json, created_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            decision_id,
            request_id,
            attempt_id,
            target_revision_no,
            decision_type,
            actor,
            actor_role,
            outcome,
            json.dumps(response),
            now_str,
        ),
    )


def seed_database(
    db_path: Path | str = DEFAULT_DB_PATH,
    seed_path: Path | str = DEFAULT_SEED_PATH,
) -> dict[str, Any]:
    """Load synthetic faculty profiles, students, and ranked preferences."""
    payload = json.loads(Path(seed_path).read_text(encoding="utf-8"))

    def _tx(conn: sqlite3.Connection, _conn_id: str) -> dict[str, Any]:
        for fac in payload["faculty"]:
            conn.execute(
                """
                INSERT INTO faculty (faculty_id, faculty_code, display_name, research_area, max_capacity, is_accepting)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    fac["faculty_id"],
                    fac["faculty_code"],
                    fac["display_name"],
                    fac["research_area"],
                    fac["max_capacity"],
                    fac["is_accepting"],
                ),
            )
        for stu in payload["students"]:
            conn.execute(
                """
                INSERT INTO students (student_id, student_code, full_name, stream, is_eligible)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    stu["student_id"],
                    stu["student_code"],
                    stu["full_name"],
                    stu["stream"],
                    stu["is_eligible"],
                ),
            )
            for rank_order, faculty_id in enumerate(stu["ranked_preferences"], start=1):
                conn.execute(
                    """
                    INSERT INTO ranked_preferences (student_id, faculty_id, rank_order, is_active)
                    VALUES (?, ?, ?, 1)
                    """,
                    (stu["student_id"], faculty_id, rank_order),
                )
        return {
            "dataset_label": payload["dataset_label"],
            "faculty_count": len(payload["faculty"]),
            "student_count": len(payload["students"]),
        }

    run_write_tx(db_path, _tx, connection_id="seed")
    return payload


def _activate_next_preference(
    conn: sqlite3.Connection,
    *,
    request_id: str,
    student_id: str,
    current_revision_no: int,
    from_request_state: str,
    mode: str,
    connection_id: str,
    now_str: str,
    review_window_seconds: int = DEFAULT_REVIEW_WINDOW_SECONDS,
) -> dict[str, Any]:
    """Activate the highest-ranked untried faculty preference with open capacity."""
    prefs = conn.execute(
        """
        SELECT rp.faculty_id, rp.rank_order, f.is_accepting, f.allocated_count, f.max_capacity
        FROM ranked_preferences rp
        JOIN faculty f ON f.faculty_id = rp.faculty_id
        WHERE rp.student_id = ? AND rp.is_active = 1
        ORDER BY rp.rank_order ASC
        """,
        (student_id,),
    ).fetchall()

    tried_rows = conn.execute(
        "SELECT DISTINCT faculty_id FROM faculty_requests WHERE request_id = ?",
        (request_id,),
    ).fetchall()
    tried_faculty = {row["faculty_id"] for row in tried_rows}

    saw_untried_closed_or_full = False
    chosen: sqlite3.Row | None = None
    for row in prefs:
        if row["faculty_id"] in tried_faculty:
            continue
        if row["is_accepting"] == 1 and row["allocated_count"] < row["max_capacity"]:
            chosen = row
            break
        saw_untried_closed_or_full = True

    if chosen is not None:
        deadline = _deadline_iso(now_str, review_window_seconds)
        cur = conn.execute(
            """
            INSERT INTO faculty_requests (
                request_id, student_id, faculty_id, pref_rank,
                opened_at_revision_no, status, review_deadline, activated_at
            )
            VALUES (?, ?, ?, ?, ?, 'ACTIVE_REVIEW', ?, ?)
            """,
            (
                request_id,
                student_id,
                chosen["faculty_id"],
                chosen["rank_order"],
                current_revision_no,
                deadline,
                now_str,
            ),
        )
        attempt_id = int(cur.lastrowid)
        conn.execute(
            "UPDATE project_requests SET request_status = 'ACTIVE_REVIEW', updated_at = ? WHERE request_id = ?",
            (now_str, request_id),
        )
        _log_event(
            conn,
            request_id=request_id,
            attempt_id=attempt_id,
            revision_no=current_revision_no,
            actor="SYSTEM",
            actor_role="SYSTEM",
            event_type="PREFERENCE_ACTIVATED",
            from_state=from_request_state,
            to_state="ACTIVE_REVIEW",
            outcome="ACTIVATED",
            reason=f"Activated rank {chosen['rank_order']} preference {chosen['faculty_id']}",
            mode=mode,
            connection_id=connection_id,
            created_at=now_str,
        )
        return {
            "status": "ACTIVE_REVIEW",
            "attempt_id": attempt_id,
            "faculty_id": chosen["faculty_id"],
            "pref_rank": chosen["rank_order"],
        }

    root_cause = "CAPACITY_EXHAUSTED" if saw_untried_closed_or_full else "PREFERENCES_EXHAUSTED"
    conn.execute(
        "UPDATE project_requests SET request_status = 'EXHAUSTED', updated_at = ? WHERE request_id = ?",
        (now_str, request_id),
    )
    _log_event(
        conn,
        request_id=request_id,
        attempt_id=None,
        revision_no=current_revision_no,
        actor="SYSTEM",
        actor_role="SYSTEM",
        event_type="PREFERENCES_EXHAUSTED",
        from_state=from_request_state,
        to_state="EXHAUSTED",
        outcome="EXHAUSTED",
        reason=root_cause,
        mode=mode,
        connection_id=connection_id,
        created_at=now_str,
    )
    conn.execute(
        "UPDATE project_requests SET request_status = 'COORDINATOR_REVIEW', updated_at = ? WHERE request_id = ?",
        (now_str, request_id),
    )
    _log_event(
        conn,
        request_id=request_id,
        attempt_id=None,
        revision_no=current_revision_no,
        actor="SYSTEM",
        actor_role="SYSTEM",
        event_type="ESCALATED_TO_COORDINATOR",
        from_state="EXHAUSTED",
        to_state="COORDINATOR_REVIEW",
        outcome="ESCALATED",
        reason=f"Auto-escalated after exhaustion ({root_cause})",
        mode=mode,
        connection_id=connection_id,
        created_at=now_str,
    )
    return {"status": "COORDINATOR_REVIEW", "attempt_id": None, "root_cause": root_cause}


def submit_request(
    db_path: Path | str,
    *,
    request_id: str,
    student_id: str,
    project_title: str,
    evidence_summary: str,
    evidence_ref: str,
    scenario_tag: str = "manual",
    mode: str = "revision_bound",
    review_window_seconds: int = DEFAULT_REVIEW_WINDOW_SECONDS,
    connection_id: str | None = None,
) -> dict[str, Any]:
    """Create a DRAFT request, submit revision 1, and route to the first valid preference."""
    _validate_mode(mode)

    def _tx(conn: sqlite3.Connection, conn_id: str) -> dict[str, Any]:
        now_str = utc_now()
        student = conn.execute(
            "SELECT student_id, is_eligible FROM students WHERE student_id = ?",
            (student_id,),
        ).fetchone()
        if student is None:
            raise ValueError(f"Unknown student_id: {student_id}")

        pref_count = conn.execute(
            "SELECT COUNT(*) AS c FROM ranked_preferences WHERE student_id = ? AND is_active = 1",
            (student_id,),
        ).fetchone()["c"]
        if pref_count < 1:
            raise ValueError(f"Student {student_id} has no active ranked preferences")

        conn.execute(
            """
            INSERT INTO project_requests (
                request_id, student_id, project_title, scenario_tag,
                request_status, current_revision_no, created_at, updated_at
            )
            VALUES (?, ?, ?, ?, 'DRAFT', 1, ?, ?)
            """,
            (request_id, student_id, project_title, scenario_tag, now_str, now_str),
        )
        _log_event(
            conn,
            request_id=request_id,
            attempt_id=None,
            revision_no=1,
            actor=student_id,
            actor_role="STUDENT",
            event_type="REQUEST_CREATED",
            from_state=None,
            to_state="DRAFT",
            outcome="CREATED",
            reason=f"Created draft ({scenario_tag})",
            mode=mode,
            connection_id=conn_id,
            created_at=now_str,
        )
        conn.execute(
            """
            INSERT INTO evidence_revisions (request_id, revision_no, summary_text, evidence_ref, submitted_by, submitted_at)
            VALUES (?, 1, ?, ?, ?, ?)
            """,
            (request_id, evidence_summary, evidence_ref, student_id, now_str),
        )
        conn.execute(
            "UPDATE project_requests SET request_status = 'SUBMITTED', updated_at = ? WHERE request_id = ?",
            (now_str, request_id),
        )
        _log_event(
            conn,
            request_id=request_id,
            attempt_id=None,
            revision_no=1,
            actor=student_id,
            actor_role="STUDENT",
            event_type="REQUEST_SUBMITTED",
            from_state="DRAFT",
            to_state="SUBMITTED",
            outcome="SUBMITTED",
            reason=f"Submitted initial evidence ({evidence_ref})",
            mode=mode,
            connection_id=conn_id,
            created_at=now_str,
        )

        if student["is_eligible"] != 1:
            conn.execute(
                "UPDATE project_requests SET request_status = 'COORDINATOR_REVIEW', updated_at = ? WHERE request_id = ?",
                (now_str, request_id),
            )
            _log_event(
                conn,
                request_id=request_id,
                attempt_id=None,
                revision_no=1,
                actor="SYSTEM",
                actor_role="SYSTEM",
                event_type="INELIGIBLE_ESCALATED",
                from_state="SUBMITTED",
                to_state="COORDINATOR_REVIEW",
                outcome="ESCALATED",
                reason="INELIGIBLE_STUDENT",
                mode=mode,
                connection_id=conn_id,
                created_at=now_str,
            )
            return {
                "request_id": request_id,
                "status": "COORDINATOR_REVIEW",
                "attempt_id": None,
                "root_cause": "INELIGIBLE_STUDENT",
            }

        route = _activate_next_preference(
            conn,
            request_id=request_id,
            student_id=student_id,
            current_revision_no=1,
            from_request_state="SUBMITTED",
            mode=mode,
            connection_id=conn_id,
            now_str=now_str,
            review_window_seconds=review_window_seconds,
        )
        return {"request_id": request_id, **route}

    return run_write_tx(db_path, _tx, connection_id=connection_id)


def accept_request(
    db_path: Path | str,
    *,
    attempt_id: int,
    faculty_id: str,
    target_revision_no: int,
    mode: str = "revision_bound",
    reason: str = "Approved by faculty reviewer",
    decision_id: str | None = None,
    now_utc: str | None = None,
    simulate_delay_s: float = 0.0,
    connection_id: str | None = None,
) -> dict[str, Any]:
    """Atomically check revision, deadline, capacity, and duplicate decision guards."""
    _validate_mode(mode)

    def _tx(conn: sqlite3.Connection, conn_id: str) -> dict[str, Any]:
        if simulate_delay_s > 0:
            time.sleep(simulate_delay_s)

        # Authoritative time read after acquiring BEGIN IMMEDIATE write lock;
        # now_utc is strictly for deterministic test injection.
        now_str = now_utc if now_utc is not None else utc_now()
        now_dt = _parse_utc_instant(now_str)

        dup = _check_duplicate_decision(
            conn, decision_id=decision_id, mode=mode, connection_id=conn_id, now_str=now_str
        )
        if dup is not None:
            return dup

        hop = conn.execute("SELECT * FROM faculty_requests WHERE attempt_id = ?", (attempt_id,)).fetchone()
        if hop is None:
            raise ValueError(f"Unknown attempt_id: {attempt_id}")

        req = conn.execute("SELECT * FROM project_requests WHERE request_id = ?", (hop["request_id"],)).fetchone()
        student = conn.execute("SELECT * FROM students WHERE student_id = ?", (hop["student_id"],)).fetchone()
        faculty = conn.execute("SELECT * FROM faculty WHERE faculty_id = ?", (faculty_id,)).fetchone()
        if faculty is None:
            raise ValueError(f"Unknown faculty_id: {faculty_id}")

        def _reject(event_type: str, outcome: str, reject_reason: str) -> dict[str, Any]:
            _log_event(
                conn,
                request_id=req["request_id"],
                attempt_id=attempt_id,
                revision_no=target_revision_no,
                actor=faculty_id,
                actor_role="FACULTY",
                event_type=event_type,
                from_state=hop["status"],
                to_state=hop["status"],
                outcome=outcome,
                reason=reject_reason,
                mode=mode,
                connection_id=conn_id,
                created_at=now_str,
            )
            res = {
                "request_id": req["request_id"],
                "attempt_id": attempt_id,
                "accepted": False,
                "outcome": outcome,
                "reason": reject_reason,
                "decision_id": decision_id,
            }
            _record_decision(
                conn,
                decision_id=decision_id,
                request_id=req["request_id"],
                attempt_id=attempt_id,
                target_revision_no=target_revision_no,
                decision_type="ACCEPT",
                actor=faculty_id,
                actor_role="FACULTY",
                outcome=outcome,
                response=res,
                now_str=now_str,
            )
            return res

        if hop["faculty_id"] != faculty_id:
            return _reject("ACCEPT_REJECTED_ACTOR", "REJECTED_WRONG_ACTOR", f"Hop owned by {hop['faculty_id']}, not {faculty_id}")

        if hop["status"] not in ("ACTIVE_REVIEW", "RESUBMITTED"):
            return _reject("ACCEPT_REJECTED_STATE", "REJECTED_INVALID_STATE", f"Hop status is {hop['status']}")

        existing_alloc = conn.execute(
            "SELECT allocation_id FROM allocations WHERE request_id = ? OR student_id = ?",
            (req["request_id"], req["student_id"]),
        ).fetchone()
        if existing_alloc is not None or req["request_status"] == "ALLOCATED":
            return _reject("ACCEPT_REJECTED_DUPLICATE", "REJECTED_ALREADY_ALLOCATED", "Request already has a finalized allocation")

        if student["is_eligible"] != 1:
            return _reject("ACCEPT_REJECTED_INELIGIBLE", "REJECTED_INELIGIBLE", "Student is not eligible")

        # Authoritative deadline policy in revision_bound: expiry takes effect AT review_deadline
        if mode == "revision_bound" and hop["review_deadline"] is not None:
            deadline_dt = _parse_utc_instant(hop["review_deadline"])
            if now_dt >= deadline_dt:
                return _reject(
                    "ACCEPT_REJECTED_EXPIRED",
                    "REJECTED_DEADLINE_EXPIRED",
                    f"now={now_str} >= review_deadline={hop['review_deadline']}",
                )

        if faculty["is_accepting"] != 1 or faculty["allocated_count"] >= faculty["max_capacity"]:
            return _reject(
                "ACCEPT_REJECTED_CAPACITY",
                "REJECTED_CAPACITY",
                f"{faculty_id} full or closed ({faculty['allocated_count']}/{faculty['max_capacity']})",
            )

        is_stale = target_revision_no != req["current_revision_no"]
        if mode == "revision_bound" and is_stale:
            return _reject(
                "STALE_DECISION_REJECTED",
                "REJECTED_STALE_REVISION",
                f"target_rev={target_revision_no} != current_rev={req['current_revision_no']}",
            )

        note = reason
        if mode == "baseline" and is_stale:
            note = f"{reason} [STALE ACCEPTED IN BASELINE: target_rev={target_revision_no}, current_rev={req['current_revision_no']}]"

        conn.execute(
            """
            INSERT INTO allocations (
                request_id, student_id, faculty_id, attempt_id, revision_no,
                mode, allocation_source, allocated_by, allocated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, 'FACULTY_ACCEPT', ?, ?)
            """,
            (req["request_id"], req["student_id"], faculty_id, attempt_id, target_revision_no, mode, faculty_id, now_str),
        )
        conn.execute("UPDATE faculty SET allocated_count = allocated_count + 1 WHERE faculty_id = ?", (faculty_id,))
        conn.execute(
            "UPDATE faculty_requests SET status = 'ACCEPTED', decided_at = ?, decision_actor = ?, decision_reason = ? WHERE attempt_id = ?",
            (now_str, faculty_id, note, attempt_id),
        )
        conn.execute("UPDATE project_requests SET request_status = 'ALLOCATED', updated_at = ? WHERE request_id = ?", (now_str, req["request_id"]))
        outcome = "STALE_ACCEPTED" if is_stale else "ALLOCATED"
        _log_event(
            conn,
            request_id=req["request_id"],
            attempt_id=attempt_id,
            revision_no=target_revision_no,
            actor=faculty_id,
            actor_role="FACULTY",
            event_type="FACULTY_ACCEPTED",
            from_state=hop["status"],
            to_state="ALLOCATED",
            outcome=outcome,
            reason=note,
            mode=mode,
            connection_id=conn_id,
            created_at=now_str,
        )
        res = {
            "request_id": req["request_id"],
            "attempt_id": attempt_id,
            "faculty_id": faculty_id,
            "accepted": True,
            "stale_accepted": is_stale,
            "revision_no": target_revision_no,
            "current_revision_no": req["current_revision_no"],
            "outcome": outcome,
            "decision_id": decision_id,
        }
        _record_decision(
            conn,
            decision_id=decision_id,
            request_id=req["request_id"],
            attempt_id=attempt_id,
            target_revision_no=target_revision_no,
            decision_type="ACCEPT",
            actor=faculty_id,
            actor_role="FACULTY",
            outcome=outcome,
            response=res,
            now_str=now_str,
        )
        return res

    return run_write_tx(db_path, _tx, connection_id=connection_id)


def return_request(
    db_path: Path | str,
    *,
    attempt_id: int,
    faculty_id: str,
    reason: str,
    expected_revision_no: int | None = None,
    decision_id: str | None = None,
    now_utc: str | None = None,
    mode: str = "revision_bound",
    connection_id: str | None = None,
) -> dict[str, Any]:
    """Return an active request for revision, bound to expected_revision_no and decision_id."""
    _validate_mode(mode)
    if not reason.strip():
        raise ValueError("Return reason must not be empty")

    def _tx(conn: sqlite3.Connection, conn_id: str) -> dict[str, Any]:
        now_str = now_utc if now_utc is not None else utc_now()
        _parse_utc_instant(now_str)

        dup = _check_duplicate_decision(
            conn, decision_id=decision_id, mode=mode, connection_id=conn_id, now_str=now_str
        )
        if dup is not None:
            return dup

        hop = conn.execute("SELECT * FROM faculty_requests WHERE attempt_id = ?", (attempt_id,)).fetchone()
        if hop is None:
            raise ValueError(f"Unknown attempt_id: {attempt_id}")
        if hop["faculty_id"] != faculty_id or hop["status"] != "ACTIVE_REVIEW":
            raise ValueError(f"Cannot return attempt {attempt_id} owned by {hop['faculty_id']} in state {hop['status']}")

        req = conn.execute("SELECT * FROM project_requests WHERE request_id = ?", (hop["request_id"],)).fetchone()
        target_rev = int(req["current_revision_no"]) if expected_revision_no is None else int(expected_revision_no)

        if mode == "revision_bound" and target_rev != int(req["current_revision_no"]):
            reject_reason = f"target_rev={target_rev} != current_rev={req['current_revision_no']}"
            _log_event(
                conn,
                request_id=req["request_id"],
                attempt_id=attempt_id,
                revision_no=target_rev,
                actor=faculty_id,
                actor_role="FACULTY",
                event_type="STALE_DECISION_REJECTED",
                from_state=hop["status"],
                to_state=hop["status"],
                outcome="REJECTED_STALE_REVISION",
                reason=reject_reason,
                mode=mode,
                connection_id=conn_id,
                created_at=now_str,
            )
            res = {
                "request_id": req["request_id"],
                "attempt_id": attempt_id,
                "returned": False,
                "status": hop["status"],
                "outcome": "REJECTED_STALE_REVISION",
                "reason": reject_reason,
                "decision_id": decision_id,
            }
            _record_decision(
                conn,
                decision_id=decision_id,
                request_id=req["request_id"],
                attempt_id=attempt_id,
                target_revision_no=target_rev,
                decision_type="RETURN",
                actor=faculty_id,
                actor_role="FACULTY",
                outcome="REJECTED_STALE_REVISION",
                response=res,
                now_str=now_str,
            )
            return res

        conn.execute(
            "UPDATE faculty_requests SET status = 'RETURNED', decision_actor = ?, decision_reason = ? WHERE attempt_id = ?",
            (faculty_id, reason, attempt_id),
        )
        conn.execute(
            "UPDATE project_requests SET request_status = 'RETURNED', updated_at = ? WHERE request_id = ?",
            (now_str, req["request_id"]),
        )
        _log_event(
            conn,
            request_id=req["request_id"],
            attempt_id=attempt_id,
            revision_no=req["current_revision_no"],
            actor=faculty_id,
            actor_role="FACULTY",
            event_type="FACULTY_RETURNED",
            from_state="ACTIVE_REVIEW",
            to_state="RETURNED",
            outcome="RETURNED",
            reason=reason,
            mode=mode,
            connection_id=conn_id,
            created_at=now_str,
        )
        res = {
            "request_id": req["request_id"],
            "attempt_id": attempt_id,
            "returned": True,
            "status": "RETURNED",
            "revision_no": req["current_revision_no"],
            "outcome": "RETURNED",
            "decision_id": decision_id,
        }
        _record_decision(
            conn,
            decision_id=decision_id,
            request_id=req["request_id"],
            attempt_id=attempt_id,
            target_revision_no=target_rev,
            decision_type="RETURN",
            actor=faculty_id,
            actor_role="FACULTY",
            outcome="RETURNED",
            response=res,
            now_str=now_str,
        )
        return res

    return run_write_tx(db_path, _tx, connection_id=connection_id)


def resubmit_evidence(
    db_path: Path | str,
    *,
    request_id: str,
    student_id: str,
    evidence_summary: str,
    evidence_ref: str,
    mode: str = "revision_bound",
    review_window_seconds: int = DEFAULT_REVIEW_WINDOW_SECONDS,
    connection_id: str | None = None,
) -> dict[str, Any]:
    """Insert a new evidence revision, increment revision_no, and reactivate the same hop."""
    _validate_mode(mode)

    def _tx(conn: sqlite3.Connection, conn_id: str) -> dict[str, Any]:
        now_str = utc_now()
        req = conn.execute("SELECT * FROM project_requests WHERE request_id = ?", (request_id,)).fetchone()
        if req is None:
            raise ValueError(f"Unknown request_id: {request_id}")
        if req["student_id"] != student_id or req["request_status"] != "RETURNED":
            raise ValueError(f"Request {request_id} cannot be resubmitted by {student_id} in state {req['request_status']}")

        hop = conn.execute(
            "SELECT * FROM faculty_requests WHERE request_id = ? AND status = 'RETURNED'",
            (request_id,),
        ).fetchone()
        if hop is None:
            raise ValueError(f"No RETURNED faculty hop found for {request_id}")

        new_rev = int(req["current_revision_no"]) + 1
        conn.execute(
            """
            INSERT INTO evidence_revisions (request_id, revision_no, summary_text, evidence_ref, submitted_by, submitted_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (request_id, new_rev, evidence_summary, evidence_ref, student_id, now_str),
        )
        conn.execute(
            "UPDATE project_requests SET current_revision_no = ?, request_status = 'RESUBMITTED', updated_at = ? WHERE request_id = ?",
            (new_rev, now_str, request_id),
        )
        conn.execute(
            "UPDATE faculty_requests SET status = 'RESUBMITTED' WHERE attempt_id = ?",
            (hop["attempt_id"],),
        )
        _log_event(
            conn,
            request_id=request_id,
            attempt_id=int(hop["attempt_id"]),
            revision_no=new_rev,
            actor=student_id,
            actor_role="STUDENT",
            event_type="EVIDENCE_RESUBMITTED",
            from_state="RETURNED",
            to_state="RESUBMITTED",
            outcome="RESUBMITTED",
            reason=f"Uploaded revised evidence {evidence_ref} (rev {new_rev})",
            mode=mode,
            connection_id=conn_id,
            created_at=now_str,
        )

        new_deadline = _deadline_iso(now_str, review_window_seconds)
        conn.execute(
            "UPDATE faculty_requests SET status = 'ACTIVE_REVIEW', review_deadline = ? WHERE attempt_id = ?",
            (new_deadline, hop["attempt_id"]),
        )
        conn.execute(
            "UPDATE project_requests SET request_status = 'ACTIVE_REVIEW', updated_at = ? WHERE request_id = ?",
            (now_str, request_id),
        )
        _log_event(
            conn,
            request_id=request_id,
            attempt_id=int(hop["attempt_id"]),
            revision_no=new_rev,
            actor="SYSTEM",
            actor_role="SYSTEM",
            event_type="HOP_REACTIVATED",
            from_state="RESUBMITTED",
            to_state="ACTIVE_REVIEW",
            outcome="REACTIVATED",
            reason=f"Re-opened {hop['faculty_id']} review at rev {new_rev}; opened_at_revision_no remains {hop['opened_at_revision_no']}",
            mode=mode,
            connection_id=conn_id,
            created_at=now_str,
        )
        return {
            "request_id": request_id,
            "attempt_id": int(hop["attempt_id"]),
            "faculty_id": hop["faculty_id"],
            "new_revision_no": new_rev,
            "status": "ACTIVE_REVIEW",
        }

    return run_write_tx(db_path, _tx, connection_id=connection_id)


def reject_request(
    db_path: Path | str,
    *,
    attempt_id: int,
    faculty_id: str,
    reason: str = "Declined by faculty",
    expected_revision_no: int | None = None,
    decision_id: str | None = None,
    now_utc: str | None = None,
    mode: str = "revision_bound",
    connection_id: str | None = None,
) -> dict[str, Any]:
    """Reject the active hop (bound to revision & decision_id) and route sequentially."""
    _validate_mode(mode)

    def _tx(conn: sqlite3.Connection, conn_id: str) -> dict[str, Any]:
        now_str = now_utc if now_utc is not None else utc_now()
        _parse_utc_instant(now_str)

        dup = _check_duplicate_decision(
            conn, decision_id=decision_id, mode=mode, connection_id=conn_id, now_str=now_str
        )
        if dup is not None:
            return dup

        hop = conn.execute("SELECT * FROM faculty_requests WHERE attempt_id = ?", (attempt_id,)).fetchone()
        if hop is None:
            raise ValueError(f"Unknown attempt_id: {attempt_id}")
        if hop["faculty_id"] != faculty_id or hop["status"] != "ACTIVE_REVIEW":
            raise ValueError(f"Cannot reject attempt {attempt_id} owned by {hop['faculty_id']} in state {hop['status']}")

        req = conn.execute("SELECT * FROM project_requests WHERE request_id = ?", (hop["request_id"],)).fetchone()
        target_rev = int(req["current_revision_no"]) if expected_revision_no is None else int(expected_revision_no)

        if mode == "revision_bound" and target_rev != int(req["current_revision_no"]):
            reject_reason = f"target_rev={target_rev} != current_rev={req['current_revision_no']}"
            _log_event(
                conn,
                request_id=req["request_id"],
                attempt_id=attempt_id,
                revision_no=target_rev,
                actor=faculty_id,
                actor_role="FACULTY",
                event_type="STALE_DECISION_REJECTED",
                from_state=hop["status"],
                to_state=hop["status"],
                outcome="REJECTED_STALE_REVISION",
                reason=reject_reason,
                mode=mode,
                connection_id=conn_id,
                created_at=now_str,
            )
            res = {
                "request_id": req["request_id"],
                "attempt_id": attempt_id,
                "rejected": False,
                "status": hop["status"],
                "outcome": "REJECTED_STALE_REVISION",
                "reason": reject_reason,
                "decision_id": decision_id,
            }
            _record_decision(
                conn,
                decision_id=decision_id,
                request_id=req["request_id"],
                attempt_id=attempt_id,
                target_revision_no=target_rev,
                decision_type="REJECT",
                actor=faculty_id,
                actor_role="FACULTY",
                outcome="REJECTED_STALE_REVISION",
                response=res,
                now_str=now_str,
            )
            return res

        conn.execute(
            "UPDATE faculty_requests SET status = 'REJECTED', decided_at = ?, decision_actor = ?, decision_reason = ? WHERE attempt_id = ?",
            (now_str, faculty_id, reason, attempt_id),
        )
        _log_event(
            conn,
            request_id=req["request_id"],
            attempt_id=attempt_id,
            revision_no=req["current_revision_no"],
            actor=faculty_id,
            actor_role="FACULTY",
            event_type="FACULTY_REJECTED",
            from_state="ACTIVE_REVIEW",
            to_state="REJECTED",
            outcome="REJECTED",
            reason=reason,
            mode=mode,
            connection_id=conn_id,
            created_at=now_str,
        )
        route = _activate_next_preference(
            conn,
            request_id=req["request_id"],
            student_id=req["student_id"],
            current_revision_no=int(req["current_revision_no"]),
            from_request_state="ACTIVE_REVIEW",
            mode=mode,
            connection_id=conn_id,
            now_str=now_str,
        )
        res = {
            "request_id": req["request_id"],
            "closed_attempt_id": attempt_id,
            "rejected": True,
            "outcome": "REJECTED",
            "decision_id": decision_id,
            **route,
        }
        _record_decision(
            conn,
            decision_id=decision_id,
            request_id=req["request_id"],
            attempt_id=attempt_id,
            target_revision_no=target_rev,
            decision_type="REJECT",
            actor=faculty_id,
            actor_role="FACULTY",
            outcome="REJECTED",
            response=res,
            now_str=now_str,
        )
        return res

    return run_write_tx(db_path, _tx, connection_id=connection_id)


def timeout_request(
    db_path: Path | str,
    *,
    attempt_id: int,
    reason: str = "Review deadline elapsed",
    now_utc: str | None = None,
    expected_revision_no: int | None = None,
    decision_id: str | None = None,
    force: bool = False,
    mode: str = "revision_bound",
    connection_id: str | None = None,
) -> dict[str, Any]:
    """Expire an ACTIVE_REVIEW hop at or after review_deadline (bound to expected_revision_no)."""
    _validate_mode(mode)

    def _tx(conn: sqlite3.Connection, conn_id: str) -> dict[str, Any]:
        # Authoritative time read after acquiring BEGIN IMMEDIATE write lock;
        # now_utc is strictly for deterministic test injection.
        now_str = now_utc if now_utc is not None else utc_now()
        now_dt = _parse_utc_instant(now_str)

        dup = _check_duplicate_decision(
            conn, decision_id=decision_id, mode=mode, connection_id=conn_id, now_str=now_str
        )
        if dup is not None:
            return dup

        hop = conn.execute("SELECT * FROM faculty_requests WHERE attempt_id = ?", (attempt_id,)).fetchone()
        if hop is None:
            raise ValueError(f"Unknown attempt_id: {attempt_id}")
        if hop["status"] != "ACTIVE_REVIEW":
            return {
                "request_id": hop["request_id"],
                "attempt_id": attempt_id,
                "timed_out": False,
                "outcome": "IGNORED_NOT_ACTIVE",
                "reason": f"Attempt {attempt_id} is in state {hop['status']}",
                "decision_id": decision_id,
            }

        req = conn.execute("SELECT * FROM project_requests WHERE request_id = ?", (hop["request_id"],)).fetchone()
        target_rev = int(req["current_revision_no"]) if expected_revision_no is None else int(expected_revision_no)

        if mode == "revision_bound" and target_rev != int(req["current_revision_no"]):
            reject_reason = f"target_rev={target_rev} != current_rev={req['current_revision_no']}"
            _log_event(
                conn,
                request_id=req["request_id"],
                attempt_id=attempt_id,
                revision_no=target_rev,
                actor="SYSTEM",
                actor_role="SYSTEM",
                event_type="STALE_TIMEOUT_REJECTED",
                from_state=hop["status"],
                to_state=hop["status"],
                outcome="REJECTED_STALE_REVISION",
                reason=reject_reason,
                mode=mode,
                connection_id=conn_id,
                created_at=now_str,
            )
            res = {
                "request_id": req["request_id"],
                "attempt_id": attempt_id,
                "timed_out": False,
                "outcome": "REJECTED_STALE_REVISION",
                "reason": reject_reason,
                "decision_id": decision_id,
            }
            _record_decision(
                conn,
                decision_id=decision_id,
                request_id=req["request_id"],
                attempt_id=attempt_id,
                target_revision_no=target_rev,
                decision_type="TIMEOUT",
                actor="SYSTEM",
                actor_role="SYSTEM",
                outcome="REJECTED_STALE_REVISION",
                response=res,
                now_str=now_str,
            )
            return res

        if not force and (
            hop["review_deadline"] is None or now_dt < _parse_utc_instant(hop["review_deadline"])
        ):
            return {
                "request_id": hop["request_id"],
                "attempt_id": attempt_id,
                "timed_out": False,
                "outcome": "NOT_EXPIRED",
                "reason": "Deadline not yet reached",
                "decision_id": decision_id,
            }

        conn.execute(
            "UPDATE faculty_requests SET status = 'TIMED_OUT', decided_at = ?, decision_actor = 'SYSTEM', decision_reason = ? WHERE attempt_id = ?",
            (now_str, reason, attempt_id),
        )
        _log_event(
            conn,
            request_id=req["request_id"],
            attempt_id=attempt_id,
            revision_no=req["current_revision_no"],
            actor="SYSTEM",
            actor_role="SYSTEM",
            event_type="REVIEW_TIMEOUT",
            from_state="ACTIVE_REVIEW",
            to_state="TIMED_OUT",
            outcome="TIMED_OUT",
            reason=reason,
            mode=mode,
            connection_id=conn_id,
            created_at=now_str,
        )
        route = _activate_next_preference(
            conn,
            request_id=req["request_id"],
            student_id=req["student_id"],
            current_revision_no=int(req["current_revision_no"]),
            from_request_state="ACTIVE_REVIEW",
            mode=mode,
            connection_id=conn_id,
            now_str=now_str,
        )
        res = {
            "request_id": req["request_id"],
            "timed_out": True,
            "outcome": "TIMED_OUT",
            "closed_attempt_id": attempt_id,
            "decision_id": decision_id,
            **route,
        }
        _record_decision(
            conn,
            decision_id=decision_id,
            request_id=req["request_id"],
            attempt_id=attempt_id,
            target_revision_no=target_rev,
            decision_type="TIMEOUT",
            actor="SYSTEM",
            actor_role="SYSTEM",
            outcome="TIMED_OUT",
            response=res,
            now_str=now_str,
        )
        return res

    return run_write_tx(db_path, _tx, connection_id=connection_id)


def coordinator_reassign(
    db_path: Path | str,
    *,
    request_id: str,
    target_faculty_id: str,
    coordinator_id: str = "COORD-01",
    reason: str,
    expected_revision_no: int | None = None,
    decision_id: str | None = None,
    mode: str = "revision_bound",
    review_window_seconds: int = DEFAULT_REVIEW_WINDOW_SECONDS,
    connection_id: str | None = None,
) -> dict[str, Any]:
    """Reassign a request to an open faculty member, bound to expected_revision_no & decision_id."""
    _validate_mode(mode)
    if not reason.strip():
        raise ValueError("Reassignment reason must not be empty")

    def _tx(conn: sqlite3.Connection, conn_id: str) -> dict[str, Any]:
        now_str = utc_now()
        dup = _check_duplicate_decision(
            conn, decision_id=decision_id, mode=mode, connection_id=conn_id, now_str=now_str
        )
        if dup is not None:
            return dup

        req = conn.execute("SELECT * FROM project_requests WHERE request_id = ?", (request_id,)).fetchone()
        if req is None:
            raise ValueError(f"Unknown request_id: {request_id}")
        if req["request_status"] not in ("ACTIVE_REVIEW", "RETURNED", "EXHAUSTED", "COORDINATOR_REVIEW"):
            raise ValueError(f"Cannot reassign request {request_id} in state {req['request_status']}")

        target_rev = int(req["current_revision_no"]) if expected_revision_no is None else int(expected_revision_no)
        if mode == "revision_bound" and target_rev != int(req["current_revision_no"]):
            reject_reason = f"target_rev={target_rev} != current_rev={req['current_revision_no']}"
            _log_event(
                conn,
                request_id=request_id,
                attempt_id=None,
                revision_no=target_rev,
                actor=coordinator_id,
                actor_role="COORDINATOR",
                event_type="STALE_DECISION_REJECTED",
                from_state=req["request_status"],
                to_state=req["request_status"],
                outcome="REJECTED_STALE_REVISION",
                reason=reject_reason,
                mode=mode,
                connection_id=conn_id,
                created_at=now_str,
            )
            res = {
                "request_id": request_id,
                "reassigned": False,
                "outcome": "REJECTED_STALE_REVISION",
                "reason": reject_reason,
                "decision_id": decision_id,
            }
            _record_decision(
                conn,
                decision_id=decision_id,
                request_id=request_id,
                attempt_id=None,
                target_revision_no=target_rev,
                decision_type="COORDINATOR_REASSIGN",
                actor=coordinator_id,
                actor_role="COORDINATOR",
                outcome="REJECTED_STALE_REVISION",
                response=res,
                now_str=now_str,
            )
            return res

        target = conn.execute("SELECT * FROM faculty WHERE faculty_id = ?", (target_faculty_id,)).fetchone()
        if target is None:
            raise ValueError(f"Unknown target faculty_id: {target_faculty_id}")
        if target["is_accepting"] != 1 or target["allocated_count"] >= target["max_capacity"]:
            _log_event(
                conn,
                request_id=request_id,
                attempt_id=None,
                revision_no=req["current_revision_no"],
                actor=coordinator_id,
                actor_role="COORDINATOR",
                event_type="REASSIGN_REJECTED_CAPACITY",
                from_state=req["request_status"],
                to_state=req["request_status"],
                outcome="REJECTED_CAPACITY",
                reason=f"Target {target_faculty_id} full or closed ({target['allocated_count']}/{target['max_capacity']})",
                mode=mode,
                connection_id=conn_id,
                created_at=now_str,
            )
            res = {
                "request_id": request_id,
                "reassigned": False,
                "outcome": "REJECTED_CAPACITY",
                "decision_id": decision_id,
            }
            _record_decision(
                conn,
                decision_id=decision_id,
                request_id=request_id,
                attempt_id=None,
                target_revision_no=target_rev,
                decision_type="COORDINATOR_REASSIGN",
                actor=coordinator_id,
                actor_role="COORDINATOR",
                outcome="REJECTED_CAPACITY",
                response=res,
                now_str=now_str,
            )
            return res

        open_hop = conn.execute(
            "SELECT * FROM faculty_requests WHERE request_id = ? AND status IN ('ACTIVE_REVIEW', 'RETURNED', 'RESUBMITTED')",
            (request_id,),
        ).fetchone()
        if open_hop is not None:
            conn.execute(
                "UPDATE faculty_requests SET status = 'REASSIGNED', decided_at = ?, decision_actor = ?, decision_reason = ? WHERE attempt_id = ?",
                (now_str, coordinator_id, reason, open_hop["attempt_id"]),
            )
            _log_event(
                conn,
                request_id=request_id,
                attempt_id=int(open_hop["attempt_id"]),
                revision_no=req["current_revision_no"],
                actor=coordinator_id,
                actor_role="COORDINATOR",
                event_type="HOP_CLOSED_REASSIGNED",
                from_state=open_hop["status"],
                to_state="REASSIGNED",
                outcome="REASSIGNED",
                reason=reason,
                mode=mode,
                connection_id=conn_id,
                created_at=now_str,
            )

        rank_row = conn.execute(
            "SELECT rank_order FROM ranked_preferences WHERE student_id = ? AND faculty_id = ?",
            (req["student_id"], target_faculty_id),
        ).fetchone()
        if rank_row is not None:
            pref_rank = int(rank_row["rank_order"])
        else:
            max_rank = conn.execute(
                "SELECT COALESCE(MAX(rank_order), 0) AS m FROM ranked_preferences WHERE student_id = ?",
                (req["student_id"],),
            ).fetchone()["m"]
            pref_rank = int(max_rank) + 1

        deadline = _deadline_iso(now_str, review_window_seconds)
        cur = conn.execute(
            """
            INSERT INTO faculty_requests (
                request_id, student_id, faculty_id, pref_rank,
                opened_at_revision_no, status, review_deadline, activated_at
            )
            VALUES (?, ?, ?, ?, ?, 'ACTIVE_REVIEW', ?, ?)
            """,
            (request_id, req["student_id"], target_faculty_id, pref_rank, int(req["current_revision_no"]), deadline, now_str),
        )
        new_attempt_id = int(cur.lastrowid)
        conn.execute(
            "UPDATE project_requests SET request_status = 'ACTIVE_REVIEW', updated_at = ? WHERE request_id = ?",
            (now_str, request_id),
        )
        _log_event(
            conn,
            request_id=request_id,
            attempt_id=new_attempt_id,
            revision_no=req["current_revision_no"],
            actor=coordinator_id,
            actor_role="COORDINATOR",
            event_type="COORDINATOR_REASSIGNED",
            from_state=req["request_status"],
            to_state="ACTIVE_REVIEW",
            outcome="REASSIGNED",
            reason=f"Assigned to {target_faculty_id}: {reason}",
            mode=mode,
            connection_id=conn_id,
            created_at=now_str,
        )
        res = {
            "request_id": request_id,
            "reassigned": True,
            "new_attempt_id": new_attempt_id,
            "faculty_id": target_faculty_id,
            "status": "ACTIVE_REVIEW",
            "outcome": "REASSIGNED",
            "decision_id": decision_id,
        }
        _record_decision(
            conn,
            decision_id=decision_id,
            request_id=request_id,
            attempt_id=new_attempt_id,
            target_revision_no=target_rev,
            decision_type="COORDINATOR_REASSIGN",
            actor=coordinator_id,
            actor_role="COORDINATOR",
            outcome="REASSIGNED",
            response=res,
            now_str=now_str,
        )
        return res

    return run_write_tx(db_path, _tx, connection_id=connection_id)


def coordinator_override(
    db_path: Path | str,
    *,
    request_id: str,
    target_faculty_id: str,
    coordinator_id: str = "COORD-01",
    reason: str,
    expected_revision_no: int | None = None,
    decision_id: str | None = None,
    mode: str = "revision_bound",
    connection_id: str | None = None,
) -> dict[str, Any]:
    """Allocate via coordinator exception, bound to expected_revision_no and decision_id."""
    _validate_mode(mode)
    if not reason.strip():
        raise ValueError("Override reason must not be empty")

    def _tx(conn: sqlite3.Connection, conn_id: str) -> dict[str, Any]:
        now_str = utc_now()
        dup = _check_duplicate_decision(
            conn, decision_id=decision_id, mode=mode, connection_id=conn_id, now_str=now_str
        )
        if dup is not None:
            return dup

        req = conn.execute("SELECT * FROM project_requests WHERE request_id = ?", (request_id,)).fetchone()
        if req is None:
            raise ValueError(f"Unknown request_id: {request_id}")
        if req["request_status"] not in ("COORDINATOR_REVIEW", "EXHAUSTED", "ACTIVE_REVIEW", "RETURNED"):
            raise ValueError(f"Cannot override request {request_id} in state {req['request_status']}")

        target_rev = int(req["current_revision_no"]) if expected_revision_no is None else int(expected_revision_no)
        if mode == "revision_bound" and target_rev != int(req["current_revision_no"]):
            reject_reason = f"target_rev={target_rev} != current_rev={req['current_revision_no']}"
            _log_event(
                conn,
                request_id=request_id,
                attempt_id=None,
                revision_no=target_rev,
                actor=coordinator_id,
                actor_role="COORDINATOR",
                event_type="STALE_DECISION_REJECTED",
                from_state=req["request_status"],
                to_state=req["request_status"],
                outcome="REJECTED_STALE_REVISION",
                reason=reject_reason,
                mode=mode,
                connection_id=conn_id,
                created_at=now_str,
            )
            res = {
                "request_id": request_id,
                "allocated": False,
                "outcome": "REJECTED_STALE_REVISION",
                "reason": reject_reason,
                "decision_id": decision_id,
            }
            _record_decision(
                conn,
                decision_id=decision_id,
                request_id=request_id,
                attempt_id=None,
                target_revision_no=target_rev,
                decision_type="COORDINATOR_OVERRIDE",
                actor=coordinator_id,
                actor_role="COORDINATOR",
                outcome="REJECTED_STALE_REVISION",
                response=res,
                now_str=now_str,
            )
            return res

        student = conn.execute("SELECT * FROM students WHERE student_id = ?", (req["student_id"],)).fetchone()
        target = conn.execute("SELECT * FROM faculty WHERE faculty_id = ?", (target_faculty_id,)).fetchone()
        if target is None:
            raise ValueError(f"Unknown target faculty_id: {target_faculty_id}")

        if student["is_eligible"] != 1:
            _log_event(
                conn,
                request_id=request_id,
                attempt_id=None,
                revision_no=req["current_revision_no"],
                actor=coordinator_id,
                actor_role="COORDINATOR",
                event_type="OVERRIDE_REJECTED_INELIGIBLE",
                from_state=req["request_status"],
                to_state=req["request_status"],
                outcome="REJECTED_INELIGIBLE",
                reason=reason,
                mode=mode,
                connection_id=conn_id,
                created_at=now_str,
            )
            res = {
                "request_id": request_id,
                "allocated": False,
                "outcome": "REJECTED_INELIGIBLE",
                "decision_id": decision_id,
            }
            _record_decision(
                conn,
                decision_id=decision_id,
                request_id=request_id,
                attempt_id=None,
                target_revision_no=target_rev,
                decision_type="COORDINATOR_OVERRIDE",
                actor=coordinator_id,
                actor_role="COORDINATOR",
                outcome="REJECTED_INELIGIBLE",
                response=res,
                now_str=now_str,
            )
            return res

        if target["is_accepting"] != 1 or target["allocated_count"] >= target["max_capacity"]:
            _log_event(
                conn,
                request_id=request_id,
                attempt_id=None,
                revision_no=req["current_revision_no"],
                actor=coordinator_id,
                actor_role="COORDINATOR",
                event_type="OVERRIDE_REJECTED_CAPACITY",
                from_state=req["request_status"],
                to_state=req["request_status"],
                outcome="REJECTED_CAPACITY",
                reason=f"Target {target_faculty_id} full or closed ({target['allocated_count']}/{target['max_capacity']})",
                mode=mode,
                connection_id=conn_id,
                created_at=now_str,
            )
            res = {
                "request_id": request_id,
                "allocated": False,
                "outcome": "REJECTED_CAPACITY",
                "decision_id": decision_id,
            }
            _record_decision(
                conn,
                decision_id=decision_id,
                request_id=request_id,
                attempt_id=None,
                target_revision_no=target_rev,
                decision_type="COORDINATOR_OVERRIDE",
                actor=coordinator_id,
                actor_role="COORDINATOR",
                outcome="REJECTED_CAPACITY",
                response=res,
                now_str=now_str,
            )
            return res

        open_hop = conn.execute(
            "SELECT * FROM faculty_requests WHERE request_id = ? AND status IN ('ACTIVE_REVIEW', 'RETURNED', 'RESUBMITTED')",
            (request_id,),
        ).fetchone()
        if open_hop is not None:
            conn.execute(
                "UPDATE faculty_requests SET status = 'CANCELLED', decided_at = ?, decision_actor = ?, decision_reason = ? WHERE attempt_id = ?",
                (now_str, coordinator_id, f"Superseded by coordinator override: {reason}", open_hop["attempt_id"]),
            )

        conn.execute(
            """
            INSERT INTO allocations (
                request_id, student_id, faculty_id, attempt_id, revision_no,
                mode, allocation_source, allocated_by, allocated_at
            )
            VALUES (?, ?, ?, NULL, ?, ?, 'COORDINATOR_OVERRIDE', ?, ?)
            """,
            (request_id, req["student_id"], target_faculty_id, int(req["current_revision_no"]), mode, coordinator_id, now_str),
        )
        conn.execute("UPDATE faculty SET allocated_count = allocated_count + 1 WHERE faculty_id = ?", (target_faculty_id,))
        conn.execute("UPDATE project_requests SET request_status = 'ALLOCATED', updated_at = ? WHERE request_id = ?", (now_str, request_id))
        _log_event(
            conn,
            request_id=request_id,
            attempt_id=int(open_hop["attempt_id"]) if open_hop is not None else None,
            revision_no=req["current_revision_no"],
            actor=coordinator_id,
            actor_role="COORDINATOR",
            event_type="COORDINATOR_OVERRIDE",
            from_state=req["request_status"],
            to_state="ALLOCATED",
            outcome="ALLOCATED_OVERRIDE",
            reason=reason,
            mode=mode,
            connection_id=conn_id,
            created_at=now_str,
        )
        res = {
            "request_id": request_id,
            "allocated": True,
            "faculty_id": target_faculty_id,
            "outcome": "ALLOCATED_OVERRIDE",
            "decision_id": decision_id,
        }
        _record_decision(
            conn,
            decision_id=decision_id,
            request_id=request_id,
            attempt_id=int(open_hop["attempt_id"]) if open_hop is not None else None,
            target_revision_no=target_rev,
            decision_type="COORDINATOR_OVERRIDE",
            actor=coordinator_id,
            actor_role="COORDINATOR",
            outcome="ALLOCATED_OVERRIDE",
            response=res,
            now_str=now_str,
        )
        return res

    return run_write_tx(db_path, _tx, connection_id=connection_id)


def close_unresolved(
    db_path: Path | str,
    *,
    request_id: str,
    root_cause: str,
    coordinator_id: str = "COORD-01",
    expected_revision_no: int | None = None,
    decision_id: str | None = None,
    mode: str = "revision_bound",
    connection_id: str | None = None,
) -> dict[str, Any]:
    """Close a COORDINATOR_REVIEW request as UNRESOLVED, bound to expected_revision_no & decision_id."""
    _validate_mode(mode)
    if root_cause not in VALID_UNRESOLVED_CAUSES:
        raise ValueError(f"root_cause must be one of {VALID_UNRESOLVED_CAUSES}")

    def _tx(conn: sqlite3.Connection, conn_id: str) -> dict[str, Any]:
        now_str = utc_now()
        dup = _check_duplicate_decision(
            conn, decision_id=decision_id, mode=mode, connection_id=conn_id, now_str=now_str
        )
        if dup is not None:
            return dup

        req = conn.execute("SELECT * FROM project_requests WHERE request_id = ?", (request_id,)).fetchone()
        if req is None:
            raise ValueError(f"Unknown request_id: {request_id}")
        if req["request_status"] != "COORDINATOR_REVIEW":
            raise ValueError(f"Request {request_id} must be in COORDINATOR_REVIEW (state={req['request_status']})")

        target_rev = int(req["current_revision_no"]) if expected_revision_no is None else int(expected_revision_no)
        if mode == "revision_bound" and target_rev != int(req["current_revision_no"]):
            reject_reason = f"target_rev={target_rev} != current_rev={req['current_revision_no']}"
            _log_event(
                conn,
                request_id=request_id,
                attempt_id=None,
                revision_no=target_rev,
                actor=coordinator_id,
                actor_role="COORDINATOR",
                event_type="STALE_DECISION_REJECTED",
                from_state=req["request_status"],
                to_state=req["request_status"],
                outcome="REJECTED_STALE_REVISION",
                reason=reject_reason,
                mode=mode,
                connection_id=conn_id,
                created_at=now_str,
            )
            res = {
                "request_id": request_id,
                "closed": False,
                "status": req["request_status"],
                "outcome": "REJECTED_STALE_REVISION",
                "reason": reject_reason,
                "decision_id": decision_id,
            }
            _record_decision(
                conn,
                decision_id=decision_id,
                request_id=request_id,
                attempt_id=None,
                target_revision_no=target_rev,
                decision_type="CLOSE_UNRESOLVED",
                actor=coordinator_id,
                actor_role="COORDINATOR",
                outcome="REJECTED_STALE_REVISION",
                response=res,
                now_str=now_str,
            )
            return res

        conn.execute(
            "UPDATE project_requests SET request_status = 'UNRESOLVED', updated_at = ? WHERE request_id = ?",
            (now_str, request_id),
        )
        _log_event(
            conn,
            request_id=request_id,
            attempt_id=None,
            revision_no=req["current_revision_no"],
            actor=coordinator_id,
            actor_role="COORDINATOR",
            event_type="CLOSED_UNRESOLVED",
            from_state="COORDINATOR_REVIEW",
            to_state="UNRESOLVED",
            outcome=root_cause,
            reason=f"Closed unresolved ({root_cause})",
            mode=mode,
            connection_id=conn_id,
            created_at=now_str,
        )
        res = {
            "request_id": request_id,
            "closed": True,
            "status": "UNRESOLVED",
            "root_cause": root_cause,
            "outcome": root_cause,
            "decision_id": decision_id,
        }
        _record_decision(
            conn,
            decision_id=decision_id,
            request_id=request_id,
            attempt_id=None,
            target_revision_no=target_rev,
            decision_type="CLOSE_UNRESOLVED",
            actor=coordinator_id,
            actor_role="COORDINATOR",
            outcome=root_cause,
            response=res,
            now_str=now_str,
        )
        return res

    return run_write_tx(db_path, _tx, connection_id=connection_id)


def withdraw_request(
    db_path: Path | str,
    *,
    request_id: str,
    student_id: str,
    reason: str = "Withdrawn by student",
    mode: str = "revision_bound",
    connection_id: str | None = None,
) -> dict[str, Any]:
    """Withdraw a non-allocated request in DRAFT, SUBMITTED, or RETURNED state."""
    _validate_mode(mode)

    def _tx(conn: sqlite3.Connection, conn_id: str) -> dict[str, Any]:
        now_str = utc_now()
        req = conn.execute("SELECT * FROM project_requests WHERE request_id = ?", (request_id,)).fetchone()
        if req is None:
            raise ValueError(f"Unknown request_id: {request_id}")
        if req["student_id"] != student_id or req["request_status"] not in ("DRAFT", "SUBMITTED", "RETURNED"):
            raise ValueError(f"Cannot withdraw {request_id} by {student_id} in state {req['request_status']}")

        open_hop = conn.execute(
            "SELECT * FROM faculty_requests WHERE request_id = ? AND status IN ('ACTIVE_REVIEW', 'RETURNED', 'RESUBMITTED')",
            (request_id,),
        ).fetchone()
        if open_hop is not None:
            conn.execute(
                """
                UPDATE faculty_requests
                SET status = 'CANCELLED', decided_at = ?, decision_actor = ?, decision_reason = ?
                WHERE attempt_id = ?
                """,
                (now_str, student_id, reason, open_hop["attempt_id"]),
            )
        conn.execute(
            "UPDATE project_requests SET request_status = 'WITHDRAWN', updated_at = ? WHERE request_id = ?",
            (now_str, request_id),
        )
        _log_event(
            conn,
            request_id=request_id,
            attempt_id=int(open_hop["attempt_id"]) if open_hop is not None else None,
            revision_no=req["current_revision_no"],
            actor=student_id,
            actor_role="STUDENT",
            event_type="STUDENT_WITHDRAW",
            from_state=req["request_status"],
            to_state="WITHDRAWN",
            outcome="WITHDRAWN",
            reason=reason,
            mode=mode,
            connection_id=conn_id,
            created_at=now_str,
        )
        return {"request_id": request_id, "status": "WITHDRAWN"}

    return run_write_tx(db_path, _tx, connection_id=connection_id)


def get_snapshot(db_path: Path | str = DEFAULT_DB_PATH) -> dict[str, Any]:
    """Return a JSON-serializable summary of current faculty, requests, and allocations."""
    def _q(conn: sqlite3.Connection) -> dict[str, Any]:
        return {
            "faculty": [dict(r) for r in conn.execute("SELECT faculty_id, allocated_count, max_capacity, is_accepting FROM faculty ORDER BY faculty_id")],
            "requests": [dict(r) for r in conn.execute("SELECT request_id, student_id, request_status, current_revision_no FROM project_requests ORDER BY request_id")],
            "active_hops": [dict(r) for r in conn.execute("SELECT attempt_id, request_id, faculty_id, pref_rank, opened_at_revision_no, status FROM faculty_requests WHERE status IN ('ACTIVE_REVIEW', 'RETURNED', 'RESUBMITTED') ORDER BY attempt_id")],
            "allocations": [dict(r) for r in conn.execute("SELECT request_id, student_id, faculty_id, revision_no, mode, allocation_source FROM allocations ORDER BY allocation_id")],
            "audit_count": int(conn.execute("SELECT COUNT(*) AS c FROM audit_diary").fetchone()["c"]),
        }

    return run_read(db_path, _q)