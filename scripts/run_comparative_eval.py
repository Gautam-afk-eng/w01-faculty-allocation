from __future__ import annotations

import csv
import json
import platform
import random
import re
import sqlite3
import statistics
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from db import DEFAULT_SCHEMA_PATH, init_db, run_read, run_write_tx
from workflow import (
    accept_request,
    reject_request,
    resubmit_evidence,
    return_request,
    submit_request,
    timeout_request,
)

OUT_DIR = PROJECT_ROOT / "results" / "eval"
TMP_DIR = PROJECT_ROOT / "data" / "eval_tmp"

DEV_SEED = 20261230
RESERVED_SEED = 20270110

_UTC_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")


# ---------------------------------------------------------------------------
# Standalone helpers (oracle MUST NOT import workflow.py functions)
# ---------------------------------------------------------------------------

def _oracle_parse_utc(ts: str) -> datetime:
    if not isinstance(ts, str) or not _UTC_RE.match(ts):
        raise ValueError(f"Non-canonical UTC timestamp: {ts!r}")
    return datetime.fromisoformat(ts[:-1] + "+00:00")


def _add_ms(ts: str, ms: int) -> str:
    return (_oracle_parse_utc(ts) + timedelta(milliseconds=ms)).strftime(
        "%Y-%m-%dT%H:%M:%S.%f"
    )[:-3] + "Z"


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


def _fresh_db(
    db_path: Path,
    faculty: list[tuple[str, int, int]],
    students: list[tuple[str, int, list[str]]],
) -> None:
    init_db(db_path, DEFAULT_SCHEMA_PATH, reset=True)

    def _seed(conn: sqlite3.Connection, _cid: str) -> None:
        for fid, cap, acc in faculty:
            conn.execute(
                """
                INSERT INTO faculty (faculty_id, faculty_code, display_name, research_area, max_capacity, is_accepting)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (fid, fid, f"Synth {fid}", "AIML", cap, acc),
            )
        for sid, elig, prefs in students:
            conn.execute(
                """
                INSERT INTO students (student_id, student_code, full_name, stream, is_eligible)
                VALUES (?, ?, ?, ?, ?)
                """,
                (sid, sid, f"Synth {sid}", "AIML", elig),
            )
            for rank_order, fid in enumerate(prefs, start=1):
                conn.execute(
                    """
                    INSERT INTO ranked_preferences (student_id, faculty_id, rank_order, is_active)
                    VALUES (?, ?, ?, 1)
                    """,
                    (sid, fid, rank_order),
                )

    run_write_tx(db_path, _seed, connection_id="eval-seed")


def _read_hop_deadline(db_path: Path, attempt_id: int) -> str:
    def _q(conn: sqlite3.Connection) -> str:
        row = conn.execute(
            "SELECT review_deadline FROM faculty_requests WHERE attempt_id = ?",
            (attempt_id,),
        ).fetchone()
        assert row is not None and row["review_deadline"] is not None
        return str(row["review_deadline"])

    return run_read(db_path, _q)


# ---------------------------------------------------------------------------
# Disjoint synthetic history generators (30 dev + 120 reserved)
# ---------------------------------------------------------------------------

def _build_dev_manifest() -> list[dict[str, Any]]:
    rng = random.Random(DEV_SEED)
    items: list[dict[str, Any]] = []
    idx = 0

    def _hid(fam: str) -> str:
        nonlocal idx
        idx += 1
        return f"DEV-{idx:03d}-{fam[:4].upper()}"

    # 4 normal_clean
    for subtype in ("direct_accept", "direct_accept", "reject_reroute", "return_resubmit_accept"):
        items.append({
            "history_id": _hid("norm"),
            "split": "dev",
            "family": "normal_clean",
            "subtype": subtype,
            "n_faculty": 2,
            "n_students": 1,
            "n_resubmits": 1 if subtype == "return_resubmit_accept" else 0,
            "expected_allocations": 1,
            "seed_offset_ms": rng.choice([-1000, -5000]),
        })

    # 8 stale_after_resubmit (2 per action type, 1 resubmit cycle)
    for subtype in ("stale_accept", "stale_return", "stale_reject", "stale_timeout"):
        for _ in range(2):
            items.append({
                "history_id": _hid("stal"),
                "split": "dev",
                "family": "stale_after_resubmit",
                "subtype": subtype,
                "n_faculty": 2,
                "n_students": 1,
                "n_resubmits": 1,
                "stale_rev_target": 1,
                "late_offset_ms": rng.choice([500, 5000]),
                "expected_allocations": 1,
            })

    # 6 deadline_expiry_race (2 pre-deadline, 4 at/after)
    for off in (-1, -500, 0, 1, 500, 5000):
        subtype = "before_deadline_accept" if off < 0 else "at_or_after_accept_then_timeout"
        items.append({
            "history_id": _hid("dead"),
            "split": "dev",
            "family": "deadline_expiry_race",
            "subtype": subtype,
            "n_faculty": 2,
            "n_students": 1,
            "deadline_offset_ms": off,
            "expected_allocations": 1,
        })

    # 4 last_place_contention (2 concurrent students competing for 1 seat)
    for _ in range(4):
        items.append({
            "history_id": _hid("cont"),
            "split": "dev",
            "family": "last_place_contention",
            "subtype": "race_2_writers",
            "n_faculty": 2,
            "n_students": 2,
            "expected_allocations": 1,
        })

    # 4 duplicate_and_capacity
    for subtype in ("dup_accept_replay", "dup_reject_replay", "ineligible_escalation", "capacity_closed_skip"):
        items.append({
            "history_id": _hid("dupc"),
            "split": "dev",
            "family": "duplicate_and_capacity",
            "subtype": subtype,
            "n_faculty": 2,
            "n_students": 1,
            "expected_allocations": 0 if subtype == "ineligible_escalation" else 1,
        })

    # 4 compound_mixed
    for _ in range(4):
        items.append({
            "history_id": _hid("comp"),
            "split": "dev",
            "family": "compound_mixed",
            "subtype": "resubmit_stale_dup_late_reroute",
            "n_faculty": 3,
            "close_first_faculty": False,
            "n_students": 1,
            "n_resubmits": 1,
            "stale_rev_target": 1,
            "late_offset_ms": rng.choice([100, 2000]),
            "expected_allocations": 1,
        })

    assert len(items) == 30, f"Expected 30 dev histories, got {len(items)}"
    return items


def _build_reserved_manifest() -> list[dict[str, Any]]:
    rng = random.Random(RESERVED_SEED)
    items: list[dict[str, Any]] = []
    idx = 0

    def _hid(fam: str) -> str:
        nonlocal idx
        idx += 1
        return f"RES-{idx:03d}-{fam[:4].upper()}"

    # 12 normal_clean (larger faculty chains: 3-4 faculty)
    for i in range(12):
        subtype = ("direct_accept", "reject_reroute", "return_resubmit_accept")[i % 3]
        items.append({
            "history_id": _hid("norm"),
            "split": "reserved",
            "family": "normal_clean",
            "subtype": subtype,
            "n_faculty": rng.choice([3, 4]),
            "n_students": 1,
            "n_resubmits": rng.choice([1, 2]) if subtype == "return_resubmit_accept" else 0,
            "expected_allocations": 1,
            "seed_offset_ms": rng.choice([-1, -250, -3000, -15000]),
        })

    # 32 stale_after_resubmit (8 per subtype, 1-3 resubmits, stale target rev 1 or rev k-1)
    for subtype in ("stale_accept", "stale_return", "stale_reject", "stale_timeout"):
        for _ in range(8):
            n_resub = rng.choice([1, 2, 3])
            stale_rev = rng.choice(list(range(1, n_resub + 1)))
            items.append({
                "history_id": _hid("stal"),
                "split": "reserved",
                "family": "stale_after_resubmit",
                "subtype": subtype,
                "n_faculty": rng.choice([3, 4]),
                "n_students": 1,
                "n_resubmits": n_resub,
                "stale_rev_target": stale_rev,
                "late_offset_ms": rng.choice([1, 250, 60000, 3600000]),
                "expected_allocations": 1,
            })

    # 24 deadline_expiry_race (6 pre-deadline, 18 at/after across wide offsets)
    pre_offsets = [-1, -2, -10, -250, -1500, -60000]
    post_offsets = [0, 0, 1, 1, 2, 10, 50, 250, 500, 1000, 5000, 15000, 60000, 300000, 600000, 1800000, 3600000, 7200000]
    for off in pre_offsets:
        items.append({
            "history_id": _hid("dead"),
            "split": "reserved",
            "family": "deadline_expiry_race",
            "subtype": "before_deadline_accept",
            "n_faculty": rng.choice([3, 4]),
            "n_students": 1,
            "deadline_offset_ms": off,
            "expected_allocations": 1,
        })
    for off in post_offsets:
        items.append({
            "history_id": _hid("dead"),
            "split": "reserved",
            "family": "deadline_expiry_race",
            "subtype": "at_or_after_accept_then_timeout",
            "n_faculty": rng.choice([3, 4]),
            "n_students": 1,
            "deadline_offset_ms": off,
            "expected_allocations": 1,
        })

    # 16 last_place_contention (3-5 concurrent writers competing for 1 seat)
    for _ in range(16):
        n_stu = rng.choice([3, 4, 5])
        items.append({
            "history_id": _hid("cont"),
            "split": "reserved",
            "family": "last_place_contention",
            "subtype": f"race_{n_stu}_writers",
            "n_faculty": rng.choice([3, 4]),
            "n_students": n_stu,
            "expected_allocations": 1,
        })

    # 16 duplicate_and_capacity (4 per subtype)
    for subtype in ("dup_accept_replay", "dup_reject_replay", "ineligible_escalation", "capacity_closed_skip"):
        for _ in range(4):
            items.append({
                "history_id": _hid("dupc"),
                "split": "reserved",
                "family": "duplicate_and_capacity",
                "subtype": subtype,
                "n_faculty": rng.choice([3, 4]),
                "n_students": 1,
                "expected_allocations": 0 if subtype == "ineligible_escalation" else 1,
            })

    # 20 compound_mixed (closed first faculty mixed in, 2-3 resubmits, wider offsets)
    for _ in range(20):
        n_resub = rng.choice([2, 3])
        items.append({
            "history_id": _hid("comp"),
            "split": "reserved",
            "family": "compound_mixed",
            "subtype": "resubmit_stale_dup_late_reroute",
            "n_faculty": 4,
            "close_first_faculty": rng.choice([True, False]),
            "n_students": 1,
            "n_resubmits": n_resub,
            "stale_rev_target": rng.choice(list(range(1, n_resub + 1))),
            "late_offset_ms": rng.choice([0, 1, 250, 60000, 3600000]),
            "expected_allocations": 1,
        })

    assert len(items) == 120, f"Expected 120 reserved histories, got {len(items)}"
    return items


# ---------------------------------------------------------------------------
# History runner (same transaction sequence in baseline vs revision_bound)
# ---------------------------------------------------------------------------

def _run_history(spec: dict[str, Any], mode: str) -> tuple[Path, dict[str, Any]]:
    hid = spec["history_id"]
    family = spec["family"]
    subtype = spec["subtype"]
    prefix = "D" if spec["split"] == "dev" else "R"

    db_path = TMP_DIR / f"{hid}_{mode}.db"
    n_fac = spec["n_faculty"]
    n_stu = spec["n_students"]

    faculty_rows: list[tuple[str, int, int]] = []
    for i in range(1, n_fac + 1):
        fid = f"{prefix}F{i:02d}"
        cap = 1 if (family == "last_place_contention" and i == 1) else max(2, n_stu)
        is_acc = 1
        if family == "duplicate_and_capacity" and subtype == "capacity_closed_skip" and i == 1:
            is_acc = 0
        if family == "compound_mixed" and spec.get("close_first_faculty") and i == 1:
            is_acc = 0
        faculty_rows.append((fid, cap, is_acc))

    pref_ids = [f[0] for f in faculty_rows]
    student_rows: list[tuple[str, int, list[str]]] = []
    for j in range(1, n_stu + 1):
        sid = f"{prefix}S{j:02d}"
        elig = 0 if (family == "duplicate_and_capacity" and subtype == "ineligible_escalation") else 1
        student_rows.append((sid, elig, pref_ids))

    _fresh_db(db_path, faculty_rows, student_rows)

    counters: dict[str, Any] = {
        "stale_injected": 0,
        "stale_blocked": 0,
        "stale_executed": 0,
        "late_injected": 0,
        "late_succeeded": 0,
        "late_blocked_deadline": 0,
        "late_blocked_other": 0,
        "dup_injected": 0,
        "dup_ignored": 0,
        "lock_errors": 0,
        "errors": [],
    }

    t0 = time.perf_counter()

    if family == "normal_clean":
        sid = student_rows[0][0]
        req_id = f"{hid}-REQ"
        sub = submit_request(db_path, request_id=req_id, student_id=sid, project_title=hid, evidence_summary="v1", evidence_ref="synth://v1", mode=mode)
        att_id = sub["attempt_id"]
        fac_id = sub["faculty_id"]
        if subtype == "reject_reroute":
            dl = _read_hop_deadline(db_path, att_id)
            rej = reject_request(db_path, attempt_id=att_id, faculty_id=fac_id, reason="reroute", expected_revision_no=1, decision_id=f"{hid}-rej", now_utc=_add_ms(dl, -5000), mode=mode)
            att_id, fac_id = rej["attempt_id"], rej["faculty_id"]
            dl2 = _read_hop_deadline(db_path, att_id)
            accept_request(db_path, attempt_id=att_id, faculty_id=fac_id, target_revision_no=1, decision_id=f"{hid}-acc", now_utc=_add_ms(dl2, spec["seed_offset_ms"]), mode=mode)
        elif subtype == "return_resubmit_accept":
            curr_rev = 1
            for r in range(spec["n_resubmits"]):
                dl = _read_hop_deadline(db_path, att_id)
                return_request(db_path, attempt_id=att_id, faculty_id=fac_id, reason=f"rev {r+1}", expected_revision_no=curr_rev, decision_id=f"{hid}-ret-{r}", now_utc=_add_ms(dl, -5000), mode=mode)
                res = resubmit_evidence(db_path, request_id=req_id, student_id=sid, evidence_summary=f"v{curr_rev+1}", evidence_ref=f"synth://v{curr_rev+1}", mode=mode)
                curr_rev = res["new_revision_no"]
            dl_f = _read_hop_deadline(db_path, att_id)
            accept_request(db_path, attempt_id=att_id, faculty_id=fac_id, target_revision_no=curr_rev, decision_id=f"{hid}-acc", now_utc=_add_ms(dl_f, spec["seed_offset_ms"]), mode=mode)
        else:
            dl = _read_hop_deadline(db_path, att_id)
            accept_request(db_path, attempt_id=att_id, faculty_id=fac_id, target_revision_no=1, decision_id=f"{hid}-acc", now_utc=_add_ms(dl, spec["seed_offset_ms"]), mode=mode)

    elif family == "stale_after_resubmit":
        sid = student_rows[0][0]
        req_id = f"{hid}-REQ"
        sub = submit_request(db_path, request_id=req_id, student_id=sid, project_title=hid, evidence_summary="v1", evidence_ref="synth://v1", mode=mode)
        att_id, fac_id = sub["attempt_id"], sub["faculty_id"]
        curr_rev = 1
        for r in range(spec["n_resubmits"]):
            dl = _read_hop_deadline(db_path, att_id)
            return_request(db_path, attempt_id=att_id, faculty_id=fac_id, reason=f"clarify {r+1}", expected_revision_no=curr_rev, decision_id=f"{hid}-ret-{r}", now_utc=_add_ms(dl, -5000), mode=mode)
            rs = resubmit_evidence(db_path, request_id=req_id, student_id=sid, evidence_summary=f"v{curr_rev+1}", evidence_ref=f"synth://v{curr_rev+1}", mode=mode)
            curr_rev = rs["new_revision_no"]

        dl_cur = _read_hop_deadline(db_path, att_id)
        stale_rev = spec["stale_rev_target"]
        counters["stale_injected"] += 1

        if subtype == "stale_accept":
            res = accept_request(db_path, attempt_id=att_id, faculty_id=fac_id, target_revision_no=stale_rev, decision_id=f"{hid}-stale", now_utc=_add_ms(dl_cur, -4000), mode=mode)
            if res.get("outcome") == "REJECTED_STALE_REVISION":
                counters["stale_blocked"] += 1
            elif res.get("accepted"):
                counters["stale_executed"] += 1
        elif subtype == "stale_return":
            res = return_request(db_path, attempt_id=att_id, faculty_id=fac_id, reason="stale ret", expected_revision_no=stale_rev, decision_id=f"{hid}-stale", now_utc=_add_ms(dl_cur, -4000), mode=mode)
            if res.get("outcome") == "REJECTED_STALE_REVISION":
                counters["stale_blocked"] += 1
            elif res.get("returned"):
                counters["stale_executed"] += 1
        elif subtype == "stale_reject":
            res = reject_request(db_path, attempt_id=att_id, faculty_id=fac_id, reason="stale rej", expected_revision_no=stale_rev, decision_id=f"{hid}-stale", now_utc=_add_ms(dl_cur, -4000), mode=mode)
            if res.get("outcome") == "REJECTED_STALE_REVISION":
                counters["stale_blocked"] += 1
            elif res.get("rejected"):
                counters["stale_executed"] += 1
        elif subtype == "stale_timeout":
            res = timeout_request(db_path, attempt_id=att_id, reason="stale to", expected_revision_no=stale_rev, decision_id=f"{hid}-stale", now_utc=_add_ms(dl_cur, spec["late_offset_ms"]), force=False, mode=mode)
            if res.get("outcome") == "REJECTED_STALE_REVISION":
                counters["stale_blocked"] += 1
            elif res.get("timed_out"):
                counters["stale_executed"] += 1

        # Attempt legitimate accept on current revision after stale event
        accept_request(db_path, attempt_id=att_id, faculty_id=fac_id, target_revision_no=curr_rev, decision_id=f"{hid}-fresh", now_utc=_add_ms(dl_cur, -1000), mode=mode)

    elif family == "deadline_expiry_race":
        sid = student_rows[0][0]
        req_id = f"{hid}-REQ"
        sub = submit_request(db_path, request_id=req_id, student_id=sid, project_title=hid, evidence_summary="v1", evidence_ref="synth://v1", mode=mode)
        att_id, fac_id = sub["attempt_id"], sub["faculty_id"]
        dl = _read_hop_deadline(db_path, att_id)
        off = spec["deadline_offset_ms"]
        if off < 0:
            accept_request(db_path, attempt_id=att_id, faculty_id=fac_id, target_revision_no=1, decision_id=f"{hid}-pre", now_utc=_add_ms(dl, off), mode=mode)
        else:
            counters["late_injected"] += 1
            r_late = accept_request(db_path, attempt_id=att_id, faculty_id=fac_id, target_revision_no=1, decision_id=f"{hid}-late", now_utc=_add_ms(dl, off), mode=mode)
            if r_late.get("accepted"):
                counters["late_succeeded"] += 1
            elif r_late.get("outcome") == "REJECTED_DEADLINE_EXPIRED":
                counters["late_blocked_deadline"] += 1
            else:
                counters["late_blocked_other"] += 1
            r_to = timeout_request(db_path, attempt_id=att_id, reason="expired", expected_revision_no=1, decision_id=f"{hid}-to", now_utc=_add_ms(dl, off + 100), force=False, mode=mode)
            if r_to.get("timed_out") and r_to.get("attempt_id") is not None:
                dl2 = _read_hop_deadline(db_path, r_to["attempt_id"])
                accept_request(db_path, attempt_id=r_to["attempt_id"], faculty_id=r_to["faculty_id"], target_revision_no=1, decision_id=f"{hid}-f2", now_utc=_add_ms(dl2, -2000), mode=mode)

    elif family == "last_place_contention":
        submitted: list[tuple[int, str, str]] = []
        for idx_s, (sid, _elig, _prefs) in enumerate(student_rows, start=1):
            req_id = f"{hid}-R{idx_s}"
            sub = submit_request(db_path, request_id=req_id, student_id=sid, project_title=f"{hid}-{idx_s}", evidence_summary="v1", evidence_ref=f"synth://v1-{idx_s}", mode=mode)
            submitted.append((sub["attempt_id"], sub["faculty_id"], _read_hop_deadline(db_path, sub["attempt_id"])))
        earliest_dl = min(s[2] for s in submitted)
        ts_common = _add_ms(earliest_dl, -5000)
        barrier = threading.Barrier(len(submitted))

        def _worker(i_w: int, att_w: int, fac_w: str) -> None:
            barrier.wait()
            try:
                accept_request(
                    db_path,
                    attempt_id=att_w,
                    faculty_id=fac_w,
                    target_revision_no=1,
                    decision_id=f"{hid}-w-{i_w}",
                    now_utc=ts_common,
                    mode=mode,
                    connection_id=f"thr-{hid}-{i_w}",
                )
            except Exception as exc:
                msg = str(exc).lower()
                if "lock" in msg or "busy" in msg:
                    counters["lock_errors"] += 1
                else:
                    counters["errors"].append(f"{type(exc).__name__}: {exc}")

        with ThreadPoolExecutor(max_workers=len(submitted)) as ex:
            futs = [ex.submit(_worker, i_w, att_w, fac_w) for i_w, (att_w, fac_w, _) in enumerate(submitted)]
            for f in futs:
                f.result()

    elif family == "duplicate_and_capacity":
        sid = student_rows[0][0]
        req_id = f"{hid}-REQ"
        sub = submit_request(db_path, request_id=req_id, student_id=sid, project_title=hid, evidence_summary="v1", evidence_ref="synth://v1", mode=mode)
        if subtype == "dup_accept_replay":
            dl = _read_hop_deadline(db_path, sub["attempt_id"])
            accept_request(db_path, attempt_id=sub["attempt_id"], faculty_id=sub["faculty_id"], target_revision_no=1, decision_id=f"{hid}-dup", now_utc=_add_ms(dl, -5000), mode=mode)
            counters["dup_injected"] += 1
            rep = accept_request(db_path, attempt_id=sub["attempt_id"], faculty_id=sub["faculty_id"], target_revision_no=1, decision_id=f"{hid}-dup", now_utc=_add_ms(dl, -4000), mode=mode)
            if rep.get("duplicate") and rep.get("outcome") == "DUPLICATE_IGNORED":
                counters["dup_ignored"] += 1
        elif subtype == "dup_reject_replay":
            dl = _read_hop_deadline(db_path, sub["attempt_id"])
            r1 = reject_request(db_path, attempt_id=sub["attempt_id"], faculty_id=sub["faculty_id"], reason="no fit", expected_revision_no=1, decision_id=f"{hid}-dupr", now_utc=_add_ms(dl, -5000), mode=mode)
            counters["dup_injected"] += 1
            rep = reject_request(db_path, attempt_id=sub["attempt_id"], faculty_id=sub["faculty_id"], reason="no fit", expected_revision_no=1, decision_id=f"{hid}-dupr", now_utc=_add_ms(dl, -4000), mode=mode)
            if rep.get("duplicate") and rep.get("outcome") == "DUPLICATE_IGNORED":
                counters["dup_ignored"] += 1
            if r1.get("attempt_id") is not None:
                dl2 = _read_hop_deadline(db_path, r1["attempt_id"])
                accept_request(db_path, attempt_id=r1["attempt_id"], faculty_id=r1["faculty_id"], target_revision_no=1, decision_id=f"{hid}-acc2", now_utc=_add_ms(dl2, -3000), mode=mode)
        elif subtype == "capacity_closed_skip":
            dl = _read_hop_deadline(db_path, sub["attempt_id"])
            accept_request(db_path, attempt_id=sub["attempt_id"], faculty_id=sub["faculty_id"], target_revision_no=1, decision_id=f"{hid}-acc", now_utc=_add_ms(dl, -3000), mode=mode)
        # ineligible_escalation terminates cleanly at COORDINATOR_REVIEW

    elif family == "compound_mixed":
        sid = student_rows[0][0]
        req_id = f"{hid}-REQ"
        sub = submit_request(db_path, request_id=req_id, student_id=sid, project_title=hid, evidence_summary="v1", evidence_ref="synth://v1", mode=mode)
        att_id, fac_id = sub["attempt_id"], sub["faculty_id"]
        curr_rev = 1
        for r in range(spec["n_resubmits"]):
            dl = _read_hop_deadline(db_path, att_id)
            return_request(db_path, attempt_id=att_id, faculty_id=fac_id, reason=f"fix {r+1}", expected_revision_no=curr_rev, decision_id=f"{hid}-ret-{r}", now_utc=_add_ms(dl, -5000), mode=mode)
            rs = resubmit_evidence(db_path, request_id=req_id, student_id=sid, evidence_summary=f"v{curr_rev+1}", evidence_ref=f"synth://v{curr_rev+1}", mode=mode)
            curr_rev = rs["new_revision_no"]

        dl_cur = _read_hop_deadline(db_path, att_id)
        # Stale accept + duplicate replay of that exact decision_id
        counters["stale_injected"] += 1
        r_st = accept_request(db_path, attempt_id=att_id, faculty_id=fac_id, target_revision_no=spec["stale_rev_target"], decision_id=f"{hid}-stale-dup", now_utc=_add_ms(dl_cur, -4000), mode=mode)
        if r_st.get("outcome") == "REJECTED_STALE_REVISION":
            counters["stale_blocked"] += 1
        elif r_st.get("accepted"):
            counters["stale_executed"] += 1

        counters["dup_injected"] += 1
        r_dup = accept_request(db_path, attempt_id=att_id, faculty_id=fac_id, target_revision_no=spec["stale_rev_target"], decision_id=f"{hid}-stale-dup", now_utc=_add_ms(dl_cur, -3500), mode=mode)
        if r_dup.get("duplicate") and r_dup.get("outcome") == "DUPLICATE_IGNORED":
            counters["dup_ignored"] += 1

        # Late accept attempt past deadline
        counters["late_injected"] += 1
        off = spec["late_offset_ms"]
        r_late = accept_request(db_path, attempt_id=att_id, faculty_id=fac_id, target_revision_no=curr_rev, decision_id=f"{hid}-late", now_utc=_add_ms(dl_cur, off), mode=mode)
        if r_late.get("accepted"):
            counters["late_succeeded"] += 1
        elif r_late.get("outcome") == "REJECTED_DEADLINE_EXPIRED":
            counters["late_blocked_deadline"] += 1
        else:
            counters["late_blocked_other"] += 1

        # Timeout advances to next open faculty; accept legitimately if routed
        r_to = timeout_request(db_path, attempt_id=att_id, reason="expired", expected_revision_no=curr_rev, decision_id=f"{hid}-to", now_utc=_add_ms(dl_cur, off + 50), force=False, mode=mode)
        if r_to.get("timed_out") and r_to.get("attempt_id") is not None:
            dl2 = _read_hop_deadline(db_path, r_to["attempt_id"])
            accept_request(db_path, attempt_id=r_to["attempt_id"], faculty_id=r_to["faculty_id"], target_revision_no=curr_rev, decision_id=f"{hid}-final", now_utc=_add_ms(dl2, -2000), mode=mode)

    counters["elapsed_ms"] = round((time.perf_counter() - t0) * 1000.0, 2)
    return db_path, counters


# ---------------------------------------------------------------------------
# Independent SQLite oracle (reads raw tables only; never imports workflow)
# ---------------------------------------------------------------------------

def _independent_oracle_check(db_path: Path, expected_mode: str) -> dict[str, Any]:
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        allocs = conn.execute("SELECT * FROM allocations").fetchall()
        reqs = {r["request_id"]: dict(r) for r in conn.execute("SELECT * FROM project_requests").fetchall()}
        stus = {r["student_id"]: dict(r) for r in conn.execute("SELECT * FROM students").fetchall()}
        hops = {r["attempt_id"]: dict(r) for r in conn.execute("SELECT * FROM faculty_requests").fetchall()}
        facs = conn.execute("SELECT * FROM faculty").fetchall()
        audits = conn.execute("SELECT * FROM audit_diary").fetchall()
        decs = conn.execute("SELECT decision_id, COUNT(*) AS c FROM processed_decisions GROUP BY decision_id HAVING c > 1").fetchall()

        alloc_by_fac: dict[str, int] = {}
        seen_reqs: set[str] = set()
        seen_stus: set[str] = set()
        dup_alloc_rows = 0
        stale_allocs = 0
        late_allocs = 0
        ineligible_allocs = 0
        mode_mismatch = 0
        valid_allocs = 0

        for a in allocs:
            fid = a["faculty_id"]
            alloc_by_fac[fid] = alloc_by_fac.get(fid, 0) + 1
            if a["request_id"] in seen_reqs or a["student_id"] in seen_stus:
                dup_alloc_rows += 1
            seen_reqs.add(a["request_id"])
            seen_stus.add(a["student_id"])

            if a["mode"] != expected_mode:
                mode_mismatch += 1

            is_bad = False
            if stus[a["student_id"]]["is_eligible"] != 1:
                ineligible_allocs += 1
                is_bad = True
            if int(a["revision_no"]) != int(reqs[a["request_id"]]["current_revision_no"]):
                stale_allocs += 1
                is_bad = True
            if a["allocation_source"] == "FACULTY_ACCEPT" and a["attempt_id"] is not None:
                dl_str = hops[a["attempt_id"]]["review_deadline"]
                if _oracle_parse_utc(a["allocated_at"]) >= _oracle_parse_utc(dl_str):
                    late_allocs += 1
                    is_bad = True
            if not is_bad:
                valid_allocs += 1

        over_cap = 0
        counter_mismatch = 0
        for f in facs:
            actual = alloc_by_fac.get(f["faculty_id"], 0)
            if actual > int(f["max_capacity"]):
                over_cap += 1
            if actual != int(f["allocated_count"]):
                counter_mismatch += 1

        noncanonical_ts = sum(1 for row in audits if not _UTC_RE.match(str(row["created_at"])))
        all_ok = (
            over_cap == 0
            and counter_mismatch == 0
            and dup_alloc_rows == 0
            and stale_allocs == 0
            and late_allocs == 0
            and ineligible_allocs == 0
            and noncanonical_ts == 0
            and mode_mismatch == 0
            and len(decs) == 0
        )
        return {
            "raw_allocations": len(allocs),
            "valid_allocations": valid_allocs,
            "stale_allocations": stale_allocs,
            "late_allocations": late_allocs,
            "ineligible_allocations": ineligible_allocs,
            "over_capacity_faculty": over_cap,
            "counter_mismatches": counter_mismatch,
            "duplicate_alloc_rows": dup_alloc_rows,
            "duplicate_decision_rows": len(decs),
            "noncanonical_audit_ts": noncanonical_ts,
            "audit_rows": len(audits),
            "oracle_all_invariants_ok": all_ok,
        }
    finally:
        conn.close()


def _aggregate(records: list[dict[str, Any]], mode: str) -> dict[str, Any]:
    latencies = [r[mode]["elapsed_ms"] for r in records]
    exp_alloc = sum(r["expected_allocations"] for r in records)
    raw_alloc = sum(r[mode]["oracle"]["raw_allocations"] for r in records)
    val_alloc = sum(r[mode]["oracle"]["valid_allocations"] for r in records)
    stale_inj = sum(r[mode]["stale_injected"] for r in records)
    stale_blk = sum(r[mode]["stale_blocked"] for r in records)
    stale_exe = sum(r[mode]["stale_executed"] for r in records)
    late_inj = sum(r[mode]["late_injected"] for r in records)
    late_suc = sum(r[mode]["late_succeeded"] for r in records)
    late_blk_dl = sum(r[mode]["late_blocked_deadline"] for r in records)
    late_blk_oth = sum(r[mode]["late_blocked_other"] for r in records)
    dup_inj = sum(r[mode]["dup_injected"] for r in records)
    dup_ign = sum(r[mode]["dup_ignored"] for r in records)
    over_cap = sum(r[mode]["oracle"]["over_capacity_faculty"] for r in records)
    ctr_mis = sum(r[mode]["oracle"]["counter_mismatches"] for r in records)
    stale_alloc = sum(r[mode]["oracle"]["stale_allocations"] for r in records)
    late_alloc = sum(r[mode]["oracle"]["late_allocations"] for r in records)
    inel_alloc = sum(r[mode]["oracle"]["ineligible_allocations"] for r in records)
    noncan = sum(r[mode]["oracle"]["noncanonical_audit_ts"] for r in records)
    lock_err = sum(r[mode]["lock_errors"] for r in records)
    all_inv_ok = sum(1 for r in records if r[mode]["oracle"]["oracle_all_invariants_ok"])

    return {
        "n_histories": len(records),
        "expected_allocations": exp_alloc,
        "raw_allocations": raw_alloc,
        "valid_allocations": val_alloc,
        "stale_injected": stale_inj,
        "stale_blocked": stale_blk,
        "stale_executed": stale_exe,
        "stale_allocations_in_db": stale_alloc,
        "late_injected": late_inj,
        "late_succeeded": late_suc,
        "late_blocked_deadline": late_blk_dl,
        "late_blocked_other": late_blk_oth,
        "late_allocations_in_db": late_alloc,
        "dup_injected": dup_inj,
        "dup_ignored": dup_ign,
        "over_capacity_faculty": over_cap,
        "counter_mismatches": ctr_mis,
        "ineligible_allocations": inel_alloc,
        "noncanonical_audit_ts": noncan,
        "lock_errors": lock_err,
        "histories_passing_all_oracle_invariants": all_inv_ok,
        "median_history_ms": round(statistics.median(latencies), 2) if latencies else 0.0,
        "mean_history_ms": round(statistics.mean(latencies), 2) if latencies else 0.0,
    }


def _pct(num: int, den: int) -> str:
    return f"{num}/{den} ({(100.0 * num / den):.1f}%)" if den > 0 else "0/0 (n/a)"


def _format_overall_table(title: str, bl: dict[str, Any], rb: dict[str, Any]) -> list[str]:
    return [
        f"### {title}",
        "",
        "| Metric (numerator/denominator) | `baseline` | `revision_bound` |",
        "| :--- | :---: | :---: |",
        f"| Histories evaluated | {bl['n_histories']} | {rb['n_histories']} |",
        f"| Histories passing all oracle invariants | {_pct(bl['histories_passing_all_oracle_invariants'], bl['n_histories'])} | {_pct(rb['histories_passing_all_oracle_invariants'], rb['n_histories'])} |",
        f"| Raw finalized allocations / expected | {_pct(bl['raw_allocations'], bl['expected_allocations'])} | {_pct(rb['raw_allocations'], rb['expected_allocations'])} |",
        f"| Valid on-time current-rev allocations / expected | {_pct(bl['valid_allocations'], bl['expected_allocations'])} | {_pct(rb['valid_allocations'], rb['expected_allocations'])} |",
        f"| Stale decisions blocked / injected | {_pct(bl['stale_blocked'], bl['stale_injected'])} | {_pct(rb['stale_blocked'], rb['stale_injected'])} |",
        f"| Stale decisions executed / injected | {_pct(bl['stale_executed'], bl['stale_injected'])} | {_pct(rb['stale_executed'], rb['stale_injected'])} |",
        f"| Stale allocations in DB / raw allocations | {_pct(bl['stale_allocations_in_db'], bl['raw_allocations'])} | {_pct(rb['stale_allocations_in_db'], rb['raw_allocations'])} |",
        f"| Late accept attempts succeeded / injected | {_pct(bl['late_succeeded'], bl['late_injected'])} | {_pct(rb['late_succeeded'], rb['late_injected'])} |",
        f"| Late accepts blocked by deadline guard / injected | {_pct(bl['late_blocked_deadline'], bl['late_injected'])} | {_pct(rb['late_blocked_deadline'], rb['late_injected'])} |",
        f"| Late allocations in DB / raw allocations | {_pct(bl['late_allocations_in_db'], bl['raw_allocations'])} | {_pct(rb['late_allocations_in_db'], rb['raw_allocations'])} |",
        f"| Duplicate `decision_id` replays ignored / injected | {_pct(bl['dup_ignored'], bl['dup_injected'])} | {_pct(rb['dup_ignored'], rb['dup_injected'])} |",
        f"| Over-capacity faculty / histories | {bl['over_capacity_faculty']}/{bl['n_histories']} | {rb['over_capacity_faculty']}/{rb['n_histories']} |",
        f"| Counter mismatches / histories | {bl['counter_mismatches']}/{bl['n_histories']} | {rb['counter_mismatches']}/{rb['n_histories']} |",
        f"| Ineligible allocations | {bl['ineligible_allocations']} | {rb['ineligible_allocations']} |",
        f"| Non-canonical audit timestamps | {bl['noncanonical_audit_ts']} | {rb['noncanonical_audit_ts']} |",
        f"| Lock errors during contention | {bl['lock_errors']} | {rb['lock_errors']} |",
        f"| Median / mean history wall-clock latency (ms) | {bl['median_history_ms']} / {bl['mean_history_ms']} | {rb['median_history_ms']} / {rb['mean_history_ms']} |",
        "",
    ]


def _format_family_table(title: str, records: list[dict[str, Any]]) -> list[str]:
    fams = sorted({r["family"] for r in records})
    lines = [
        f"### {title}",
        "",
        "| Family (N) | BL valid/exp | RB valid/exp | BL stale exec/inj | RB stale blk/inj | BL late ok/inj | RB late blk/inj | BL inv ok | RB inv ok |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ]
    for fam in fams:
        sub = [r for r in records if r["family"] == fam]
        bl = _aggregate(sub, "baseline")
        rb = _aggregate(sub, "revision_bound")
        lines.append(
            f"| `{fam}` ({len(sub)}) | "
            f"{bl['valid_allocations']}/{bl['expected_allocations']} | "
            f"{rb['valid_allocations']}/{rb['expected_allocations']} | "
            f"{bl['stale_executed']}/{bl['stale_injected']} | "
            f"{rb['stale_blocked']}/{rb['stale_injected']} | "
            f"{bl['late_succeeded']}/{bl['late_injected']} | "
            f"{rb['late_blocked_deadline']}/{rb['late_injected']} | "
            f"{bl['histories_passing_all_oracle_invariants']}/{len(sub)} | "
            f"{rb['histories_passing_all_oracle_invariants']}/{len(sub)} |"
        )
    lines.append("")
    return lines


def _write_stratified_audit_csv(dev_recs: list[dict[str, Any]], res_recs: list[dict[str, Any]]) -> int:
    rng = random.Random(2026123099)
    sample: list[dict[str, Any]] = []
    for recs, per_fam in ((dev_recs, 2), (res_recs, 4)):
        fams = sorted({r["family"] for r in recs})
        for fam in fams:
            pool = [r for r in recs if r["family"] == fam]
            k = min(per_fam, len(pool))
            sample.extend(rng.sample(pool, k))

    csv_path = OUT_DIR / "independent_label_audit.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow([
            "split",
            "history_id",
            "family",
            "subtype",
            "expected_alloc",
            "bl_raw_alloc",
            "bl_valid_alloc",
            "bl_stale_alloc",
            "bl_late_alloc",
            "bl_oracle_ok",
            "rb_raw_alloc",
            "rb_valid_alloc",
            "rb_stale_alloc",
            "rb_late_alloc",
            "rb_oracle_ok",
            "manual_review_status",
        ])
        for r in sample:
            bo = r["baseline"]["oracle"]
            ro = r["revision_bound"]["oracle"]
            w.writerow([
                r["split"],
                r["history_id"],
                r["family"],
                r["subtype"],
                r["expected_allocations"],
                bo["raw_allocations"],
                bo["valid_allocations"],
                bo["stale_allocations"],
                bo["late_allocations"],
                bo["oracle_all_invariants_ok"],
                ro["raw_allocations"],
                ro["valid_allocations"],
                ro["stale_allocations"],
                ro["late_allocations"],
                ro["oracle_all_invariants_ok"],
                "PENDING_MANUAL_REVIEW",
            ])
    return len(sample)


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    TMP_DIR.mkdir(parents=True, exist_ok=True)

    dev_manifest = _build_dev_manifest()
    res_manifest = _build_reserved_manifest()

    # Confirm strict disjointness between dev and reserved sets
    dev_ids = {m["history_id"] for m in dev_manifest}
    res_ids = {m["history_id"] for m in res_manifest}
    assert dev_ids.isdisjoint(res_ids), "Dev and reserved history IDs must be disjoint"

    (OUT_DIR / "dev_30_manifest.json").write_text(json.dumps(dev_manifest, indent=2), encoding="utf-8")
    (OUT_DIR / "reserved_120_manifest.json").write_text(json.dumps(res_manifest, indent=2), encoding="utf-8")

    commit = _git_short_commit()
    env_info = {
        "os": platform.platform(),
        "python": sys.version.split()[0],
        "sqlite": sqlite3.sqlite_version,
        "git_commit": commit,
        "dev_seed": DEV_SEED,
        "reserved_seed": RESERVED_SEED,
        "reproduction_command": "python scripts\\run_comparative_eval.py",
    }

    all_records: dict[str, list[dict[str, Any]]] = {"dev": [], "reserved": []}
    unexpected_errors = 0

    for split_name, manifest in (("dev", dev_manifest), ("reserved", res_manifest)):
        for i, spec in enumerate(manifest, start=1):
            db_bl, c_bl = _run_history(spec, "baseline")
            o_bl = _independent_oracle_check(db_bl, "baseline")
            db_rb, c_rb = _run_history(spec, "revision_bound")
            o_rb = _independent_oracle_check(db_rb, "revision_bound")
            unexpected_errors += len(c_bl["errors"]) + len(c_rb["errors"])
            all_records[split_name].append({
                **spec,
                "baseline": {**c_bl, "oracle": o_bl},
                "revision_bound": {**c_rb, "oracle": o_rb},
            })
            if i % 30 == 0 or i == len(manifest):
                print(f"[{split_name}] completed {i}/{len(manifest)} histories")

    dev_bl = _aggregate(all_records["dev"], "baseline")
    dev_rb = _aggregate(all_records["dev"], "revision_bound")
    res_bl = _aggregate(all_records["reserved"], "baseline")
    res_rb = _aggregate(all_records["reserved"], "revision_bound")

    sample_n = _write_stratified_audit_csv(all_records["dev"], all_records["reserved"])

    payload = {
        "environment": env_info,
        "status": "PRELIMINARY_INITIAL_COMPARATIVE_RUN",
        "summary": {
            "dev": {"baseline": dev_bl, "revision_bound": dev_rb},
            "reserved": {"baseline": res_bl, "revision_bound": res_rb},
        },
        "audit_sample_rows": sample_n,
        "unexpected_errors": unexpected_errors,
        "records": all_records,
    }
    (OUT_DIR / "comparative_results.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")

    md: list[str] = [
        "# W01 Comparative Evaluation Report (Initial 30 Dev / 120 Reserved Run)",
        "",
        f"* **Source commit:** `{commit}`",
        f"* **Environment:** `{env_info['os']}` | Python `{env_info['python']}` | SQLite `{env_info['sqlite']}`",
        f"* **Reproduction command:** `{env_info['reproduction_command']}`",
        f"* **Datasets (disjoint seeds & IDs):** `dev_30_manifest.json` (`N=30`, seed `{DEV_SEED}`) and `reserved_120_manifest.json` (`N=120`, seed `{RESERVED_SEED}`)",
        "* **Independent oracle:** `_independent_oracle_check()` queries raw SQLite tables directly without importing `workflow.py`. Stratified manual audit CSV: `results/eval/independent_label_audit.csv` (`PENDING_MANUAL_REVIEW`).",
        "",
        "> **Methodological Note (Confounder Disclosure):** In `workflow.py` at commit `e2feca6`/`8e5fd36`, `mode=\"baseline\"` disables **both** revision-number binding (across `accept`/`return`/`reject`/`timeout`) **and** the deadline expiry check inside `accept_request`, while keeping `BEGIN IMMEDIATE`, capacity, eligibility, and `processed_decisions` duplicate guards identical to `revision_bound`. Therefore, stale-decision metrics and post-deadline metrics are reported separately above.",
        "",
    ]
    md.extend(_format_overall_table("Development Split — Overall (N=30)", dev_bl, dev_rb))
    md.extend(_format_family_table("Development Split — By Scenario Family (N=30)", all_records["dev"]))
    md.extend(_format_overall_table("Reserved Split — Overall (N=120)", res_bl, res_rb))
    md.extend(_format_family_table("Reserved Split — By Scenario Family (N=120)", all_records["reserved"]))

    (OUT_DIR / "comparative_report.md").write_text("\n".join(md) + "\n", encoding="utf-8")

    print("=== COMPARATIVE EVAL COMPLETE ===")
    print(f"Commit: {commit} | Unexpected errors: {unexpected_errors}")
    print(f"DEV (N=30)      | BL valid={dev_bl['valid_allocations']}/{dev_bl['expected_allocations']} stale_exec={dev_bl['stale_executed']}/{dev_bl['stale_injected']} late_ok={dev_bl['late_succeeded']}/{dev_bl['late_injected']} inv_ok={dev_bl['histories_passing_all_oracle_invariants']}/30 | RB valid={dev_rb['valid_allocations']}/{dev_rb['expected_allocations']} stale_blk={dev_rb['stale_blocked']}/{dev_rb['stale_injected']} late_blk={dev_rb['late_blocked_deadline']}/{rb_den(dev_rb)} inv_ok={dev_rb['histories_passing_all_oracle_invariants']}/30")
    print(f"RESERVED (N=120)| BL valid={res_bl['valid_allocations']}/{res_bl['expected_allocations']} stale_exec={res_bl['stale_executed']}/{res_bl['stale_injected']} late_ok={res_bl['late_succeeded']}/{res_bl['late_injected']} inv_ok={res_bl['histories_passing_all_oracle_invariants']}/120 | RB valid={res_rb['valid_allocations']}/{res_rb['expected_allocations']} stale_blk={res_rb['stale_blocked']}/{res_rb['stale_injected']} late_blk={res_rb['late_blocked_deadline']}/{rb_den(res_rb)} inv_ok={res_rb['histories_passing_all_oracle_invariants']}/120")
    print(f"Audit CSV written: {sample_n} stratified rows (PENDING_MANUAL_REVIEW)")
    if unexpected_errors > 0:
        sys.exit(1)


def rb_den(agg: dict[str, Any]) -> int:
    return int(agg["late_injected"])


if __name__ == "__main__":
    main()