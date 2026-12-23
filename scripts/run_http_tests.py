from __future__ import annotations

import json
import re
import sqlite3
import sys
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app import create_app, seed_demo_db
from db import run_read, run_write_tx

OUT_DIR = PROJECT_ROOT / "results" / "http"
TMP_DIR = PROJECT_ROOT / "data" / "regression_tmp"


def _csrf(html: str) -> str:
    m = re.search(r'name="csrf_token"\s+value="([^"]+)"', html)
    assert m, "csrf_token not found in HTML"
    return m.group(1)


def _decision_id(html: str) -> str:
    m = re.search(r'name="decision_id"\s+value="([^"]+)"', html)
    assert m, "decision_id not found in HTML"
    return m.group(1)


def _login(client: Any, username: str, password: str) -> None:
    page = client.get("/login")
    assert page.status_code == 200
    tok = _csrf(page.get_data(as_text=True))
    res = client.post("/login", data={"username": username, "password": password, "csrf_token": tok})
    assert res.status_code == 302, f"Login failed for {username}: {res.status_code}"


def _fresh_app(name: str) -> tuple[Any, Path]:
    db_path = TMP_DIR / f"http_{name}.db"
    seed_demo_db(db_path, reset=True)
    app = create_app(db_path=db_path, testing=True)
    return app, db_path


def _submit_via_http(client: Any, title: str, summary: str, ref: str, extra: dict[str, str] | None = None) -> tuple[Any, str | None]:
    dash = client.get("/student")
    tok = _csrf(dash.get_data(as_text=True))
    payload = {
        "csrf_token": tok,
        "project_title": title,
        "evidence_summary": summary,
        "evidence_ref": ref,
    }
    if extra:
        payload.update(extra)
    res = client.post("/student/requests", data=payload)
    loc = res.headers.get("Location", "")
    m = re.search(r"/student/requests/([^/?]+)", loc)
    return res, (m.group(1) if m else None)


def _attempt_for_req(db_path: Path, request_id: str) -> int:
    def _q(conn: sqlite3.Connection) -> int:
        row = conn.execute(
            "SELECT attempt_id FROM faculty_requests WHERE request_id = ? ORDER BY attempt_id DESC LIMIT 1",
            (request_id,),
        ).fetchone()
        assert row is not None, f"No attempt found for {request_id}"
        return int(row["attempt_id"])

    return run_read(db_path, _q)


def _check_invariants(db_path: Path) -> tuple[bool, list[str]]:
    issues: list[str] = []

    def _q(conn: sqlite3.Connection) -> None:
        for fac in conn.execute("SELECT faculty_id, allocated_count, max_capacity FROM faculty"):
            actual = conn.execute(
                "SELECT COUNT(*) AS c FROM allocations WHERE faculty_id = ?",
                (fac["faculty_id"],),
            ).fetchone()["c"]
            if fac["allocated_count"] != actual:
                issues.append(f"{fac['faculty_id']} counter={fac['allocated_count']} != allocations={actual}")
            if actual > fac["max_capacity"]:
                issues.append(f"{fac['faculty_id']} exceeded capacity {actual}>{fac['max_capacity']}")
        dup_req = conn.execute(
            "SELECT request_id, COUNT(*) AS c FROM allocations GROUP BY request_id HAVING c > 1"
        ).fetchall()
        if dup_req:
            issues.append(f"Duplicate allocation request_ids: {[r['request_id'] for r in dup_req]}")
        bad_mode = conn.execute(
            "SELECT COUNT(*) AS c FROM audit_diary WHERE mode != 'revision_bound'"
        ).fetchone()["c"]
        if bad_mode:
            issues.append(f"Found {bad_mode} audit_diary rows outside revision_bound mode")

    run_read(db_path, _q)
    return len(issues) == 0, issues


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    TMP_DIR.mkdir(parents=True, exist_ok=True)
    tests: list[dict[str, Any]] = []
    used_dbs: list[Path] = []

    def _record(tid: str, ok: bool, expected: dict[str, Any], observed: dict[str, Any]) -> None:
        tests.append({"test_id": tid, "passed": ok, "expected": expected, "observed": observed})

    # H01: Unauthenticated access blocked
    app1, db1 = _fresh_app("unauth")
    used_dbs.append(db1)
    c_anon = app1.test_client()
    r_g1 = c_anon.get("/student")
    r_g2 = c_anon.get("/faculty")
    r_p1 = c_anon.post("/student/requests", data={"project_title": "X"})
    ok1 = all(r.status_code == 302 and "/login" in r.headers.get("Location", "") for r in (r_g1, r_g2, r_p1))
    _record(
        "H01_unauthenticated_access_blocked",
        ok1,
        {"status": "302 to /login for all 3"},
        {"student_get": r_g1.status_code, "faculty_get": r_g2.status_code, "student_post": r_p1.status_code},
    )

    # H02: Happy path (student submit -> faculty accept -> student audited status)
    app2, db2 = _fresh_app("happy")
    used_dbs.append(db2)
    cs1, cf1 = app2.test_client(), app2.test_client()
    _login(cs1, "student1", "demo-s01")
    r_sub, req_id = _submit_via_http(cs1, "Smart Grid Alloc", "Initial draft", "synth://v1")
    att_id = _attempt_for_req(db2, req_id or "")
    _login(cf1, "faculty1", "demo-f01")
    f_dash = cf1.get("/faculty").get_data(as_text=True)
    f_det = cf1.get(f"/faculty/attempts/{att_id}").get_data(as_text=True)
    r_acc = cf1.post(
        f"/faculty/attempts/{att_id}/decide",
        data={
            "csrf_token": _csrf(f_det),
            "decision_id": _decision_id(f_det),
            "expected_revision_no": "1",
            "action": "accept",
            "reason": "Looks solid",
        },
    )
    s_det = cs1.get(f"/student/requests/{req_id}").get_data(as_text=True)
    alloc_cnt = run_read(db2, lambda c: c.execute("SELECT COUNT(*) AS n FROM allocations").fetchone()["n"])
    fac_cnt = run_read(db2, lambda c: c.execute("SELECT allocated_count FROM faculty WHERE faculty_id='F01'").fetchone()["allocated_count"])
    ok2 = r_sub.status_code == 302 and (req_id in f_dash) and r_acc.status_code == 302 and "ALLOCATED" in s_det and "FACULTY_ACCEPTED" in s_det and alloc_cnt == 1 and fac_cnt == 1
    _record(
        "H02_happy_path_submit_accept_status",
        ok2,
        {"allocations": 1, "faculty_allocated_count": 1, "status": "ALLOCATED"},
        {"submit": r_sub.status_code, "accept": r_acc.status_code, "allocations": alloc_cnt, "faculty_allocated_count": fac_cnt, "audited": "FACULTY_ACCEPTED" in s_det},
    )

    # H03: Return -> student resubmit -> reject -> reroute to F02
    app3, db3 = _fresh_app("return_reject")
    used_dbs.append(db3)
    cs1, cf1 = app3.test_client(), app3.test_client()
    _login(cs1, "student1", "demo-s01")
    _, req_id3 = _submit_via_http(cs1, "Vision Routing", "Draft 1", "synth://vr-1")
    att3 = _attempt_for_req(db3, req_id3 or "")
    _login(cf1, "faculty1", "demo-f01")
    det3 = cf1.get(f"/faculty/attempts/{att3}").get_data(as_text=True)
    r_ret = cf1.post(
        f"/faculty/attempts/{att3}/decide",
        data={
            "csrf_token": _csrf(det3),
            "decision_id": _decision_id(det3),
            "expected_revision_no": "1",
            "action": "return",
            "reason": "Add dataset link",
        },
    )
    s_ret_html = cs1.get(f"/student/requests/{req_id3}").get_data(as_text=True)
    r_resub = cs1.post(
        f"/student/requests/{req_id3}/resubmit",
        data={"csrf_token": _csrf(s_ret_html), "evidence_summary": "Draft 2", "evidence_ref": "synth://vr-2"},
    )
    det3_v2 = cf1.get(f"/faculty/attempts/{att3}").get_data(as_text=True)
    r_rej = cf1.post(
        f"/faculty/attempts/{att3}/decide",
        data={
            "csrf_token": _csrf(det3_v2),
            "decision_id": _decision_id(det3_v2),
            "expected_revision_no": "2",
            "action": "reject",
            "reason": "Out of lab focus",
        },
    )
    next_hop = run_read(
        db3,
        lambda c: c.execute(
            "SELECT faculty_id, status FROM faculty_requests WHERE request_id=? ORDER BY attempt_id DESC LIMIT 1",
            (req_id3,),
        ).fetchone(),
    )
    ok3 = r_ret.status_code == 302 and "RETURNED" in s_ret_html and r_resub.status_code == 302 and r_rej.status_code == 302 and next_hop["faculty_id"] == "F02" and next_hop["status"] == "ACTIVE_REVIEW"
    _record(
        "H03_return_resubmit_reject_reroute",
        ok3,
        {"next_faculty": "F02", "next_status": "ACTIVE_REVIEW"},
        {"return": r_ret.status_code, "resubmit": r_resub.status_code, "reject": r_rej.status_code, "next_faculty": next_hop["faculty_id"], "next_status": next_hop["status"]},
    )

    # H04: Unauthorized cross-user & cross-role access (all with valid CSRF tokens)
    app4, db4 = _fresh_app("auth")
    used_dbs.append(db4)
    cs1, cs2, cf1, cf2 = app4.test_client(), app4.test_client(), app4.test_client(), app4.test_client()
    _login(cs1, "student1", "demo-s01")
    _login(cs2, "student2", "demo-s02")
    _login(cf1, "faculty1", "demo-f01")
    _login(cf2, "faculty2", "demo-f02")
    _, req_id4 = _submit_via_http(cs1, "Private S01 Req", "S01 data", "synth://p1")
    att4 = _attempt_for_req(db4, req_id4 or "")
    s2_tok = _csrf(cs2.get("/student").get_data(as_text=True))
    f2_tok = _csrf(cf2.get("/faculty").get_data(as_text=True))
    s1_tok = _csrf(cs1.get("/student").get_data(as_text=True))
    f1_tok = _csrf(cf1.get("/faculty").get_data(as_text=True))
    codes4 = {
        "s2_get_s1": cs2.get(f"/student/requests/{req_id4}").status_code,
        "s2_resub_s1": cs2.post(f"/student/requests/{req_id4}/resubmit", data={"csrf_token": s2_tok, "evidence_summary": "hack", "evidence_ref": "x"}).status_code,
        "f2_get_f1_hop": cf2.get(f"/faculty/attempts/{att4}").status_code,
        "f2_decide_f1_hop": cf2.post(f"/faculty/attempts/{att4}/decide", data={"csrf_token": f2_tok, "decision_id": "x1", "expected_revision_no": "1", "action": "accept"}).status_code,
        "s1_get_faculty": cs1.get("/faculty").status_code,
        "s1_decide": cs1.post(f"/faculty/attempts/{att4}/decide", data={"csrf_token": s1_tok, "decision_id": "x2", "expected_revision_no": "1", "action": "accept"}).status_code,
        "f1_submit_student": cf1.post("/student/requests", data={"csrf_token": f1_tok, "project_title": "X", "evidence_summary": "Y", "evidence_ref": "Z"}).status_code,
    }
    ok4 = all(v == 403 for v in codes4.values())
    _record("H04_unauthorized_cross_user_and_role_access", ok4, {"all_status": 403}, codes4)

    # H05: Forged actor/role ignored and forbidden test-only/baseline params rejected
    # Use cs2 (S02) because S01 already submitted req_id4 in db4 (one request per student_id).
    r_forge_s, req_id5 = _submit_via_http(
        cs2, "Forged Test", "Summary", "synth://f1", extra={"student_id": "S01", "role": "FACULTY"}
    )
    owner5 = run_read(
        db4,
        lambda c: c.execute(
            "SELECT student_id FROM project_requests WHERE request_id=?", (req_id5,)
        ).fetchone()["student_id"],
    )
    r_forge_f = cf2.post(
        f"/faculty/attempts/{att4}/decide",
        data={
            "csrf_token": f2_tok,
            "decision_id": "x3",
            "expected_revision_no": "1",
            "action": "accept",
            "faculty_id": "F01",
            "role": "FACULTY",
        },
    )
    f1_det4 = cf1.get(f"/faculty/attempts/{att4}").get_data(as_text=True)
    f1_t4, f1_d4 = _csrf(f1_det4), _decision_id(f1_det4)
    bad_param_codes = {
        "mode_baseline": cf1.post(
            f"/faculty/attempts/{att4}/decide",
            data={"csrf_token": f1_t4, "decision_id": f1_d4, "expected_revision_no": "1", "action": "accept", "mode": "baseline"},
        ).status_code,
        "now_utc": cf1.post(
            f"/faculty/attempts/{att4}/decide",
            data={"csrf_token": f1_t4, "decision_id": f1_d4, "expected_revision_no": "1", "action": "accept", "now_utc": "2026-01-01T00:00:00.000Z"},
        ).status_code,
        "simulate_delay_s": cf1.post(
            f"/faculty/attempts/{att4}/decide",
            data={"csrf_token": f1_t4, "decision_id": f1_d4, "expected_revision_no": "1", "action": "accept", "simulate_delay_s": "1"},
        ).status_code,
        "force": cf1.post(
            f"/faculty/attempts/{att4}/decide",
            data={"csrf_token": f1_t4, "decision_id": f1_d4, "expected_revision_no": "1", "action": "accept", "force": "true"},
        ).status_code,
    }
    ok5 = (
        r_forge_s.status_code == 302
        and owner5 == "S02"
        and r_forge_f.status_code == 403
        and all(c == 400 for c in bad_param_codes.values())
    )
    _record(
        "H05_forged_actor_role_and_test_params",
        ok5,
        {"created_owner": "S02", "forged_faculty_status": 403, "forbidden_params": 400},
        {"created_owner": owner5, "forged_faculty_status": r_forge_f.status_code, "forbidden_params": bad_param_codes},
    )

    # H06 + H11: Stale revisions after resubmission rejected (409) without retry-as-lock-failure
    app6, db6 = _fresh_app("stale")
    used_dbs.append(db6)
    cs1, cf1 = app6.test_client(), app6.test_client()
    _login(cs1, "student1", "demo-s01")
    _login(cf1, "faculty1", "demo-f01")
    _, req_id6 = _submit_via_http(cs1, "Stale HTTP Test", "v1", "synth://s1")
    att6 = _attempt_for_req(db6, req_id6 or "")
    det6 = cf1.get(f"/faculty/attempts/{att6}").get_data(as_text=True)
    cf1.post(f"/faculty/attempts/{att6}/decide", data={"csrf_token": _csrf(det6), "decision_id": _decision_id(det6), "expected_revision_no": "1", "action": "return", "reason": "Update ref"})
    s_html6 = cs1.get(f"/student/requests/{req_id6}").get_data(as_text=True)
    cs1.post(f"/student/requests/{req_id6}/resubmit", data={"csrf_token": _csrf(s_html6), "evidence_summary": "v2", "evidence_ref": "synth://s2"})
    det6_v2 = cf1.get(f"/faculty/attempts/{att6}").get_data(as_text=True)
    t6 = _csrf(det6_v2)
    r_st_acc = cf1.post(f"/faculty/attempts/{att6}/decide", data={"csrf_token": t6, "decision_id": "stale-acc-1", "expected_revision_no": "1", "action": "accept"})
    r_st_ret = cf1.post(f"/faculty/attempts/{att6}/decide", data={"csrf_token": t6, "decision_id": "stale-ret-1", "expected_revision_no": "1", "action": "return", "reason": "old"})
    r_st_rej = cf1.post(f"/faculty/attempts/{att6}/decide", data={"csrf_token": t6, "decision_id": "stale-rej-1", "expected_revision_no": "1", "action": "reject"})
    stale_events = run_read(db6, lambda c: c.execute("SELECT COUNT(*) AS n FROM audit_diary WHERE request_id=? AND event_type='STALE_DECISION_REJECTED'", (req_id6,)).fetchone()["n"])
    ok6 = all(r.status_code == 409 and "REJECTED_STALE_REVISION" in r.get_data(as_text=True) for r in (r_st_acc, r_st_ret, r_st_rej))
    _record(
        "H06_stale_revision_rejected_after_resubmit",
        ok6,
        {"all_status": 409, "outcome": "REJECTED_STALE_REVISION"},
        {"accept": r_st_acc.status_code, "return": r_st_ret.status_code, "reject": r_st_rej.status_code},
    )
    _record(
        "H11_business_rejections_not_retried_as_lock_failures",
        stale_events == 3,
        {"stale_audit_events": 3},
        {"stale_audit_events": stale_events},
    )

    # H07: Duplicate decision_id replay ignored safely
    app7, db7 = _fresh_app("dup")
    used_dbs.append(db7)
    cs1, cf1 = app7.test_client(), app7.test_client()
    _login(cs1, "student1", "demo-s01")
    _login(cf1, "faculty1", "demo-f01")
    _, req_id7 = _submit_via_http(cs1, "Dup Test", "v1", "synth://d1")
    att7 = _attempt_for_req(db7, req_id7 or "")
    det7 = cf1.get(f"/faculty/attempts/{att7}").get_data(as_text=True)
    t7 = _csrf(det7)
    r_d1 = cf1.post(f"/faculty/attempts/{att7}/decide", data={"csrf_token": t7, "decision_id": "dup-key-001", "expected_revision_no": "1", "action": "accept"})
    r_d2 = cf1.post(f"/faculty/attempts/{att7}/decide", data={"csrf_token": t7, "decision_id": "dup-key-001", "expected_revision_no": "1", "action": "accept"})
    alloc7 = run_read(db7, lambda c: c.execute("SELECT COUNT(*) AS n FROM allocations").fetchone()["n"])
    fac7 = run_read(db7, lambda c: c.execute("SELECT allocated_count FROM faculty WHERE faculty_id='F01'").fetchone()["allocated_count"])
    ok7 = r_d1.status_code == 302 and r_d2.status_code == 409 and "DUPLICATE_IGNORED" in r_d2.get_data(as_text=True) and alloc7 == 1 and fac7 == 1
    _record(
        "H07_duplicate_decision_id_retry",
        ok7,
        {"first": 302, "replay": 409, "outcome": "DUPLICATE_IGNORED", "allocations": 1},
        {"first": r_d1.status_code, "replay": r_d2.status_code, "allocations": alloc7, "faculty_allocated_count": fac7},
    )

    # H08: Capacity limit enforced over HTTP (F01 max_capacity = 1)
    app8, db8 = _fresh_app("capacity")
    used_dbs.append(db8)
    cs1, cs2, cf1 = app8.test_client(), app8.test_client(), app8.test_client()
    _login(cs1, "student1", "demo-s01")
    _login(cs2, "student2", "demo-s02")
    _login(cf1, "faculty1", "demo-f01")
    _, req8_a = _submit_via_http(cs1, "Cap A", "v1", "synth://c1")
    _, req8_b = _submit_via_http(cs2, "Cap B", "v1", "synth://c2")
    att8_a = _attempt_for_req(db8, req8_a or "")
    att8_b = _attempt_for_req(db8, req8_b or "")
    d8a = cf1.get(f"/faculty/attempts/{att8_a}").get_data(as_text=True)
    d8b = cf1.get(f"/faculty/attempts/{att8_b}").get_data(as_text=True)
    r_c1 = cf1.post(f"/faculty/attempts/{att8_a}/decide", data={"csrf_token": _csrf(d8a), "decision_id": _decision_id(d8a), "expected_revision_no": "1", "action": "accept"})
    r_c2 = cf1.post(f"/faculty/attempts/{att8_b}/decide", data={"csrf_token": _csrf(d8b), "decision_id": _decision_id(d8b), "expected_revision_no": "1", "action": "accept"})
    alloc8 = run_read(db8, lambda c: c.execute("SELECT COUNT(*) AS n FROM allocations").fetchone()["n"])
    ok8 = r_c1.status_code == 302 and r_c2.status_code == 409 and "REJECTED_CAPACITY" in r_c2.get_data(as_text=True) and alloc8 == 1
    _record(
        "H08_capacity_limit_enforced",
        ok8,
        {"first": 302, "second": 409, "outcome": "REJECTED_CAPACITY", "allocations": 1},
        {"first": r_c1.status_code, "second": r_c2.status_code, "allocations": alloc8},
    )

    # H09: Deadline failure using real server clock (no now_utc exposed through HTTP)
    app9, db9 = _fresh_app("deadline")
    used_dbs.append(db9)
    cs1, cf1 = app9.test_client(), app9.test_client()
    _login(cs1, "student1", "demo-s01")
    _login(cf1, "faculty1", "demo-f01")
    _, req9 = _submit_via_http(cs1, "Expired Req", "v1", "synth://e1")
    att9 = _attempt_for_req(db9, req9 or "")
    # Test harness advances deadline into the past directly in isolated test SQLite DB.
    run_write_tx(
        db9,
        lambda conn, _cid: conn.execute(
            "UPDATE faculty_requests SET review_deadline = '2026-01-01T00:00:00.000Z' WHERE attempt_id = ?",
            (att9,),
        ),
        connection_id="test-harness-expire",
    )
    d9 = cf1.get(f"/faculty/attempts/{att9}").get_data(as_text=True)
    r_exp = cf1.post(f"/faculty/attempts/{att9}/decide", data={"csrf_token": _csrf(d9), "decision_id": _decision_id(d9), "expected_revision_no": "1", "action": "accept"})
    alloc9 = run_read(db9, lambda c: c.execute("SELECT COUNT(*) AS n FROM allocations").fetchone()["n"])
    ok9 = r_exp.status_code == 409 and "REJECTED_DEADLINE_EXPIRED" in r_exp.get_data(as_text=True) and alloc9 == 0
    _record(
        "H09_deadline_expired_rejected_real_clock",
        ok9,
        {"status": 409, "outcome": "REJECTED_DEADLINE_EXPIRED", "allocations": 0},
        {"status": r_exp.status_code, "allocations": alloc9},
    )

    # H10: CSRF protection enforced on authenticated POST
    app10, db10 = _fresh_app("csrf")
    used_dbs.append(db10)
    cs1 = app10.test_client()
    _login(cs1, "student1", "demo-s01")
    r_csrf = cs1.post("/student/requests", data={"csrf_token": "wrong-token", "project_title": "X", "evidence_summary": "Y", "evidence_ref": "Z"})
    req_cnt10 = run_read(db10, lambda c: c.execute("SELECT COUNT(*) AS n FROM project_requests").fetchone()["n"])
    ok10 = r_csrf.status_code == 400 and "INVALID_CSRF" in r_csrf.get_data(as_text=True) and req_cnt10 == 0
    _record(
        "H10_csrf_protection_enforced",
        ok10,
        {"status": 400, "outcome": "INVALID_CSRF", "requests_created": 0},
        {"status": r_csrf.status_code, "requests_created": req_cnt10},
    )

    # H12: Database invariants preserved across all HTTP test DBs
    all_issues: dict[str, list[str]] = {}
    for dbp in used_dbs:
        ok_db, iss = _check_invariants(dbp)
        if not ok_db:
            all_issues[dbp.name] = iss
    _record(
        "H12_db_invariants_preserved",
        len(all_issues) == 0,
        {"dbs_checked": len(used_dbs), "issues": 0},
        {"dbs_checked": len(used_dbs), "issues": all_issues},
    )

    failures = [t for t in tests if not t["passed"]]
    summary = {"total_tests": len(tests), "passed": len(tests) - len(failures), "failures": len(failures), "tests": tests}
    (OUT_DIR / "http_test_results.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    md = [
        "# W01 Local Flask HTTP Integration & Authorization Test Results",
        "",
        "| Test ID | Pass | Expected | Observed |",
        "| :--- | :---: | :--- | :--- |",
    ]
    for t in tests:
        md.append(f"| `{t['test_id']}` | **{'PASS' if t['passed'] else 'FAIL'}** | `{json.dumps(t['expected'])}` | `{json.dumps(t['observed'])}` |")
    (OUT_DIR / "http_test_report.md").write_text("\n".join(md) + "\n", encoding="utf-8")

    print(f"=== HTTP INTEGRATION SUITE COMPLETE: {summary['passed']}/{summary['total_tests']} passed ===")
    if failures:
        for f in failures:
            print("FAIL:", f["test_id"], f["observed"])
        sys.exit(1)


if __name__ == "__main__":
    main()