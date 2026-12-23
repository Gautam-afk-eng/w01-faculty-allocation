from __future__ import annotations

import argparse
import hmac
import os
import secrets
import sqlite3
import uuid
from functools import wraps
from pathlib import Path
from typing import Any, Callable

from flask import (
    Flask,
    flash,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

from db import DEFAULT_SCHEMA_PATH, init_db, run_read, run_write_tx
from workflow import (
    accept_request,
    reject_request,
    resubmit_evidence,
    return_request,
    submit_request,
)

PROJECT_ROOT = Path(__file__).resolve().parent

FORBIDDEN_PARAMS = frozenset(
    {"mode", "now_utc", "simulate_delay_s", "force", "baseline"}
)


def _build_demo_users() -> dict[str, dict[str, str]]:
    """Fictional local-only accounts mapped to synthetic student/faculty records."""
    return {
        "student1": {
            "actor_id": "S01",
            "role": "STUDENT",
            "display_name": "Synth Student One (S01)",
            "password_hash": generate_password_hash("demo-s01"),
        },
        "student2": {
            "actor_id": "S02",
            "role": "STUDENT",
            "display_name": "Synth Student Two (S02)",
            "password_hash": generate_password_hash("demo-s02"),
        },
        "student3": {
            "actor_id": "S03",
            "role": "STUDENT",
            "display_name": "Synth Student Three (S03, Ineligible)",
            "password_hash": generate_password_hash("demo-s03"),
        },
        "faculty1": {
            "actor_id": "F01",
            "role": "FACULTY",
            "display_name": "Dr. Synth Alpha (F01)",
            "password_hash": generate_password_hash("demo-f01"),
        },
        "faculty2": {
            "actor_id": "F02",
            "role": "FACULTY",
            "display_name": "Dr. Synth Beta (F02)",
            "password_hash": generate_password_hash("demo-f02"),
        },
    }


def seed_demo_db(db_path: Path, reset: bool = True) -> None:
    """Create and seed an isolated synthetic database for the local Flask prototype."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    init_db(db_path, DEFAULT_SCHEMA_PATH, reset=reset)

    faculty_rows = [
        ("F01", "F01", "Dr. Synth Alpha", "AI Systems", 1, 1),
        ("F02", "F02", "Dr. Synth Beta", "Data Engineering", 2, 1),
    ]
    student_rows = [
        ("S01", "S01", "Synth Student One", "AIML", 1, ["F01", "F02"]),
        ("S02", "S02", "Synth Student Two", "AIML", 1, ["F01", "F02"]),
        ("S03", "S03", "Synth Student Three", "AIML", 0, ["F01", "F02"]),
    ]

    def _seed(conn: sqlite3.Connection, _cid: str) -> None:
        for fid, code, name, area, cap, acc in faculty_rows:
            conn.execute(
                """
                INSERT INTO faculty (faculty_id, faculty_code, display_name, research_area, max_capacity, is_accepting)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (fid, code, name, area, cap, acc),
            )
        for sid, code, name, stream, elig, prefs in student_rows:
            conn.execute(
                """
                INSERT INTO students (student_id, student_code, full_name, stream, is_eligible)
                VALUES (?, ?, ?, ?, ?)
                """,
                (sid, code, name, stream, elig),
            )
            for rank_order, fid in enumerate(prefs, start=1):
                conn.execute(
                    """
                    INSERT INTO ranked_preferences (student_id, faculty_id, rank_order, is_active)
                    VALUES (?, ?, ?, 1)
                    """,
                    (sid, fid, rank_order),
                )

    run_write_tx(db_path, _seed, connection_id="seed-flask-demo")


def create_app(db_path: Path | None = None, testing: bool = False) -> Flask:
    app = Flask(__name__)
    app.config["SECRET_KEY"] = os.environ.get("W01_SECRET_KEY") or secrets.token_hex(32)
    app.config["SESSION_COOKIE_HTTPONLY"] = True
    app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
    app.config["TESTING"] = testing
    app.config["REVIEW_WINDOW_SECONDS"] = 3600
    app.config["DB_PATH"] = Path(db_path) if db_path is not None else PROJECT_ROOT / "data" / "web_demo.db"
    app.config["DEMO_USERS"] = _build_demo_users()

    if not testing and not app.config["DB_PATH"].exists():
        seed_demo_db(app.config["DB_PATH"], reset=True)

    def _get_csrf_token() -> str:
        tok = session.get("csrf_token")
        if not tok:
            tok = secrets.token_urlsafe(32)
            session["csrf_token"] = tok
        return tok

    def _csrf_ok() -> bool:
        expected = session.get("csrf_token") or ""
        supplied = request.form.get("csrf_token") or request.headers.get("X-CSRF-Token") or ""
        return bool(expected) and bool(supplied) and hmac.compare_digest(expected, supplied)

    def _current_user() -> dict[str, str] | None:
        uname = session.get("username")
        if not uname:
            return None
        record = app.config["DEMO_USERS"].get(uname)
        if record is None:
            return None
        return {
            "username": uname,
            "actor_id": record["actor_id"],
            "role": record["role"],
            "display_name": record["display_name"],
        }

    def _render_error(code: int, title: str, outcome: str, message: str) -> tuple[str, int]:
        return (
            render_template(
                "error.html",
                code=code,
                title=title,
                outcome=outcome,
                message=message,
            ),
            code,
        )

    def _handle_lock_error(exc: sqlite3.OperationalError) -> tuple[str, int]:
        msg = str(exc).lower()
        if "locked" in msg or "busy" in msg:
            return _render_error(
                503,
                "Database Busy",
                "LOCK_TIMEOUT",
                "The SQLite write lock is temporarily busy. Retry safely using the same decision ID.",
            )
        raise exc

    def _require_role(role: str) -> Callable[..., Any]:
        def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
            @wraps(fn)
            def wrapper(*args: Any, **kwargs: Any) -> Any:
                user = _current_user()
                if user is None:
                    return redirect(url_for("login"))
                if user["role"] != role:
                    return _render_error(
                        403,
                        "Forbidden",
                        "UNAUTHORIZED_ROLE",
                        f"This action requires role {role}.",
                    )
                return fn(*args, **kwargs)

            return wrapper

        return decorator

    @app.context_processor
    def inject_globals() -> dict[str, Any]:
        return {
            "csrf_token": _get_csrf_token(),
            "current_user": _current_user(),
        }

    @app.before_request
    def reject_forbidden_params() -> Any:
        keys = set(request.args.keys()) | set(request.form.keys())
        if request.is_json:
            body = request.get_json(silent=True)
            if isinstance(body, dict):
                keys |= set(body.keys())
        found = sorted(keys & FORBIDDEN_PARAMS)
        if found:
            return _render_error(
                400,
                "Forbidden Parameter",
                "FORBIDDEN_PARAMETER",
                f"Test-only or mode-override parameters are disabled on the website: {', '.join(found)}.",
            )
        return None

    @app.route("/")
    def index() -> Any:
        user = _current_user()
        if user is None:
            return redirect(url_for("login"))
        if user["role"] == "STUDENT":
            return redirect(url_for("student_dashboard"))
        return redirect(url_for("faculty_dashboard"))

    @app.route("/login", methods=["GET", "POST"])
    def login() -> Any:
        if request.method == "POST":
            if not _csrf_ok():
                return _render_error(
                    400,
                    "Invalid CSRF Token",
                    "INVALID_CSRF",
                    "Missing or invalid CSRF token.",
                )
            username = request.form.get("username", "").strip()
            password = request.form.get("password", "")
            record = app.config["DEMO_USERS"].get(username)
            if record is None or not check_password_hash(record["password_hash"], password):
                return render_template("login.html", error="Invalid username or password."), 401

            session.clear()
            session["username"] = username
            session["csrf_token"] = secrets.token_urlsafe(32)
            if record["role"] == "STUDENT":
                return redirect(url_for("student_dashboard"))
            return redirect(url_for("faculty_dashboard"))

        return render_template("login.html", error=None)

    @app.route("/logout", methods=["POST"])
    def logout() -> Any:
        if not _csrf_ok():
            return _render_error(400, "Invalid CSRF Token", "INVALID_CSRF", "Missing or invalid CSRF token.")
        session.clear()
        return redirect(url_for("login"))

    @app.route("/student")
    @_require_role("STUDENT")
    def student_dashboard() -> Any:
        user = _current_user()
        assert user is not None

        def _q(conn: sqlite3.Connection) -> dict[str, Any]:
            student = conn.execute(
                "SELECT student_id, full_name, stream, is_eligible FROM students WHERE student_id = ?",
                (user["actor_id"],),
            ).fetchone()
            prefs = conn.execute(
                """
                SELECT rp.rank_order, rp.faculty_id, f.display_name, f.allocated_count, f.max_capacity, f.is_accepting
                FROM ranked_preferences rp
                JOIN faculty f ON f.faculty_id = rp.faculty_id
                WHERE rp.student_id = ? AND rp.is_active = 1
                ORDER BY rp.rank_order ASC
                """,
                (user["actor_id"],),
            ).fetchall()
            reqs = conn.execute(
                """
                SELECT request_id, project_title, request_status, current_revision_no, updated_at
                FROM project_requests
                WHERE student_id = ?
                ORDER BY created_at DESC
                """,
                (user["actor_id"],),
            ).fetchall()
            return {
                "student": dict(student) if student else None,
                "prefs": [dict(r) for r in prefs],
                "requests": [dict(r) for r in reqs],
            }

        data = run_read(app.config["DB_PATH"], _q)
        return render_template("student.html", **data)

    @app.route("/student/requests", methods=["POST"])
    @_require_role("STUDENT")
    def student_submit() -> Any:
        if not _csrf_ok():
            return _render_error(400, "Invalid CSRF Token", "INVALID_CSRF", "Missing or invalid CSRF token.")
        user = _current_user()
        assert user is not None

        # Never read student_id or role from request parameters; always bind from server session.
        title = request.form.get("project_title", "").strip()
        summary = request.form.get("evidence_summary", "").strip()
        ev_ref = request.form.get("evidence_ref", "").strip()
        if not title or not summary or not ev_ref:
            return _render_error(
                400,
                "Missing Fields",
                "INVALID_INPUT",
                "Project title, evidence summary, and evidence reference are all required.",
            )

        request_id = f"REQ-{uuid.uuid4().hex[:8].upper()}"
        try:
            res = submit_request(
                app.config["DB_PATH"],
                request_id=request_id,
                student_id=user["actor_id"],
                project_title=title,
                evidence_summary=summary,
                evidence_ref=ev_ref,
                scenario_tag="flask_local_demo",
                mode="revision_bound",
                review_window_seconds=app.config["REVIEW_WINDOW_SECONDS"],
                connection_id=f"http-stu-{user['actor_id']}",
            )
        except ValueError as exc:
            return _render_error(400, "Submission Rejected", "INVALID_REQUEST", str(exc))
        except sqlite3.OperationalError as exc:
            return _handle_lock_error(exc)

        flash(f"Submitted {request_id} (status: {res['status']}).", "success")
        return redirect(url_for("student_request_detail", request_id=request_id))

    @app.route("/student/requests/<request_id>")
    @_require_role("STUDENT")
    def student_request_detail(request_id: str) -> Any:
        user = _current_user()
        assert user is not None

        def _q(conn: sqlite3.Connection) -> dict[str, Any] | None:
            req = conn.execute(
                "SELECT * FROM project_requests WHERE request_id = ?",
                (request_id,),
            ).fetchone()
            if req is None:
                return None
            revs = conn.execute(
                "SELECT * FROM evidence_revisions WHERE request_id = ? ORDER BY revision_no ASC",
                (request_id,),
            ).fetchall()
            hops = conn.execute(
                "SELECT * FROM faculty_requests WHERE request_id = ? ORDER BY attempt_id ASC",
                (request_id,),
            ).fetchall()
            alloc = conn.execute(
                "SELECT * FROM allocations WHERE request_id = ?",
                (request_id,),
            ).fetchone()
            audit = conn.execute(
                "SELECT * FROM audit_diary WHERE request_id = ? ORDER BY log_id ASC",
                (request_id,),
            ).fetchall()
            return {
                "req": dict(req),
                "revisions": [dict(r) for r in revs],
                "hops": [dict(r) for r in hops],
                "allocation": dict(alloc) if alloc else None,
                "audit": [dict(r) for r in audit],
            }

        data = run_read(app.config["DB_PATH"], _q)
        if data is None:
            return _render_error(404, "Not Found", "NOT_FOUND", f"Request {request_id} does not exist.")
        if data["req"]["student_id"] != user["actor_id"]:
            return _render_error(403, "Forbidden", "WRONG_OWNER", "You may only view your own requests.")
        return render_template("student_detail.html", **data)

    @app.route("/student/requests/<request_id>/resubmit", methods=["POST"])
    @_require_role("STUDENT")
    def student_resubmit(request_id: str) -> Any:
        if not _csrf_ok():
            return _render_error(400, "Invalid CSRF Token", "INVALID_CSRF", "Missing or invalid CSRF token.")
        user = _current_user()
        assert user is not None

        def _owner(conn: sqlite3.Connection) -> str | None:
            row = conn.execute(
                "SELECT student_id FROM project_requests WHERE request_id = ?",
                (request_id,),
            ).fetchone()
            return row["student_id"] if row else None

        owner_id = run_read(app.config["DB_PATH"], _owner)
        if owner_id is None:
            return _render_error(404, "Not Found", "NOT_FOUND", f"Request {request_id} does not exist.")
        if owner_id != user["actor_id"]:
            return _render_error(403, "Forbidden", "WRONG_OWNER", "You may only resubmit your own requests.")

        summary = request.form.get("evidence_summary", "").strip()
        ev_ref = request.form.get("evidence_ref", "").strip()
        if not summary or not ev_ref:
            return _render_error(
                400,
                "Missing Fields",
                "INVALID_INPUT",
                "Updated evidence summary and reference are required.",
            )

        try:
            res = resubmit_evidence(
                app.config["DB_PATH"],
                request_id=request_id,
                student_id=user["actor_id"],
                evidence_summary=summary,
                evidence_ref=ev_ref,
                mode="revision_bound",
                review_window_seconds=app.config["REVIEW_WINDOW_SECONDS"],
                connection_id=f"http-stu-{user['actor_id']}",
            )
        except ValueError as exc:
            return _render_error(409, "Resubmission Rejected", "INVALID_STATE", str(exc))
        except sqlite3.OperationalError as exc:
            return _handle_lock_error(exc)

        flash(f"Resubmitted revision {res['new_revision_no']} for active review.", "success")
        return redirect(url_for("student_request_detail", request_id=request_id))

    @app.route("/faculty")
    @_require_role("FACULTY")
    def faculty_dashboard() -> Any:
        user = _current_user()
        assert user is not None

        def _q(conn: sqlite3.Connection) -> dict[str, Any]:
            fac = conn.execute(
                "SELECT faculty_id, display_name, research_area, allocated_count, max_capacity, is_accepting FROM faculty WHERE faculty_id = ?",
                (user["actor_id"],),
            ).fetchone()
            hops = conn.execute(
                """
                SELECT fr.attempt_id, fr.request_id, fr.student_id, fr.pref_rank, fr.status, fr.review_deadline,
                       pr.project_title, pr.current_revision_no
                FROM faculty_requests fr
                JOIN project_requests pr ON pr.request_id = fr.request_id
                WHERE fr.faculty_id = ?
                ORDER BY fr.attempt_id DESC
                """,
                (user["actor_id"],),
            ).fetchall()
            return {
                "faculty": dict(fac) if fac else None,
                "hops": [dict(r) for r in hops],
            }

        data = run_read(app.config["DB_PATH"], _q)
        return render_template("faculty.html", **data)

    @app.route("/faculty/attempts/<int:attempt_id>")
    @_require_role("FACULTY")
    def faculty_attempt_detail(attempt_id: int) -> Any:
        user = _current_user()
        assert user is not None

        def _q(conn: sqlite3.Connection) -> dict[str, Any] | None:
            hop = conn.execute(
                "SELECT * FROM faculty_requests WHERE attempt_id = ?",
                (attempt_id,),
            ).fetchone()
            if hop is None:
                return None
            req = conn.execute(
                "SELECT * FROM project_requests WHERE request_id = ?",
                (hop["request_id"],),
            ).fetchone()
            stu = conn.execute(
                "SELECT student_id, full_name, stream, is_eligible FROM students WHERE student_id = ?",
                (hop["student_id"],),
            ).fetchone()
            revs = conn.execute(
                "SELECT * FROM evidence_revisions WHERE request_id = ? ORDER BY revision_no ASC",
                (hop["request_id"],),
            ).fetchall()
            audit = conn.execute(
                "SELECT * FROM audit_diary WHERE request_id = ? ORDER BY log_id ASC",
                (hop["request_id"],),
            ).fetchall()
            return {
                "hop": dict(hop),
                "req": dict(req),
                "student": dict(stu),
                "revisions": [dict(r) for r in revs],
                "audit": [dict(r) for r in audit],
            }

        data = run_read(app.config["DB_PATH"], _q)
        if data is None:
            return _render_error(404, "Not Found", "NOT_FOUND", f"Attempt {attempt_id} does not exist.")
        if data["hop"]["faculty_id"] != user["actor_id"]:
            return _render_error(403, "Forbidden", "WRONG_ASSIGNMENT", "You are not assigned to this review attempt.")
        return render_template("faculty_detail.html", decision_id=str(uuid.uuid4()), **data)

    @app.route("/faculty/attempts/<int:attempt_id>/decide", methods=["POST"])
    @_require_role("FACULTY")
    def faculty_decide(attempt_id: int) -> Any:
        if not _csrf_ok():
            return _render_error(400, "Invalid CSRF Token", "INVALID_CSRF", "Missing or invalid CSRF token.")
        user = _current_user()
        assert user is not None

        def _assignee(conn: sqlite3.Connection) -> str | None:
            row = conn.execute(
                "SELECT faculty_id FROM faculty_requests WHERE attempt_id = ?",
                (attempt_id,),
            ).fetchone()
            return row["faculty_id"] if row else None

        assigned_faculty_id = run_read(app.config["DB_PATH"], _assignee)
        if assigned_faculty_id is None:
            return _render_error(404, "Not Found", "NOT_FOUND", f"Attempt {attempt_id} does not exist.")
        # Never trust faculty_id or role supplied in form parameters; check session identity only.
        if assigned_faculty_id != user["actor_id"]:
            return _render_error(403, "Forbidden", "WRONG_ASSIGNMENT", "You are not assigned to this review attempt.")

        action = request.form.get("action", "").strip().lower()
        if action not in ("accept", "return", "reject"):
            return _render_error(400, "Invalid Action", "INVALID_ACTION", "Action must be accept, return, or reject.")

        expected_rev_raw = request.form.get("expected_revision_no", "").strip()
        try:
            expected_rev = int(expected_rev_raw)
        except ValueError:
            return _render_error(400, "Invalid Revision", "INVALID_REVISION", "expected_revision_no must be an integer.")

        decision_id = request.form.get("decision_id", "").strip()
        if not decision_id:
            return _render_error(400, "Missing Decision ID", "MISSING_DECISION_ID", "decision_id is required for idempotent decisions.")

        reason = request.form.get("reason", "").strip()
        if action == "return" and not reason:
            return _render_error(400, "Missing Reason", "MISSING_REASON", "A reason is required when returning a request.")

        conn_id = f"http-fac-{user['actor_id']}"
        try:
            if action == "accept":
                res = accept_request(
                    app.config["DB_PATH"],
                    attempt_id=attempt_id,
                    faculty_id=user["actor_id"],
                    target_revision_no=expected_rev,
                    mode="revision_bound",
                    reason=reason or "Approved by faculty reviewer",
                    decision_id=decision_id,
                    connection_id=conn_id,
                )
                ok = bool(res.get("accepted"))
            elif action == "return":
                res = return_request(
                    app.config["DB_PATH"],
                    attempt_id=attempt_id,
                    faculty_id=user["actor_id"],
                    reason=reason,
                    expected_revision_no=expected_rev,
                    decision_id=decision_id,
                    mode="revision_bound",
                    connection_id=conn_id,
                )
                ok = bool(res.get("returned"))
            else:
                res = reject_request(
                    app.config["DB_PATH"],
                    attempt_id=attempt_id,
                    faculty_id=user["actor_id"],
                    reason=reason or "Declined by faculty",
                    expected_revision_no=expected_rev,
                    decision_id=decision_id,
                    mode="revision_bound",
                    connection_id=conn_id,
                )
                ok = bool(res.get("rejected"))
        except ValueError as exc:
            return _render_error(409, "Decision Rejected", "INVALID_STATE", str(exc))
        except sqlite3.OperationalError as exc:
            return _handle_lock_error(exc)

        if res.get("duplicate"):
            return _render_error(
                409,
                "Duplicate Decision Ignored",
                "DUPLICATE_IGNORED",
                f"Decision {decision_id} was already processed (original outcome: {res.get('original_outcome')}).",
            )
        if not ok:
            outcome = str(res.get("outcome", "REJECTED"))
            status_code = 403 if outcome == "REJECTED_WRONG_ACTOR" else 409
            return _render_error(
                status_code,
                "Decision Rejected by Workflow Guard",
                outcome,
                str(res.get("reason", outcome)),
            )

        flash(f"Decision recorded: {res.get('outcome')}.", "success")
        return redirect(url_for("faculty_attempt_detail", attempt_id=attempt_id))

    return app


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Local synthetic Flask prototype for W01")
    parser.add_argument("--reset-demo", action="store_true", help="Reset data/web_demo.db to fresh synthetic records")
    parser.add_argument("--port", type=int, default=5000)
    args = parser.parse_args()

    demo_db = PROJECT_ROOT / "data" / "web_demo.db"
    if args.reset_demo or not demo_db.exists():
        seed_demo_db(demo_db, reset=True)
    app = create_app(db_path=demo_db, testing=False)
    app.run(host="127.0.0.1", port=args.port, debug=False)