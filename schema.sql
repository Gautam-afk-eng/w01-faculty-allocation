PRAGMA foreign_keys = ON;

-- 1. Fictional student registration
CREATE TABLE IF NOT EXISTS students (
    student_id   TEXT PRIMARY KEY,
    student_code TEXT NOT NULL UNIQUE,
    full_name    TEXT NOT NULL,
    stream       TEXT NOT NULL,
    is_eligible  INTEGER NOT NULL CHECK (is_eligible IN (0, 1)),
    created_at   TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

-- 2. Synthetic faculty profiles and intake capacities
CREATE TABLE IF NOT EXISTS faculty (
    faculty_id      TEXT PRIMARY KEY,
    faculty_code    TEXT NOT NULL UNIQUE,
    display_name    TEXT NOT NULL,
    research_area   TEXT NOT NULL,
    max_capacity    INTEGER NOT NULL CHECK (max_capacity >= 0),
    allocated_count INTEGER NOT NULL DEFAULT 0,
    is_accepting    INTEGER NOT NULL DEFAULT 1 CHECK (is_accepting IN (0, 1)),
    created_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    CHECK (allocated_count >= 0 AND allocated_count <= max_capacity)
);

-- 3. Student ranked faculty preferences
CREATE TABLE IF NOT EXISTS ranked_preferences (
    pref_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    student_id  TEXT NOT NULL,
    faculty_id  TEXT NOT NULL,
    rank_order  INTEGER NOT NULL CHECK (rank_order >= 1),
    is_active   INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    UNIQUE (student_id, rank_order),
    UNIQUE (student_id, faculty_id),
    FOREIGN KEY (student_id) REFERENCES students(student_id),
    FOREIGN KEY (faculty_id) REFERENCES faculty(faculty_id)
);

-- 4. Overall student project request (tracks current evidence revision number)
CREATE TABLE IF NOT EXISTS project_requests (
    request_id          TEXT PRIMARY KEY,
    student_id          TEXT NOT NULL UNIQUE,
    project_title       TEXT NOT NULL,
    scenario_tag        TEXT NOT NULL,
    request_status      TEXT NOT NULL CHECK (
        request_status IN (
            'DRAFT',
            'SUBMITTED',
            'ACTIVE_REVIEW',
            'RETURNED',
            'RESUBMITTED',
            'ALLOCATED',
            'EXHAUSTED',
            'COORDINATOR_REVIEW',
            'UNRESOLVED',
            'WITHDRAWN'
        )
    ),
    current_revision_no INTEGER NOT NULL DEFAULT 1 CHECK (current_revision_no >= 1),
    created_at          TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    updated_at          TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    FOREIGN KEY (student_id) REFERENCES students(student_id)
);

-- 5. Append-only evidence revisions (resubmissions insert revision_no + 1)
CREATE TABLE IF NOT EXISTS evidence_revisions (
    revision_id   INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id    TEXT NOT NULL,
    revision_no   INTEGER NOT NULL CHECK (revision_no >= 1),
    summary_text  TEXT NOT NULL,
    evidence_ref  TEXT NOT NULL,
    submitted_by  TEXT NOT NULL,
    submitted_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    UNIQUE (request_id, revision_no),
    FOREIGN KEY (request_id) REFERENCES project_requests(request_id)
);

-- 6. Sequential per-faculty request hops (tracks active review & prior attempts)
CREATE TABLE IF NOT EXISTS faculty_requests (
    attempt_id             INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id             TEXT NOT NULL,
    student_id             TEXT NOT NULL,
    faculty_id             TEXT NOT NULL,
    pref_rank              INTEGER NOT NULL CHECK (pref_rank >= 1),
    opened_at_revision_no  INTEGER NOT NULL CHECK (opened_at_revision_no >= 1),
    status                 TEXT NOT NULL CHECK (
        status IN (
            'ACTIVE_REVIEW',
            'RETURNED',
            'RESUBMITTED',
            'ACCEPTED',
            'REJECTED',
            'TIMED_OUT',
            'REASSIGNED',
            'CANCELLED'
        )
    ),
    review_deadline        TEXT,
    activated_at           TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    decided_at             TEXT,
    decision_actor         TEXT,
    decision_reason        TEXT,
    FOREIGN KEY (request_id) REFERENCES project_requests(request_id),
    FOREIGN KEY (student_id) REFERENCES students(student_id),
    FOREIGN KEY (faculty_id) REFERENCES faculty(faculty_id)
);

-- DB-level Invariant (i): At most ONE active faculty request per student
CREATE UNIQUE INDEX IF NOT EXISTS idx_one_active_faculty_request
ON faculty_requests (student_id)
WHERE status IN ('ACTIVE_REVIEW', 'RETURNED', 'RESUBMITTED');

-- 7. Final allocations (at most one finalized mentor per student/request)
CREATE TABLE IF NOT EXISTS allocations (
    allocation_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id        TEXT NOT NULL UNIQUE,
    student_id        TEXT NOT NULL UNIQUE,
    faculty_id        TEXT NOT NULL,
    attempt_id        INTEGER,
    revision_no       INTEGER NOT NULL CHECK (revision_no >= 1),
    mode              TEXT NOT NULL CHECK (mode IN ('baseline', 'revision_bound')),
    allocation_source TEXT NOT NULL CHECK (allocation_source IN ('FACULTY_ACCEPT', 'COORDINATOR_OVERRIDE')),
    allocated_by      TEXT NOT NULL,
    allocated_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    FOREIGN KEY (request_id) REFERENCES project_requests(request_id),
    FOREIGN KEY (student_id) REFERENCES students(student_id),
    FOREIGN KEY (faculty_id) REFERENCES faculty(faculty_id),
    FOREIGN KEY (attempt_id) REFERENCES faculty_requests(attempt_id)
);

-- 8. Append-only cumulative audit diary (request / revision / actor / outcome log)
CREATE TABLE IF NOT EXISTS audit_diary (
    log_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id    TEXT NOT NULL,
    attempt_id    INTEGER,
    revision_no   INTEGER,
    actor         TEXT NOT NULL,
    actor_role    TEXT NOT NULL CHECK (actor_role IN ('STUDENT', 'FACULTY', 'COORDINATOR', 'SYSTEM')),
    event_type    TEXT NOT NULL,
    from_state    TEXT,
    to_state      TEXT,
    outcome       TEXT NOT NULL,
    reason        TEXT NOT NULL,
    mode          TEXT NOT NULL CHECK (mode IN ('baseline', 'revision_bound', 'system')),
    connection_id TEXT,
    created_at    TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    FOREIGN KEY (request_id) REFERENCES project_requests(request_id),
    FOREIGN KEY (attempt_id) REFERENCES faculty_requests(attempt_id)
);

-- Protect immutable evidence history and cumulative diary from overwrite/deletion
CREATE TRIGGER IF NOT EXISTS trg_evidence_no_update
BEFORE UPDATE ON evidence_revisions
BEGIN
    SELECT RAISE(ABORT, 'evidence_revisions is append-only');
END;

CREATE TRIGGER IF NOT EXISTS trg_evidence_no_delete
BEFORE DELETE ON evidence_revisions
BEGIN
    SELECT RAISE(ABORT, 'evidence_revisions is append-only');
END;

CREATE TRIGGER IF NOT EXISTS trg_diary_no_update
BEFORE UPDATE ON audit_diary
BEGIN
    SELECT RAISE(ABORT, 'audit_diary is append-only');
END;

CREATE TRIGGER IF NOT EXISTS trg_diary_no_delete
BEFORE DELETE ON audit_diary
BEGIN
    SELECT RAISE(ABORT, 'audit_diary is append-only');
END;
-- 9. Append-only idempotency log for faculty/coordinator/system decisions
CREATE TABLE IF NOT EXISTS processed_decisions (
    decision_id        TEXT PRIMARY KEY,
    request_id         TEXT NOT NULL,
    attempt_id         INTEGER,
    target_revision_no INTEGER,
    decision_type      TEXT NOT NULL,
    actor              TEXT NOT NULL,
    actor_role         TEXT NOT NULL CHECK (actor_role IN ('STUDENT', 'FACULTY', 'COORDINATOR', 'SYSTEM')),
    outcome            TEXT NOT NULL,
    response_json      TEXT NOT NULL,
    created_at         TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    FOREIGN KEY (request_id) REFERENCES project_requests(request_id),
    FOREIGN KEY (attempt_id) REFERENCES faculty_requests(attempt_id)
);

CREATE TRIGGER IF NOT EXISTS trg_decisions_no_update
BEFORE UPDATE ON processed_decisions
BEGIN
    SELECT RAISE(ABORT, 'processed_decisions is append-only');
END;

CREATE TRIGGER IF NOT EXISTS trg_decisions_no_delete
BEFORE DELETE ON processed_decisions
BEGIN
    SELECT RAISE(ABORT, 'processed_decisions is append-only');
END;