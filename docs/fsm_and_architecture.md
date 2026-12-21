# W01: Architecture, Finite State Machine, Transaction Policy & Revised Metrics

**Project:** W01 — Student Project Requests and Faculty Allocation  
**Student:** Gautam Prasad Vattikuti (`24WU0102175`)  
**Mentor:** Dr C. Rajesh Babu  
**Data Policy:** Synthetic data only (`SYNTHETIC_DEMO_ONLY_NO_REAL_CAMPUS_DATA`); no live campus systems.

---

## 1. System Architecture & Scope Boundaries

```mermaid
flowchart LR
    subgraph Actors["Actors (Synthetic Test Harness / Replay Workers)"]
        STU["Student"]
        FAC["Faculty Reviewer"]
        COORD["Coordinator"]
        SYS["System Timer / Replay Runner"]
    end

    subgraph App["Python Core Engine (workflow.py + db.py)"]
        ROUTER["Sequential Router\n(1 Active Request / Student)"]
        GUARD["Atomic Acceptance Gate\n• Eligibility\n• Capacity\n• Revision Check (revision_bound only)"]
        RETRY["Transaction Manager\nBEGIN IMMEDIATE + WAL\nbusy_timeout + Bounded Retry"]
    end

    subgraph DB["SQLite Database (schema.sql)"]
        T_CORE["students / faculty\nranked_preferences"]
        T_REQ["project_requests\nevidence_revisions (append-only)\nfaculty_requests (partial unique index)"]
        T_OUT["allocations\naudit_diary (append-only)"]
    end

    STU --> ROUTER
    FAC --> GUARD
    COORD --> GUARD
    SYS --> ROUTER
    ROUTER --> RETRY
    GUARD --> RETRY
    RETRY --> T_CORE
    RETRY --> T_REQ
    RETRY --> T_OUT
```

**In scope:** Synthetic student/faculty records, 3 faculty profiles with finite capacities, ranked preferences, single-active-request sequential routing, accept/return/resubmit, review timeout, exhausted preferences, reassignment, coordinator override, separate-connection concurrency replay, and append-only audit diary export.  
**Out of scope:** Full university administration/grading, campus SSO or live APIs, employer portals, real student/faculty personal data, and campus-wide deployment.

---

## 2. Finite State Machine (FSM)

The database tracks status at two linked levels matching `schema.sql`:
* **Overall Request State (`project_requests.request_status`):** `DRAFT`, `SUBMITTED`, `ACTIVE_REVIEW`, `RETURNED`, `RESUBMITTED`, `ALLOCATED`, `EXHAUSTED`, `COORDINATOR_REVIEW`, `UNRESOLVED`, `WITHDRAWN`.
* **Per-Faculty Hop State (`faculty_requests.status`):** `ACTIVE_REVIEW`, `RETURNED`, `RESUBMITTED`, `ACCEPTED`, `REJECTED`, `TIMED_OUT`, `REASSIGNED`, `CANCELLED`.

A SQLite partial unique index (`idx_one_active_faculty_request`) enforces **at most one row per student** in `('ACTIVE_REVIEW', 'RETURNED', 'RESUBMITTED')` inside `faculty_requests`.

```mermaid
stateDiagram-v2
    [*] --> DRAFT
    DRAFT --> SUBMITTED : student_submit (rev=1)
    SUBMITTED --> ACTIVE_REVIEW : activate_next_preference
    SUBMITTED --> EXHAUSTED : no_eligible_open_preference

    ACTIVE_REVIEW --> ALLOCATED : faculty_accept (atomic gate passes)
    ACTIVE_REVIEW --> RETURNED : faculty_return (feedback logged)
    ACTIVE_REVIEW --> ACTIVE_REVIEW : faculty_reject -> next pref available
    ACTIVE_REVIEW --> ACTIVE_REVIEW : review_timeout -> next pref available
    ACTIVE_REVIEW --> ACTIVE_REVIEW : coordinator_reassign -> new faculty hop
    ACTIVE_REVIEW --> EXHAUSTED : reject or timeout (no prefs left)

    RETURNED --> RESUBMITTED : student_resubmit (rev = rev + 1)
    RESUBMITTED --> ACTIVE_REVIEW : re_activate_same_faculty
    RETURNED --> ACTIVE_REVIEW : coordinator_reassign -> new faculty hop

    EXHAUSTED --> COORDINATOR_REVIEW : escalate_to_coordinator
    COORDINATOR_REVIEW --> ALLOCATED : coordinator_override (capacity checked)
    COORDINATOR_REVIEW --> ACTIVE_REVIEW : coordinator_reassign (manual hop)
    COORDINATOR_REVIEW --> UNRESOLVED : close_unresolved (no capacity / exception)

    DRAFT --> WITHDRAWN : student_withdraw
    SUBMITTED --> WITHDRAWN : student_withdraw
    RETURNED --> WITHDRAWN : student_withdraw

    ALLOCATED --> [*]
    UNRESOLVED --> [*]
    WITHDRAWN --> [*]
```

---

## 3. Exact Transition Table (All Required Edge Cases)

All state updates execute inside a single `BEGIN IMMEDIATE` transaction and append an entry to `audit_diary` (`request_id`, `attempt_id`, `revision_no`, `actor`, `actor_role`, `event_type`, `from_state`, `to_state`, `outcome`, `reason`, `mode`, `connection_id`).

| Transition / Event | Actor | Pre-State (`request` / `hop`) | Guard Conditions | Atomic DB Effects & Revision Rule | Post-State (`request` / `hop`) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Submit request** | `STUDENT` | `DRAFT` / none | Student exists; >= 1 ranked pref; initial evidence attached. | Insert `evidence_revisions (rev=1)`; set `current_revision_no = 1`; activate first accepting preference with capacity if eligible. | `SUBMITTED` -> `ACTIVE_REVIEW` / `ACTIVE_REVIEW` (or `EXHAUSTED`) |
| **Faculty accept** | `FACULTY` | `ACTIVE_REVIEW` or `RESUBMITTED` / same | `student.is_eligible = 1`; `faculty.is_accepting = 1`; `allocated_count < max_capacity`; hop belongs to actor. **`revision_bound` only:** `target_revision_no == project_requests.current_revision_no`. | Insert `allocations` (recording `target_revision_no`); increment `faculty.allocated_count += 1`; close hop. If `revision_bound` mismatch: **reject**, rollback, and log `STALE_DECISION_REJECTED`. | `ALLOCATED` / `ACCEPTED` (or unchanged on reject) |
| **Return for revision** | `FACULTY` | `ACTIVE_REVIEW` / `ACTIVE_REVIEW` | Hop is active and owned by actor; reason non-empty. | Mark hop `RETURNED`, request `RETURNED`. Keeps partial unique index locked so no second request can open. | `RETURNED` / `RETURNED` |
| **Resubmit evidence** | `STUDENT` | `RETURNED` / `RETURNED` | Student owns request; new evidence summary/ref provided. | Insert `evidence_revisions` with `revision_no = current_revision_no + 1`; update `project_requests.current_revision_no`; transition hop `RETURNED -> RESUBMITTED -> ACTIVE_REVIEW` (logging both steps). `opened_at_revision_no` stays unchanged so older approvals carry a lower revision and fail the revision-bound check. | `ACTIVE_REVIEW` / `ACTIVE_REVIEW` (at `rev + 1`) |
| **Faculty reject** | `FACULTY` | `ACTIVE_REVIEW` / `ACTIVE_REVIEW` | Hop active & owned by actor. | Mark hop `REJECTED`. Router searches next untried ranked preference where `faculty.is_accepting = 1` and `allocated_count < max_capacity`. | `ACTIVE_REVIEW` / new `ACTIVE_REVIEW` hop, OR `EXHAUSTED` / `REJECTED` |
| **Review timeout** | `SYSTEM` | `ACTIVE_REVIEW` / `ACTIVE_REVIEW` | Current UTC time >= `faculty_requests.review_deadline` (or replay trigger). | Mark current hop `TIMED_OUT` with reason. Atomically call sequential router to activate next untried actionable preference. | `ACTIVE_REVIEW` / new `ACTIVE_REVIEW` hop, OR `EXHAUSTED` / `TIMED_OUT` |
| **Exhausted preferences** | `SYSTEM` | `ACTIVE_REVIEW` or `SUBMITTED` / closed | All ranked preferences tried or unavailable (`is_accepting = 0` or `allocated_count >= max_capacity`). | Mark request `EXHAUSTED`, then escalate automatically to `COORDINATOR_REVIEW` with an audit log noting whether cause was faculty rejection/timeout vs. zero remaining capacity. | `COORDINATOR_REVIEW` / none active |
| **Reassignment** | `COORDINATOR` | `ACTIVE_REVIEW`, `RETURNED`, `EXHAUSTED`, or `COORDINATOR_REVIEW` | Target faculty exists, `is_accepting = 1`, `allocated_count < max_capacity`; reason non-empty. | If an open hop exists, mark it `REASSIGNED` (releasing the partial unique index). Open a new hop for target faculty with `opened_at_revision_no = current_revision_no` and `status = 'ACTIVE_REVIEW'`. | `ACTIVE_REVIEW` / new `ACTIVE_REVIEW` hop |
| **Coordinator override** | `COORDINATOR` | `COORDINATOR_REVIEW`, `EXHAUSTED`, `ACTIVE_REVIEW`, or `RETURNED` | `student.is_eligible = 1`; target `faculty.is_accepting = 1`; **`allocated_count < max_capacity`** (override **never** breaches capacity invariant); reason non-empty. | If an open hop exists, mark it `CANCELLED`. Insert `allocations` with `allocation_source = 'COORDINATOR_OVERRIDE'` and `revision_no = current_revision_no`; increment `faculty.allocated_count += 1`. Reject cleanly if target faculty is full. | `ALLOCATED` / `CANCELLED` (prior hop, if any) |
| **Close unresolved** | `COORDINATOR` | `COORDINATOR_REVIEW` / none active | No viable faculty capacity or student ineligible / exception closed. | Mark request `UNRESOLVED`, recording explicit root cause (`CAPACITY_EXHAUSTED`, `INELIGIBLE_STUDENT`, or `POLICY_CLOSURE`). | `UNRESOLVED` / none active |
| **Withdraw** | `STUDENT` | `DRAFT`, `SUBMITTED`, or `RETURNED` | Not yet `ALLOCATED`. | Cancel open hop (if any) as `CANCELLED`; set request `WITHDRAWN`. | `WITHDRAWN` / `CANCELLED` |

---

## 4. Mapping Formal Invariants to Enforcement

| Invariant | Enforcement Layer |
| :--- | :--- |
| **(i)** At most one active faculty request per student | DB partial unique index `idx_one_active_faculty_request` + router check. |
| **(ii)** Acceptance applies only to current request/evidence revision | App gate in `revision_bound` mode (`target_revision_no == current_revision_no`); deliberately bypassed in `baseline` mode for experimental comparison. |
| **(iii)** Eligibility, capacity, and revision rechecked atomically | Single `BEGIN IMMEDIATE` transaction wrapping reads, guards, updates, and `audit_diary` insert. |
| **(iv)** Faculty allocations never exceed `max_capacity` | App capacity guard **plus** DB constraint `CHECK (allocated_count >= 0 AND allocated_count <= max_capacity)` and `UNIQUE (request_id)` / `UNIQUE (student_id)` in `allocations`. |
| **(v)** Return/resubmit invalidates earlier-revision decisions | Monotonic `revision_no` (`evidence_revisions` append-only trigger) + stale check in `revision_bound` mode. |
| **(vi)** Complete history and attribution preserved | SQLite triggers `trg_evidence_no_update`, `trg_evidence_no_delete`, `trg_diary_no_update`, `trg_diary_no_delete`. |

---

## 5. Transaction, Concurrency & Retry Behaviour

Every concurrency worker opens its **own independent SQLite connection** (never sharing one connection object across threads or processes):

```python
conn = sqlite3.connect(db_path, timeout=5.0, isolation_level=None)
conn.execute("PRAGMA foreign_keys = ON;")
conn.execute("PRAGMA busy_timeout = 5000;")
```

* **Journal Mode:** `PRAGMA journal_mode = WAL;` is enabled once during database initialization so readers do not block writers and writers do not block readers while serializing at most one active writer at a time.
* **Why `isolation_level=None` + `BEGIN IMMEDIATE`:** Default `DEFERRED` transactions start as read-only and fail immediately with `SQLITE_BUSY` (ignoring `busy_timeout`) if another writer holds the lock during an in-flight upgrade to a write. Explicit `BEGIN IMMEDIATE` acquires the write reservation at transaction start and waits up to `busy_timeout = 5000 ms`.
* **Retry Policy (Transient Lock Contention Only):**
  * Retry only on `sqlite3.OperationalError` containing `"locked"` or `"busy"` (corresponding to `SQLITE_BUSY` across separate connections).
  * Maximum `5` retries with exponential backoff + random jitter: `delay = min(0.5, 0.02 * (2 ** attempt) + random.uniform(0.0, 0.02))`.
  * Each retry executes `ROLLBACK` (if still open) and restarts cleanly from `BEGIN IMMEDIATE`, re-reading fresh state from disk so stale pre-retry reads are never reused.
* **Fail-Closed Non-Retry Errors:**
  * Constraint failures (`sqlite3.IntegrityError`), capacity rejections, eligibility failures, and stale-revision rejections are **never** retried. They roll back immediately and log the rejected attempt in `audit_diary`.
  * If all 5 retries fail due to persistent lock contention, the transaction aborts without partial writes and returns `LOCK_TIMEOUT`.

---

## 6. Revised Evaluation Metric: Capacity-Adjusted Valid Allocation Coverage

Per mentor feedback, raw seat shortages must not be scored as software failures. Evaluation therefore reports **three complementary allocation metrics**:

1. **Capacity-Adjusted Valid Allocation Coverage (Primary Coverage Metric):**
   $$\text{Valid Allocation Coverage} = \frac{N_{\text{valid\_alloc}}}{N_{\text{feasible\_cap}}} \times 100\%$$
   * $N_{\text{valid\_alloc}}$: Eligible student requests that received a finalized allocation obeying capacity limits **and** matching the current revision (`allocations.revision_no == project_requests.current_revision_no`).
   * $N_{\text{feasible\_cap}}$: Maximum number of eligible students assignable given the dataset's faculty capacities and ranked-preference graph (computed via bipartite maximum matching where each faculty node $f$ has capacity `max_capacity`). If $N_{\text{feasible\_cap}} = 0$, report `N/A`.
2. **Unadjusted Eligible Allocation Rate (Reference Only):**
   $$\text{Eligible Allocation Rate} = \frac{N_{\text{valid\_alloc}}}{|E_{\text{with pref}}|} \times 100\%$$
3. **Unresolved Breakdown:** Split unresolved requests explicitly into:
   * `CAPACITY_EXHAUSTED` (seat shortage — **not** a software failure),
   * `STALE_OR_GUARD_BLOCKED` (rejected by protocol/state rules), and
   * `INELIGIBLE_STUDENT` (`is_eligible = 0`).

**Other Tracked Metrics (Unchanged):**
* **Over-capacity allocations:** Count where `allocated_count > max_capacity` (Target: `0`).
* **Stale decisions accepted:** Count where `allocations.revision_no < project_requests.current_revision_no` (Target: `0` in `revision_bound` mode).
* **Decision latency:** Elapsed time from hop `activated_at` to `decided_at` (median and min–max range).
* **Diary traceability:** Percentage of state changes recording `request_id`, `revision_no`, `actor`, `created_at`, `outcome`, and `reason` (Target: `100%`).
* ## Authoritative Deadline Policy (Added Post-Review)

Expiry takes effect **at** `review_deadline` (`now_utc >= review_deadline`), not only when the timeout handler happens to commit.

* **`accept_request` (`revision_bound` mode):** Checks `now_utc >= review_deadline` inside the `BEGIN IMMEDIATE` transaction before modifying state. If expired, it rejects with `REJECTED_DEADLINE_EXPIRED` even if `timeout_request` has not yet run.
* **`timeout_request` (normal path, `force=False`):** Refuses to expire before `review_deadline` (`NOT_EXPIRED`), and transitions `ACTIVE_REVIEW` → `TIMED_OUT` at or after `review_deadline`, advancing sequentially to the next actionable preference.
* **Revision binding on timeout:** `timeout_request` checks `expected_revision_no` against `current_revision_no` so a stale timeout referencing an earlier revision cannot close a resubmitted review.
* **Approval vs. timeout race:** Because both `accept_request` and `timeout_request` acquire `BEGIN IMMEDIATE` write locks on SQLite, they serialize cleanly—either approval commits first (and timeout returns `IGNORED_NOT_ACTIVE`), or timeout commits first (and approval rejects with `REJECTED_INVALID_STATE` / `REJECTED_DEADLINE_EXPIRED`).
* * **Authoritative clock read timing:** The authoritative UTC instant (`YYYY-MM-DDTHH:MM:SS.mmmZ`, parsed as a timezone-aware UTC `datetime`) is obtained **after** the `BEGIN IMMEDIATE` write lock is acquired, so a transaction that waits on the lock cannot commit against an outdated pre-wait timestamp.
* * **Test clock separation:** The optional `now_utc` parameter on `accept_request`, `return_request`, `reject_request`, and `timeout_request` is reserved strictly for deterministic regression tests and is kept separate from ordinary application input (which omits `now_utc` and uses `utc_now()`).