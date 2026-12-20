# Cumulative Project Diary — W01: Student Project Requests and Faculty Allocation

**Student:** Gautam Prasad Vattikuti (`24WU0102175`)  
**Cohort:** III B.Tech · AIML · Panthers (X-Gen Lab, Woxsen University)  
**Faculty Mentor:** Dr C. Rajesh Babu  
**Claim Receipt ID:** `WX-44ba9ae3-182e-4b44-b8b9-cc14ce0518ee` (confirmed `2026-12-12T07:22:48.837Z`)  
**Diary Rule:** Append-only cumulative record. Earlier entries, evidence, and mentor feedback are retained without overwriting.  
**Checkpoints:** 23 December 2026 · 6 January 2027 · 20 January 2027 · 3 February 2027

---

## Entry 1 — 12–13 December 2026: Topic Confirmation, Week 1 Plan & Mentor Feedback

**Work Completed**
* Confirmed selection of project **W01: Student project requests and faculty allocation** (receipt `WX-44ba9ae3-182e-4b44-b8b9-cc14ce0518ee`).
* Prepared and submitted the Week 1 Project Briefing and Individual Work Plan (`24WU0102175_Week1_ProjectPlan.pdf`) via Outlook email because Microsoft Teams had upload issues.

**Mentor Feedback (Dr C. Rajesh Babu, 13 December 2026)**
* Receipt matched the allocation journal; revision-bound comparison, invariants, and synthetic replay histories approved as a clear starting point.
* Requested refinements:
  1. Specify exact transitions for return/resubmit, review timeout, exhausted preferences, reassignment, and coordinator override.
  2. Define valid-allocation coverage relative to available faculty capacity so seat shortages are not scored as software failures.
  3. State transaction/retry behavior and run contention across separate database connections.
  4. Condense the 4-page working plan to 2–3 pages without losing evaluation details.
  5. Start with 3 synthetic faculty profiles and capacities, schema, state machine, one-active-request routing, transactional baseline, and automated replay logs.

**Action Taken (13 December 2026)**
* Replied by Outlook email acknowledging the feedback and stating the first implementation task (3 synthetic faculty profiles, SQLite schema, and FSM transition specification before implementing routing and baseline).

---

## Entry 2 — 20 December 2026: Week 2 Repository, FSM Specification, Core Engine & Initial Replay

**Work Completed**
* Set up local Git repository `C:\w01-faculty-allocation` using Python 3.13 standard library (`sqlite3`, `json`, `csv`, `multiprocessing`) with zero external dependencies and synthetic-only data.
* Created `data/seed_data.json` with 3 fictional faculty profiles (`F01` cap 1, `F02` cap 2, `F03` cap 1; total capacity 4) and 8 synthetic student scenarios covering racing, return/resubmit, timeout, exhaustion, reassignment/override, and ineligibility.
* Created normalized `schema.sql` with partial unique index `idx_one_active_faculty_request` (at most one active hop per student), faculty capacity `CHECK` constraint, and append-only triggers on `evidence_revisions` and `audit_diary`.
* Documented scope, Mermaid architecture & FSM diagrams, full transition guard table, WAL/`BEGIN IMMEDIATE` retry rules, and capacity-adjusted coverage metric (`valid_allocations / feasible_capacity_limit` via bipartite maximum matching) in `docs/fsm_and_architecture.md`.
* Implemented `db.py` (independent connections, `BEGIN IMMEDIATE`, `busy_timeout = 5000 ms`, bounded backoff retries strictly on transient lock/busy errors) and `workflow.py` (baseline vs. `revision_bound` toggle, sequential routing, all FSM transitions, diary logging).
* Built and executed `scripts/replay.py`, spawning two separate OS processes with independent SQLite connections for the `F01` last-slot race.
* Condensed the Week 1 working plan to 2–3 pages (`24WU0102175_Week1_WorkingPlan_v2.pdf`) incorporating all 13 December mentor refinements ahead of the 23 December review.

**Repository & Submission Evidence (20 December 2026)**
* **GitHub Repository (Public):** https://github.com/Gautam-afk-eng/w01-faculty-allocation
* **Branch & Initial Week 2 Commit:** `main` — commit `bbf016e`
* **Email Submission:** Sent to Dr C. Rajesh Babu via Outlook on Sunday, 20 December 2026 (afternoon IST) with repository link and `24WU0102175_W01_Week2.zip` attached (due to Teams outage).

**Verified Replay Evidence (`python scripts\replay.py`, 20 December 2026)**
* `baseline`: `alloc=4`, `valid=3/4 (75.0%)`, `over_cap=0`, `stale=1`, `diary=51 (100.0%)`, `stale_rejected=False`, `race_one_winner=True`.
* `revision_bound`: `alloc=4`, `valid=4/4 (100.0%)`, `over_cap=0`, `stale=0`, `diary=52 (100.0%)`, `stale_rejected=True`, `race_one_winner=True`.
* Saved outputs: `results/replay_summary.json`, `results/initial_test_results.md`, `results/audit_diary_baseline.csv`, `results/audit_diary_revision_bound.csv`.

**Known Failures / Open Items for Week 3**
1. `baseline` accepts `R03` at stale `rev=1` after `rev=2` resubmission (expected by design for comparison).
2. Current dataset is the 8-scenario starter set; full 150-history split (30 dev / 120 held-out test) is scheduled for Week 3–4.
3. Timeout demo currently uses `force=True` rather than a live/scheduled deadline sweep.
4. Multi-writer contention beyond 2 processes (to exercise `LOCK_TIMEOUT` retry exhaustion) is not yet run.
5. No web UI layer yet (headless engine validated first; Flask frontend planned for 21–27 December).

**Mentor Feedback — 23 December 2026 Review**
* *(Pending formal review.)*

**Action Taken After 23 December 2026 Review**
* *(To be added following feedback.)*
* ---

## Entry 3 — 20 December 2026: Post-Review Corrections (1–5) & Regression Suite

**Context:** Implemented all five technical corrections requested by Dr. C. Rajesh Babu following review of commit `3e5a082` (verified on Python 3.12.14 / SQLite 3.53.1) before expanding the Flask web interface. The 8-scenario replay remains labelled as an initial demonstration and its Week 2 outputs remain preserved.

| Mentor Comment | Change Made | Test / File Evidence | Result |
| :--- | :--- | :--- | :--- |
| **1. Revision binding & duplicates** | Added append-only `processed_decisions` table + triggers in `schema.sql`. Added `_check_duplicate_decision`, `_record_decision`, `expected_revision_no`, and `decision_id` to `accept_request`, `return_request`, `reject_request`, `timeout_request`, `coordinator_reassign`, `coordinator_override`, and `close_unresolved` in `workflow.py`. | `scripts/run_regression.py` (`C1_stale_return_rejected`, `C1_stale_reject_rejected`, `C1_stale_coordinator_decisions_rejected`, `C1_duplicate_decision_id_ignored`, `C1_baseline_stale_accept_comparison`) | **PASS** — Stale return/reject/coordinator calls rejected; duplicate `decision_id` returns `DUPLICATE_IGNORED` with 1 allocation; `baseline` stale accept isolated as expected diff. |
| **2. Authoritative deadline policy** | Enforced deadline check inside `accept_request` (`now_str >= review_deadline` rejected in `revision_bound`) and bound `timeout_request` to `expected_revision_no` using normal `force=False` path. | `C2_deadline_authoritative_boundary`, `C2_stale_timeout_after_resubmit_rejected` | **PASS** — Accept blocked at/after deadline; normal timeout advances at deadline to `F02`; stale timeout after resubmission rejected. |
| **3. Coverage denominator for overrides** | Split preference-based valid allocations (bipartite maximum matching denominator over active preference graph) from `COORDINATOR_OVERRIDE` allocations without capping percentages. | `C3_override_coverage_separated` | **PASS** — 2 overrides outside prefs reported separately while preference coverage remains `0/1 (0.0%)`. |
| **4. Field vs. history completeness & counters** | Separated field completeness from expected-event sequence matching / state reconstruction, and added SQL reconciliation of `faculty.allocated_count` against `COUNT(*)` in `allocations`. | `C4_field_vs_history_and_counter_reconciliation` | **PASS** — Partial 1-row slice scored 100% field completeness while failing sequence match; counter tamper (`F02=0`) detected. |
| **5. Explicit regression suite** | Added `scripts/run_regression.py` saving input, expected outcome, observed outcome, and DB state to `results/regression/`. Exits non-zero on any unexpected `revision_bound` failure. | `results/regression/regression_results.json`, `results/regression/regression_report.md` | **PASS** — `9/9 passed`; exit code `0`. |

**Verification Commands Run (20 December 2026)**
* `python scripts\run_regression.py` → `=== REGRESSION COMPLETE: 9/9 passed ===`
* `python scripts\replay.py` → `baseline`: `alloc=4, valid=3/4 (75.0%), stale=1, diary=51`; `revision_bound`: `alloc=4, valid=4/4 (100.0%), stale=0, diary=52` (initial demonstration).

**Unresolved Issues / Next Steps**
* Expand synthetic dataset into separate development (30) and held-out test (120) history families.
* Run heavier multi-writer lock contention tests to exercise `LOCK_TIMEOUT` retry exhaustion.
* Build the Flask web interface (student, faculty, coordinator, and diary views) enforcing actor and role at the application boundary rather than trusting a submitted actor ID.
* Continue using synthetic records only ahead of the 15 January 2027 evidence freeze and 7 February manuscript submission target.