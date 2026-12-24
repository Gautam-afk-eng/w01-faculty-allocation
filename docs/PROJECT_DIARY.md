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
* ---

## Entry 4 — 21 December 2026: Boundary, Concurrency, Lock-Wait & Canonical UTC Timestamp Verification

**Context:** Addressed the follow-up boundary, concurrency, and timestamp checks requested by Dr. C. Rajesh Babu after reviewing commit `fc0a9f1`, ahead of the 23 December 2026 cumulative Project Diary review. Earlier entries (1–3) and submitted Week 2 replay files remain preserved unchanged.

**Commit, Environment & Repeatable Execution**
* **Tested code & evidence commit:** `e2feca6` (following reviewed commit `fc0a9f1` and `197dde6`)
* **Local execution environment:** Windows (`10.0.26300.10253`), **Python 3.13.7**, **SQLite 3.50.4** *(Note: Entry 3 referenced the mentor's verification runtime, Python 3.12.14 / SQLite 3.53.1; local runs on this workstation use Python 3.13.7 / SQLite 3.50.4.)*
* **Repeatable command (stdlib only):**
  ```bat
  python scripts\run_regression.py && python scripts\run_boundary_and_race_tests.py
  ```
* **Observed results:**
  * `scripts/run_regression.py` → `=== REGRESSION COMPLETE: 9/9 passed ===`
  * `scripts/run_boundary_and_race_tests.py` → `=== BOUNDARY & RACE SUITE COMPLETE: 7/7 passed ===`
* **Saved outputs:**
  * `results/regression/regression_results.json` and `results/regression/regression_report.md`
  * `results/regression/boundary_and_race_results.json` and `results/regression/boundary_and_race_report.md`

| Mentor Requirement | Change Made | Test ID / File Evidence | Result |
| :--- | :--- | :--- | :--- |
| **Deadline policy & write-lock timing** | Kept `now_utc >= review_deadline` consistent across `docs/fsm_and_architecture.md`, `workflow.py`, and reported results; explicitly documented that authoritative time is obtained **after** acquiring the `BEGIN IMMEDIATE` write lock, and that `now_utc` is test-only (omitted in normal app calls). | `docs/fsm_and_architecture.md`, `workflow.py` (`accept_request`, `timeout_request`) | **Done** — Clock read occurs inside the write transaction after lock acquisition. |
| **Acceptance boundary (independent cases)** | Added three independent single-DB tests for a fresh eligible request: 1 ms before expiry, exactly at expiry, and 1 ms after expiry. Pre-expiry test asserts allocation row, `ALLOCATED` state, `allocated_count = 1`, and `FACULTY_ACCEPTED` audit entry. | `scripts/run_boundary_and_race_tests.py`: `C2_accept_immediately_before_expiry`, `C2_accept_at_exact_expiry_independent`, `C2_accept_after_expiry_independent` (`boundary_and_race_results.json`) | **PASS** — Before succeeds (`ALLOCATED`, counter incremented, audited); at and after reject with `REJECTED_DEADLINE_EXPIRED` and 0 allocations. |
| **Approval vs. timeout execution orders** | Added separate-connection tests covering both deterministic orders: (a) valid approval before expiry followed by timeout, and (b) timeout at expiry followed by approval. | `C2_order_approval_then_timeout`, `C2_order_timeout_then_approval` (`boundary_and_race_results.json`) | **PASS** — Order A yields `ALLOCATED` then `IGNORED_NOT_ACTIVE` (1 allocation); Order B yields `TIMED_OUT` (routed to `F02`) then rejected approval (0 allocations). |
| **Approval waiting for write lock until after expiry** | Added a separate-process lock holder (`BEGIN IMMEDIATE` held 1.5 s past a 1 s review window) while `accept_request` runs on the ordinary clock path (`now_utc` omitted) and blocks until after expiry. | `C2_approval_waits_for_lock_until_after_expiry` (`boundary_and_race_results.json`) | **PASS** — Wait-delayed approval reads post-lock time and rejects with `REJECTED_DEADLINE_EXPIRED` and 0 allocations. |
| **Canonical UTC timestamp handling** | Added strict `_CANONICAL_UTC_RE` (`YYYY-MM-DDTHH:MM:SS.mmmZ`) and `_parse_utc_instant()` returning timezone-aware UTC `datetime` objects for deadline comparisons inside `accept_request` and `timeout_request`. Kept test clock injection separate from normal `utc_now()` calls. | `workflow.py`; `C6_canonical_utc_timestamp_validation` (`boundary_and_race_results.json`) | **PASS** — Noncanonical/naive/non-UTC/invalid inputs rejected (`ValueError`); equal instants and subsecond ordering (`499 ms < 500 ms`) verified. |
| **Normal timeout & stale events retained** | Retained existing normal-path (`force=False`) timeout, stale-event, split-coverage, and counter-reconciliation regression checks alongside the new suite. | `scripts/run_regression.py` (`regression_results.json`, `regression_report.md`) | **PASS** — `9/9 passed` (baseline stale-approval comparison kept separate). |

**Scope & Limitations Statement**
These 16 passing checks (9 regression + 7 boundary/race/timestamp) provide reproducible evidence for the specific tested boundary, revision-binding, deadline-ordering, lock-wait, and timestamp cases above. They do **not** establish complete system correctness, research novelty, or final empirical performance.

**Pending Items (Next Stage)**
* Confirm the 23 December 2026 review sign-off before building the Flask web interface (enforcing actor and role at the application boundary rather than trusting submitted actor IDs).
* Expand the synthetic dataset into separate development (30) and held-out test (120) history families.
* Run heavier multi-writer lock-contention tests to exercise `LOCK_TIMEOUT` retry exhaustion.
* Frame the Scopus-indexed manuscript around a testable research question, fair baseline comparisons, reproducible evaluation, and clearly stated limitations (evidence freeze: **15 January 2027**; submission target: **7 February 2027**; internship completion review: **15 February 2027**).
* ---

## Entry 5 — 24 December 2026: Lock-Wait Chronology Fix, Local Flask First Workflow & HTTP Integration Tests

**Branch & Checkpoint Preservation:** Implemented on branch `feat/local-flask-prototype`, preserving `main` untouched at commit `a929966` (Entries 1–4) and tested backend commit `e2feca6`. Earlier Week 2 replay files remain unmodified.

**Tested Code & Evidence Commit:** `8e5fd36` (local environment: Windows `10.0.26300.10253`, Python `3.13.7`, SQLite `3.50.4`, Flask `3.1.3`, Werkzeug `3.1.9`, itsdangerous `2.2.0`)

**Repeatable Commands & Saved Results**
```bat
python scripts\run_regression.py
python scripts\run_boundary_and_race_tests.py
python scripts\run_http_tests.py
```
* `scripts/run_regression.py` → `9/9 passed` (`results/regression/regression_results.json`, `regression_report.md`)
* `scripts/run_boundary_and_race_tests.py` → `7/7 passed` (`results/regression/boundary_and_race_results.json`, `boundary_and_race_report.md`), updated with explicit lock-holder worker-readiness check (`ready_evt.wait`), worker exit-code assertion, and chronology assertions (`t_start < review_deadline <= t_end`).
* `scripts/run_http_tests.py` → `12/12 passed` (`results/http/http_test_results.json`, `http_test_report.md`), covering: unauthenticated redirect (`H01`), submit → accept → audited status (`H02`), return → resubmit → reject → reroute to `F02` (`H03`), cross-user/cross-role `403` matrix (`H04`), forged actor/role ignored and forbidden test parameters (`mode`, `baseline`, `now_utc`, `simulate_delay_s`, `force`) rejected with `400` (`H05`), stale revision rejections across accept/return/reject (`H06`), duplicate `decision_id` replay ignored with `409` (`H07`), capacity limit rejection (`H08`), real-clock expiry rejection via backdated test DB row (`H09`), CSRF enforcement (`H10`), business-rule rejections not retried as lock errors (`H11`), and counter/uniqueness/`revision_bound` DB invariants (`H12`).

**Web Prototype & Documentation Updates**
* Added `app.py`, `requirements.txt`, and 7 offline HTML templates under `templates/` for the local synthetic first workflow (`127.0.0.1` only, `revision_bound` only, server-controlled sessions, CSRF protection, role/ownership/assignment checks on every route).
* Appended Sections 6 and 7 to `README.md` with both backend test commands, HTTP test command, and local Flask setup steps (`python app.py --reset-demo`).

**Scope & Limitations:** These 28 passing checks cover only the tested synthetic cases and local Flask first workflow using fictional records. Coordinator and full audit-diary web views, the 30 development / 120 reserved synthetic histories, heavier multiwriter `LOCK_TIMEOUT` contention tests, and the full-text related-work comparison remain pending.

**Revised Milestones:**
* **30 Dec 2026:** Initial comparative tables (`revision_bound` vs. non-revision-bound on 30 development / 120 reserved histories), independent label checks, and related-work comparison table.
* **3 Jan 2027 (23:59 IST):** Complete first manuscript draft, editable source, PDF, and accessible evidence folder.
* **10 Jan 2027:** Final reproducible evaluation and verified evidence freeze.
* **15 Jan 2027 (23:59 IST):** Mentor-cleared submission to a verified Scopus-indexed venue.
* **15 Feb 2027:** Internship completion review.
* ---

## Entry 6 — 24 December 2026: Initial 30/120 Comparative Evaluation & Multiwriter Contention Stress Run

**Branch & Preservation:** Added on `feat/local-flask-prototype` (evaluated against code commit `af2f998`; `main` remains untouched at `a929966` / `e2feca6`, and earlier Week 2 replay files and 28/28 checkpoint outputs remain unchanged).

**Scripts & Evidence Commit:** `675d778` (environment: Windows `10.0.26300.10253`, Python `3.13.7`, SQLite `3.50.4`)

**Repeatable Commands**
```bat
python scripts\run_comparative_eval.py
python scripts\run_lock_contention_stress.py
```

**Observed Results — Comparative Evaluation (Preliminary Initial Run, 0 unexpected errors)**
* Saved outputs: `results/eval/dev_30_manifest.json`, `reserved_120_manifest.json`, `comparative_results.json`, `comparative_report.md`, and `independent_label_audit.csv` (`36` stratified rows, `PENDING_MANUAL_REVIEW`).
* **Development (`N=30`, seed `20261230`):**
  * `baseline`: valid `13/29` (44.8%), stale executed `12/12`, late accept succeeded `4/8` (50.0%), oracle invariants passed `20/30` (66.7%).
  * `revision_bound`: valid `29/29`, stale blocked `12/12`, late accept blocked `8/8`, oracle invariants passed `30/30`.
* **Reserved (`N=120`, seed `20270110`, disjoint IDs/seeds):**
  * `baseline`: valid `46/116` (39.7%), stale executed `52/52`, late accept succeeded `18/38` (47.4%), oracle invariants passed `74/120` (61.7%).
  * `revision_bound`: valid `116/116`, stale blocked `52/52`, late accept blocked `38/38`, oracle invariants passed `120/120`.
* **Methodological note:** `mode="baseline"` disables both revision binding and the in-transaction deadline check inside `accept_request`; stale-decision and post-deadline counts are reported separately. In `compound_mixed`, an earlier stale `accept_request` already allocated the request in `baseline`, leaving only `deadline_expiry_race` post-deadline histories active when the late accept ran (`4/8` dev, `18/38` reserved). Similarly, stale return/reject/timeout execution in `baseline` closed the original hop before the test runner attempted the follow-up accept.

**Observed Results — Multiwriter Contention & Lock-Timeout Probe**
* Saved outputs: `results/eval/lock_contention_results.json`, `lock_contention_report.md`.
* `S01_last_seat_8_writers`: **PASS** (`ALLOCATED: 1`, `REJECTED_CAPACITY: 7`, `max=165.66 ms`).
* `S02_last_seat_16_writers`: **PASS** (`ALLOCATED: 1`, `REJECTED_CAPACITY: 15`, `max=804.71 ms`).
* `S03_lock_timeout_probe` (12.0 s hold): **PASS** on final allocation state, but `hit_lock_timeout=False` (`elapsed=12115.51 ms`, `outcome=ALLOCATED`, `recovery=None`) because `db.py` waited out the lock without exhausting retries.

**Pending Items (Next Work Block Before 3 Jan Draft / 10 Jan Freeze)**
* Inspect `db.py` lock-wait budget and re-run `S03` with a longer `--hold-seconds` to exercise true `LOCK_TIMEOUT` retry exhaustion.
* Complete manual review of the `36` stratified rows in `results/eval/independent_label_audit.csv`.
* Download and read full-text papers to populate the Related Work comparison table (with DOI/venue/indexing verification and source-by-source citation audit).
* Draft all manuscript sections for the **3 January 2027 (23:59 IST)** first draft, labelling preliminary runs honestly.
* ---

## Entry 7 — 24 December 2026: S03 `LOCK_TIMEOUT` Exhaustion Probe, Latency Percentiles & 36-Row Label Audit Sign-Off

**Branch & Commits:** On `feat/local-flask-prototype` — `36e3646` (35 s `S03` `LOCK_TIMEOUT` probe and stress re-run) and `d3f7e63` (36-row `independent_label_audit.csv` sign-off). Earlier `main` checkpoints (`a929966`, `e2feca6`), Week 2 replay files, the `28/28` checkpoint (`8e5fd36` / `af2f998`), and the initial `12.0 s` stress run (`675d778`) remain preserved.

**Root Cause of Initial 12 s `S03` Wait-Out (`db.py`)**
* `run_write_tx` uses `max_retries=5` (`6` total attempts: `0..5`), `busy_timeout_ms=5000` per attempt, and `base_delay_s=0.02` exponential backoff with jitter (`time.sleep(delay)`), retrying only transient SQLite lock contention and skipping integrity errors and business-guard rejections.
* Because a `12.0 s` hold fell inside the ~`30.6–30.7 s` combined wait budget, the earlier run (`675d778`) waited out the lock cleanly in `12115.51 ms` (`ALLOCATED`, `hit_lock_timeout=False`).

**Re-Run Command & Observed Results (`36e3646`)**
```bat
python scripts\run_lock_contention_stress.py --hold-seconds 35
```
* `S01_last_seat_8_writers`: **PASS** — `ALLOCATED: 1`, `REJECTED_CAPACITY: 7`, `max=155.78 ms` (earlier `12 s` run: `max=165.66 ms`).
* `S02_last_seat_16_writers`: **PASS** — `ALLOCATED: 1`, `REJECTED_CAPACITY: 15`, `max=471.69 ms` (earlier `12 s` run: `max=804.71 ms`).
* `S03_lock_timeout_probe` (`35.0 s` hold): **PASS** — `hit_lock_timeout=True`, `outcome=EXCEPTION:LockTimeoutError`, `elapsed=33937.07 ms`, `recovery=ALLOCATED` on retry with the same `decision_id`.

**Additional Metrics Computed from Saved `comparative_results.json` (`af2f998`)**
* Nearest-rank `p50` / `p95` history wall-clock latency (note: `comparative_report.md` used `statistics.median`):
  * `dev` (`N=30`): `baseline` `48.1` / `84.4 ms`; `revision_bound` `49.22` / `102.68 ms`.
  * `reserved` (`N=120`): `baseline` `66.38` / `146.53 ms`; `revision_bound` `63.54` / `152.28 ms`.
* Reserved `baseline` raw allocation breakdown (`N=120`, `116` expected): `92` raw allocations (`46` valid, `28` stale = `8` `stale_accept` + `20` `compound_mixed`, `18` late = `deadline_expiry_race`), `late_blocked_other=20`, `dup_ignored=28/28`, `0` over-capacity/counter/ineligible/timestamp/lock errors.

**36-Row Stratified Label Audit (`results/eval/independent_label_audit.csv`, `d3f7e63`)**
* Manually reviewed all `36` sampled rows (`12` `dev`, `24` `reserved`): `baseline` `26/36` `oracle_ok=True`, `10/36` `oracle_ok=False`; `revision_bound` `36/36` `oracle_ok=True`.
* Rows `11–12` (`DEV-007`, `DEV-010`) and `33–36` (`RES-023`, `RES-026`, `RES-035`, `RES-043`) — all `6` sampled `stale_after_resubmit` rows — were marked `REVIEWED_2026-12-24_BL_UNALLOC` because `baseline` closed the hop via stale return/reject/timeout before the follow-up accept ran (`0` invalid allocation rows, yet valid request unallocated).
* Remaining `30` rows were marked `REVIEWED_2026-12-24`.
* Sampling gap noted: the random `stale_after_resubmit` draw picked `3` `stale_return`, `2` `stale_reject`, and `1` `stale_timeout`, omitting `stale_accept` (supplemental check on `comparative_results.json` pending if needed).

**Remaining Items Before 30 Dec / 3 Jan Draft**
* Download and read full-text papers to complete **Related Work + Table I** (source-by-source citation audit).
* Finish drafting Sections I–III, IV, V–VII, Fig. 1, Algorithm 1, and Abstract in `24WU0102175_W01_Draft_v1.docx` (exporting editable source + PDF for **3 Jan 2027, 23:59 IST**).
* Disclose the `baseline` deadline-rule confounder in Sections IV–VI (or run a revision-binding-only ablation before the **10 Jan 2027** freeze if requested).