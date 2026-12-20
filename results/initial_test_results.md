# W01 Initial Test Results & Known Failures (Week 2 Baseline)

**Dataset:** `SYNTHETIC_DEMO_ONLY_NO_REAL_CAMPUS_DATA` (3 synthetic faculty, total capacity 4; 8 starter scenarios)  
**Concurrency Mode:** Two separate OS processes (`spawn`) opening independent SQLite connections (`BEGIN IMMEDIATE` + WAL + `busy_timeout = 5000 ms`).

## 1. Side-by-Side Comparison (`baseline` vs. `revision_bound`)

| Metric | Baseline | Revision-Bound | Target / Note |
| :--- | ---: | ---: | :--- |
| Total finalized allocations | 4 | 4 | Bounded by capacity = 4 |
| Valid allocations (capacity + current rev) | 3 | 4 | Higher is better |
| Over-capacity allocations | 0 | 0 | Target: 0 |
| Stale decisions accepted | 1 | 0 | Target: 0 (`revision_bound`) |
| Capacity-adjusted valid coverage | 75.0% | 100.0% | `valid / feasible_cap (4)` |
| Unadjusted eligible rate (reference) | 42.86% | 57.14% | `valid / eligible (7)` |
| Unresolved — `CAPACITY_EXHAUSTED` | 3 | 3 | Seat shortage (not software failure) |
| Unresolved — `INELIGIBLE_STUDENT` | 1 | 1 | Eligibility guard |
| Dangling open hops | 0 | 0 | Target: 0 |
| Decision latency median (min–max, ms) | 597.0 (8.0–621.0) | 534.0 (7.0–593.0) | Wall-clock hop time |
| Audit diary rows / completeness | 51 (100.0%) | 52 (100.0%) | Target: 100% |

## 2. Mandatory Demo Pass Criteria

| Check | Baseline | Revision-Bound |
| :--- | :---: | :---: |
| `last_slot_race_exactly_one_accepted` | PASS | PASS |
| `stale_rev1_decision_rejected` | FAIL | PASS |
| `timeout_advanced_to_next_preference` | PASS | PASS |
| `diary_reconstructs_full_history` | PASS | PASS |
| `override_blocked_when_full` | PASS | PASS |
| `no_over_capacity_allocations` | PASS | PASS |
| `append_only_triggers_active` | PASS | PASS |

## 3. Separate-Connection Last-Slot Race Trace (`F01`, capacity = 1)

| Mode | Connection ID | Attempt | Accepted | Outcome | Retries | Elapsed (ms) |
| :--- | :--- | ---: | :---: | :--- | ---: | ---: |
| `baseline` | `proc-race-A` | 1 | False | `REJECTED_CAPACITY` | 0 | 339.09 |
| `baseline` | `proc-race-B` | 2 | True | `ALLOCATED` | 0 | 159.53 |
| `revision_bound` | `proc-race-A` | 1 | True | `ALLOCATED` | 0 | 165.8 |
| `revision_bound` | `proc-race-B` | 2 | False | `REJECTED_CAPACITY` | 0 | 330.97 |

## 4. Known Failures & Open Gaps (Planned for Week 3)

1. **Baseline fails `stale_rev1_decision_rejected` (expected by design):** Without revision binding, `baseline` accepts `R03` at obsolete `rev=1` after `S03` resubmitted `rev=2`, dropping valid coverage from 100.0% to 75.0%.
2. **Small starter dataset only (8 histories):** Full 150-history benchmark (30 development / 120 held-out test) with randomized contention bursts, mid-review reassignments, and delayed approvals is scheduled for Week 3–4.
3. **No web UI or CLI interactive layer yet:** Current Week 2 deliverable validates the headless SQLite engine and automated replay harness; student/faculty/coordinator views follow next.
4. **Synthetic timer trigger (`force=True`):** Timeout advancement is tested with deterministic replay forcing rather than a wall-clock background scheduler; automatic deadline sweep replay is slated for Week 3.
5. **Retry path not forced to `LOCK_TIMEOUT`:** With `busy_timeout=5000 ms`, the 2-process race serialized inside SQLite without exhausting `max_retries=5`. Heavy multi-writer lock-contention tests (e.g., 8+ concurrent writers and short busy timeouts) remain to be tested in Week 3.
