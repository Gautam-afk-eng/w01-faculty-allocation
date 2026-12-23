# W01 Comparative Evaluation Report (Initial 30 Dev / 120 Reserved Run)

* **Source commit:** `af2f998`
* **Environment:** `Windows-11-10.0.26300-SP0` | Python `3.13.7` | SQLite `3.50.4`
* **Reproduction command:** `python scripts\run_comparative_eval.py`
* **Datasets (disjoint seeds & IDs):** `dev_30_manifest.json` (`N=30`, seed `20261230`) and `reserved_120_manifest.json` (`N=120`, seed `20270110`)
* **Independent oracle:** `_independent_oracle_check()` queries raw SQLite tables directly without importing `workflow.py`. Stratified manual audit CSV: `results/eval/independent_label_audit.csv` (`PENDING_MANUAL_REVIEW`).

> **Methodological Note (Confounder Disclosure):** In `workflow.py` at commit `e2feca6`/`8e5fd36`, `mode="baseline"` disables **both** revision-number binding (across `accept`/`return`/`reject`/`timeout`) **and** the deadline expiry check inside `accept_request`, while keeping `BEGIN IMMEDIATE`, capacity, eligibility, and `processed_decisions` duplicate guards identical to `revision_bound`. Therefore, stale-decision metrics and post-deadline metrics are reported separately above.

### Development Split — Overall (N=30)

| Metric (numerator/denominator) | `baseline` | `revision_bound` |
| :--- | :---: | :---: |
| Histories evaluated | 30 | 30 |
| Histories passing all oracle invariants | 20/30 (66.7%) | 30/30 (100.0%) |
| Raw finalized allocations / expected | 23/29 (79.3%) | 29/29 (100.0%) |
| Valid on-time current-rev allocations / expected | 13/29 (44.8%) | 29/29 (100.0%) |
| Stale decisions blocked / injected | 0/12 (0.0%) | 12/12 (100.0%) |
| Stale decisions executed / injected | 12/12 (100.0%) | 0/12 (0.0%) |
| Stale allocations in DB / raw allocations | 6/23 (26.1%) | 0/29 (0.0%) |
| Late accept attempts succeeded / injected | 4/8 (50.0%) | 0/8 (0.0%) |
| Late accepts blocked by deadline guard / injected | 0/8 (0.0%) | 8/8 (100.0%) |
| Late allocations in DB / raw allocations | 4/23 (17.4%) | 0/29 (0.0%) |
| Duplicate `decision_id` replays ignored / injected | 6/6 (100.0%) | 6/6 (100.0%) |
| Over-capacity faculty / histories | 0/30 | 0/30 |
| Counter mismatches / histories | 0/30 | 0/30 |
| Ineligible allocations | 0 | 0 |
| Non-canonical audit timestamps | 0 | 0 |
| Lock errors during contention | 0 | 0 |
| Median / mean history wall-clock latency (ms) | 48.72 / 46.15 | 49.25 / 51.49 |

### Development Split — By Scenario Family (N=30)

| Family (N) | BL valid/exp | RB valid/exp | BL stale exec/inj | RB stale blk/inj | BL late ok/inj | RB late blk/inj | BL inv ok | RB inv ok |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `compound_mixed` (4) | 0/4 | 4/4 | 4/4 | 4/4 | 0/4 | 4/4 | 0/4 | 4/4 |
| `deadline_expiry_race` (6) | 2/6 | 6/6 | 0/0 | 0/0 | 4/4 | 4/4 | 2/6 | 6/6 |
| `duplicate_and_capacity` (4) | 3/3 | 3/3 | 0/0 | 0/0 | 0/0 | 0/0 | 4/4 | 4/4 |
| `last_place_contention` (4) | 4/4 | 4/4 | 0/0 | 0/0 | 0/0 | 0/0 | 4/4 | 4/4 |
| `normal_clean` (4) | 4/4 | 4/4 | 0/0 | 0/0 | 0/0 | 0/0 | 4/4 | 4/4 |
| `stale_after_resubmit` (8) | 0/8 | 8/8 | 8/8 | 8/8 | 0/0 | 0/0 | 6/8 | 8/8 |

### Reserved Split — Overall (N=120)

| Metric (numerator/denominator) | `baseline` | `revision_bound` |
| :--- | :---: | :---: |
| Histories evaluated | 120 | 120 |
| Histories passing all oracle invariants | 74/120 (61.7%) | 120/120 (100.0%) |
| Raw finalized allocations / expected | 92/116 (79.3%) | 116/116 (100.0%) |
| Valid on-time current-rev allocations / expected | 46/116 (39.7%) | 116/116 (100.0%) |
| Stale decisions blocked / injected | 0/52 (0.0%) | 52/52 (100.0%) |
| Stale decisions executed / injected | 52/52 (100.0%) | 0/52 (0.0%) |
| Stale allocations in DB / raw allocations | 28/92 (30.4%) | 0/116 (0.0%) |
| Late accept attempts succeeded / injected | 18/38 (47.4%) | 0/38 (0.0%) |
| Late accepts blocked by deadline guard / injected | 0/38 (0.0%) | 38/38 (100.0%) |
| Late allocations in DB / raw allocations | 18/92 (19.6%) | 0/116 (0.0%) |
| Duplicate `decision_id` replays ignored / injected | 28/28 (100.0%) | 28/28 (100.0%) |
| Over-capacity faculty / histories | 0/120 | 0/120 |
| Counter mismatches / histories | 0/120 | 0/120 |
| Ineligible allocations | 0 | 0 |
| Non-canonical audit timestamps | 0 | 0 |
| Lock errors during contention | 0 | 0 |
| Median / mean history wall-clock latency (ms) | 66.88 / 73.43 | 64.44 / 79.06 |

### Reserved Split — By Scenario Family (N=120)

| Family (N) | BL valid/exp | RB valid/exp | BL stale exec/inj | RB stale blk/inj | BL late ok/inj | RB late blk/inj | BL inv ok | RB inv ok |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `compound_mixed` (20) | 0/20 | 20/20 | 20/20 | 20/20 | 0/20 | 20/20 | 0/20 | 20/20 |
| `deadline_expiry_race` (24) | 6/24 | 24/24 | 0/0 | 0/0 | 18/18 | 18/18 | 6/24 | 24/24 |
| `duplicate_and_capacity` (16) | 12/12 | 12/12 | 0/0 | 0/0 | 0/0 | 0/0 | 16/16 | 16/16 |
| `last_place_contention` (16) | 16/16 | 16/16 | 0/0 | 0/0 | 0/0 | 0/0 | 16/16 | 16/16 |
| `normal_clean` (12) | 12/12 | 12/12 | 0/0 | 0/0 | 0/0 | 0/0 | 12/12 | 12/12 |
| `stale_after_resubmit` (32) | 0/32 | 32/32 | 32/32 | 32/32 | 0/0 | 0/0 | 24/32 | 32/32 |

