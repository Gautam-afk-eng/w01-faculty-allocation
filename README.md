# W01 — Student Project Requests and Faculty Allocation

**Student:** Gautam Prasad Vattikuti (`24WU0102175`)  
**Cohort:** III B.Tech · AIML · Panthers (X-Gen Lab, Woxsen University)  
**Faculty Mentor:** Dr C. Rajesh Babu  
**Claim Receipt ID:** `WX-44ba9ae3-182e-4b44-b8b9-cc14ce0518ee`  
**Data Policy:** Synthetic data only (`SYNTHETIC_DEMO_ONLY_NO_REAL_CAMPUS_DATA`). No real student/faculty records or live campus systems are used.

This repository contains the Week 2 runnable prototype, SQLite schema, finite state machine specification, synthetic starter dataset, and separate-connection concurrency replay harness comparing a transactional **baseline** workflow against a **revision-bound** workflow.

## 1. Repository Layout

```text
w01-faculty-allocation/
├── data/
│   └── seed_data.json                  # 3 synthetic faculty (cap=4) + 8 starter scenarios
├── docs/
│   ├── fsm_and_architecture.md         # Scope, Mermaid architecture & FSM diagrams, transition table, retry rules
│   └── PROJECT_DIARY.md                # Cumulative project diary (append-only log)
├── results/
│   ├── audit_diary_baseline.csv        # Saved request/revision/actor/outcome log (baseline)
│   ├── audit_diary_revision_bound.csv  # Saved request/revision/actor/outcome log (revision_bound)
│   ├── replay_summary.json             # Structured JSON metrics & worker traces
│   └── initial_test_results.md         # Side-by-side summary + known failures for Week 3
├── scripts/
│   └── replay.py                       # Automated replay script (2 separate OS processes for race test)
├── db.py                               # SQLite connection helper (WAL, BEGIN IMMEDIATE, retry backoff)
├── workflow.py                         # Sequential router, FSM transitions, diary logger
├── schema.sql                          # Normalized tables, partial unique index, append-only triggers
└── .gitignore
```

## 2. Setup & How to Run

**Requirements:** Python 3.10+ (tested on Python 3.13 on Windows). Uses only Python standard-library modules (`sqlite3`, `json`, `csv`, `multiprocessing`, `statistics`, `datetime`) — no `pip install` step is needed.

1. Clone or extract this repository and open a terminal inside the project root:
   ```powershell
   cd w01-faculty-allocation
   ```
2. Run the automated replay harness for both `baseline` and `revision_bound` modes:
   ```powershell
   python scripts\replay.py
   ```
   *(On macOS/Linux, run `python3 scripts/replay.py`.)*
3. Inspect the generated outputs inside `results/`:
   * `results/initial_test_results.md` — comparison table, race trace, and known failures
   * `results/replay_summary.json` — machine-readable metrics and per-scenario outcomes
   * `results/audit_diary_baseline.csv` and `results/audit_diary_revision_bound.csv` — full audit trails

Note: Temporary SQLite database files (`*.db`, `*.db-wal`, `*.db-shm`) are recreated cleanly on every run and excluded via `.gitignore`.

## 3. What the Replay Tests

1. **Last-slot race (separate connections):** Two spawned OS processes open independent SQLite connections and race to accept `R01` and `R02` for `F01`'s only slot (`max_capacity = 1`).
2. **Return, revise, and stale approval:** `F02` returns `R03`, `S03` resubmits evidence as `rev=2`, and a delayed approval targeting `rev=1` is attempted.
3. **Review timeout advancement:** `R04` times out on `F01` and routes automatically to rank-2 preference `F02`.
4. **Exhausted preferences, reassignment & override:** Covers `R06` reassignment (`F02` -> `F03`) + coordinator override, capacity-blocked override on `R05` when faculty are full, and ineligible student escalation on `R07`.
5. **Append-only triggers:** Attempts `UPDATE` and `DELETE` on `audit_diary` and `evidence_revisions` to confirm SQLite blocks tampering.

## 4. Transaction & Metric Summary

Full details, Mermaid diagrams, and exact transition guards are in [`docs/fsm_and_architecture.md`](docs/fsm_and_architecture.md).

* **Concurrency control:** Each worker opens an isolated connection with `isolation_level=None`, `PRAGMA journal_mode = WAL`, `PRAGMA busy_timeout = 5000`, and explicit `BEGIN IMMEDIATE` transactions. Only transient lock/busy errors are retried (up to 5 retries with exponential backoff + jitter); integrity, capacity, eligibility, and stale-revision rejections roll back cleanly and log to `audit_diary`.
* **Capacity-adjusted coverage:** Reported as `valid_allocations / feasible_capacity_limit`, where `feasible_capacity_limit` is computed via exact bipartite maximum matching over eligible students and faculty capacities so seat shortages are separated from software errors.

## 5. Initial Replay Results (Week 2 Starter Dataset)

| Metric | `baseline` | `revision_bound` |
| :--- | ---: | ---: |
| Finalized allocations | 4 | 4 |
| Valid allocations (capacity + current rev) | 3/4 (75.0%) | 4/4 (100.0%) |
| Over-capacity allocations | 0 | 0 |
| Stale decisions accepted | 1 | 0 |
| Stale `rev=1` decision rejected | `False` | `True` |
| Last-slot race (exact 1 winner) | `True` | `True` |
| Audit diary rows (completeness) | 51 (100.0%) | 52 (100.0%) |

See [`results/initial_test_results.md`](results/initial_test_results.md) for the full worker timing trace and the list of open gaps planned for Week 3 (expanding to the 30 dev / 120 held-out synthetic histories, wall-clock timeout sweeping, heavy multi-writer lock-timeout stress tests, and UI views).
## 6. Repeatable Verification Commands

Core backend suites (standard library only):
```bat
python scripts\run_regression.py
python scripts\run_boundary_and_race_tests.py
```

Local Flask HTTP authorization and invariant suite:
```bat
pip install -r requirements.txt
python scripts\run_http_tests.py
```

## 7. Local Synthetic Flask Prototype (First Workflow)

Local-only prototype bound to `127.0.0.1` using fictional/synthetic records only (`data/web_demo.db`). It runs in `revision_bound` mode only, reads the server clock after acquiring `BEGIN IMMEDIATE`, and does not expose `baseline`, `now_utc`, `simulate_delay_s`, or forced-timeout controls.

```bat
pip install -r requirements.txt
python app.py --reset-demo
```

Open `http://127.0.0.1:5000` and sign in using the synthetic demo accounts listed on the login page (`student1`/`demo-s01`, `student2`/`demo-s02`, `student3`/`demo-s03`, `faculty1`/`demo-f01`, `faculty2`/`demo-f02`). Coordinator and full diary web views are scheduled after first-workflow sign-off.