# W01 Multiwriter Contention & Lock-Timeout Stress Report

* **Source commit:** `af2f998`
* **Environment:** `Windows-11-10.0.26300-SP0` | Python `3.13.7` | SQLite `3.50.4`
* **Command:** `python scripts\run_lock_contention_stress.py --hold-seconds 12.0`

| Test ID | Passed | Details |
| :--- | :---: | :--- |
| `S01_last_seat_8_writers` | **PASS** | winners=1/8, alloc=1, outcomes=`{"ALLOCATED": 1, "REJECTED_CAPACITY": 7}`, median=74.06 ms, max=165.66 ms |
| `S02_last_seat_16_writers` | **PASS** | winners=1/16, alloc=1, outcomes=`{"ALLOCATED": 1, "REJECTED_CAPACITY": 15}`, median=183.43 ms, max=804.71 ms |
| `S03_lock_timeout_probe` | **PASS** | hit_lock_timeout=False, elapsed=12115.51 ms, outcome=`ALLOCATED`, recovery=`None`, final_alloc=1 |
