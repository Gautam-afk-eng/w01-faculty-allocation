# W01 Multiwriter Contention & Lock-Timeout Stress Report

* **Source commit:** `b42e5c7`
* **Environment:** `Windows-11-10.0.26300-SP0` | Python `3.13.7` | SQLite `3.50.4`
* **Command:** `python scripts\run_lock_contention_stress.py --hold-seconds 35.0`

| Test ID | Passed | Details |
| :--- | :---: | :--- |
| `S01_last_seat_8_writers` | **PASS** | winners=1/8, alloc=1, outcomes=`{"ALLOCATED": 1, "REJECTED_CAPACITY": 7}`, median=66.18 ms, max=155.78 ms |
| `S02_last_seat_16_writers` | **PASS** | winners=1/16, alloc=1, outcomes=`{"ALLOCATED": 1, "REJECTED_CAPACITY": 15}`, median=123.33 ms, max=471.69 ms |
| `S03_lock_timeout_probe` | **PASS** | hit_lock_timeout=True, elapsed=33937.07 ms, outcome=`EXCEPTION:LockTimeoutError`, recovery=`ALLOCATED`, final_alloc=1 |
