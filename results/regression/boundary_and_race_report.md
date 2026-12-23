# W01 Boundary, Race & Timestamp Verification Results

| Test ID | Pass | Expected | Observed |
| :--- | :---: | :--- | :--- |
| `C2_accept_immediately_before_expiry` | **PASS** | `{"accepted": true, "request_status": "ALLOCATED", "allocations": 1, "faculty_allocated_count": 1, "audit_has_accepted": true}` | `{"accepted": true, "outcome": "ALLOCATED", "request_status": "ALLOCATED", "allocations": 1, "faculty_allocated_count": 1, "audit_has_accepted": true}` |
| `C2_accept_at_exact_expiry_independent` | **PASS** | `{"accepted": false, "outcome": "REJECTED_DEADLINE_EXPIRED", "allocations": 0}` | `{"accepted": false, "outcome": "REJECTED_DEADLINE_EXPIRED", "allocations": 0}` |
| `C2_accept_after_expiry_independent` | **PASS** | `{"accepted": false, "outcome": "REJECTED_DEADLINE_EXPIRED", "allocations": 0}` | `{"accepted": false, "outcome": "REJECTED_DEADLINE_EXPIRED", "allocations": 0}` |
| `C2_order_approval_then_timeout` | **PASS** | `{"accept_outcome": "ALLOCATED", "timeout_outcome": "IGNORED_NOT_ACTIVE", "allocations": 1}` | `{"accept_outcome": "ALLOCATED", "timeout_outcome": "IGNORED_NOT_ACTIVE", "allocations": 1}` |
| `C2_order_timeout_then_approval` | **PASS** | `{"timeout_outcome": "TIMED_OUT", "accept_accepted": false, "allocations": 0, "routed_to": "F02"}` | `{"timeout_outcome": "TIMED_OUT", "accept_outcome": "REJECTED_INVALID_STATE", "allocations": 0, "routed_to": "F02"}` |
| `C2_approval_waits_for_lock_until_after_expiry` | **PASS** | `{"worker_ready": true, "started_before_expiry": true, "finished_after_expiry": true, "accepted": false, "outcome": "REJECTED_DEADLINE_EXPIRED", "allocations": 0}` | `{"worker_ready": true, "started_before_expiry": true, "finished_after_expiry": true, "accepted": false, "outcome": "REJECTED_DEADLINE_EXPIRED", "allocations": 0}` |
| `C6_canonical_utc_timestamp_validation` | **PASS** | `{"all_bad_rejected": true, "equal_instants": true, "subsecond_order": true}` | `{"bad_results": {"2026-12-21 10:00:00.000Z": "REJECTED", "2026-12-21T10:00:00Z": "REJECTED", "2026-12-21T10:00:00.000": "REJECTED", "2026-12-21T15:30:00.000+05:30": "REJECTED", "not-a-timestamp": "REJECTED"}, "equal_instants": true, "subsecond_order": true}` |
