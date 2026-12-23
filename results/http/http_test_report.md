# W01 Local Flask HTTP Integration & Authorization Test Results

| Test ID | Pass | Expected | Observed |
| :--- | :---: | :--- | :--- |
| `H01_unauthenticated_access_blocked` | **PASS** | `{"status": "302 to /login for all 3"}` | `{"student_get": 302, "faculty_get": 302, "student_post": 302}` |
| `H02_happy_path_submit_accept_status` | **PASS** | `{"allocations": 1, "faculty_allocated_count": 1, "status": "ALLOCATED"}` | `{"submit": 302, "accept": 302, "allocations": 1, "faculty_allocated_count": 1, "audited": true}` |
| `H03_return_resubmit_reject_reroute` | **PASS** | `{"next_faculty": "F02", "next_status": "ACTIVE_REVIEW"}` | `{"return": 302, "resubmit": 302, "reject": 302, "next_faculty": "F02", "next_status": "ACTIVE_REVIEW"}` |
| `H04_unauthorized_cross_user_and_role_access` | **PASS** | `{"all_status": 403}` | `{"s2_get_s1": 403, "s2_resub_s1": 403, "f2_get_f1_hop": 403, "f2_decide_f1_hop": 403, "s1_get_faculty": 403, "s1_decide": 403, "f1_submit_student": 403}` |
| `H05_forged_actor_role_and_test_params` | **PASS** | `{"created_owner": "S02", "forged_faculty_status": 403, "forbidden_params": 400}` | `{"created_owner": "S02", "forged_faculty_status": 403, "forbidden_params": {"mode_baseline": 400, "now_utc": 400, "simulate_delay_s": 400, "force": 400}}` |
| `H06_stale_revision_rejected_after_resubmit` | **PASS** | `{"all_status": 409, "outcome": "REJECTED_STALE_REVISION"}` | `{"accept": 409, "return": 409, "reject": 409}` |
| `H11_business_rejections_not_retried_as_lock_failures` | **PASS** | `{"stale_audit_events": 3}` | `{"stale_audit_events": 3}` |
| `H07_duplicate_decision_id_retry` | **PASS** | `{"first": 302, "replay": 409, "outcome": "DUPLICATE_IGNORED", "allocations": 1}` | `{"first": 302, "replay": 409, "allocations": 1, "faculty_allocated_count": 1}` |
| `H08_capacity_limit_enforced` | **PASS** | `{"first": 302, "second": 409, "outcome": "REJECTED_CAPACITY", "allocations": 1}` | `{"first": 302, "second": 409, "allocations": 1}` |
| `H09_deadline_expired_rejected_real_clock` | **PASS** | `{"status": 409, "outcome": "REJECTED_DEADLINE_EXPIRED", "allocations": 0}` | `{"status": 409, "allocations": 0}` |
| `H10_csrf_protection_enforced` | **PASS** | `{"status": 400, "outcome": "INVALID_CSRF", "requests_created": 0}` | `{"status": 400, "requests_created": 0}` |
| `H12_db_invariants_preserved` | **PASS** | `{"dbs_checked": 9, "issues": 0}` | `{"dbs_checked": 9, "issues": {}}` |
