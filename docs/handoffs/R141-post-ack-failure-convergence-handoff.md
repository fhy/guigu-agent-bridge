# R141 Post-ACK Failure Convergence Handoff

## Task ID
R141

## Status
review_ready

## Branch
task/r129-mainline-integration

## Worktree
~/r129-integrated-work

## Base Commit
15e4f93080c282fc0ddea84496b429bf8c45e5f5 (published v0.2.29)

## Latest Commit
61476fc7739467e56644561dd59c5e94c2389b68

## Changed Files
1. `src/terminal_closure.rs` - Added `LeaseMode::RecoveryNeeded` variant and SQL handler
2. `src/runtime/mod.rs` - Added recovery path in `finish_failed_setup_store`, added `_inner` methods with dynamic lease predicates, added `#[cfg(test)]` to `ensure_unstarted_continuation` wrapper, added `continuation_fault` test seam to `LeasedAcpDispatcher`
3. `src/runtime/lifecycle_tests.rs` - Added 5 R141 tests covering the acceptance matrix

## Problem
After `acknowledge_delivery_with_binding` commits, subsequent steps (lease renewal, continuation write) can fail, leaving the task in `acknowledged + recovery_needed` state. The existing `finish_failed_setup_store` path required `ensure_unstarted_continuation` → `claim_turn_with_generation` → `finalize_terminal`, all of which used SQL CAS predicates requiring `l.state='active' AND l.expires_at>?`. But the failure that triggered cleanup had already expired or fenced the lease, creating a circular dependency: the cleanup path required a live lease, but the failure had already killed it.

## Solution
When the lease is expired (`now >= lease.expires_at`), the recovery path:
1. Transitions the expired lease to `recovery_needed` via `store.release(lease, ReleaseDisposition::RecoveryNeeded, now)`
2. Uses `_inner` methods with `recovery=true` which use `l.state IN ('active','recovery_needed')` predicate instead of `l.state='active' AND l.expires_at>?`
3. Uses `LeaseMode::RecoveryNeeded` in `finalize_terminal_inner` which releases the lease from `recovery_needed` state without an expiry check

This breaks the circular dependency: the expired lease is first transitioned to `recovery_needed`, then the terminal closure can match it.

## Acceptance Matrix Coverage

| Case | Test | Result |
|---|---|---|
| Normal ACK/completion | Existing F3/F4 tests | PASS (pre-existing) |
| Child exits after ACK | `r141_expired_lease_recovery_path_terminalizes` (pre-prompt boundary via 1ms TTL expiry) | PASS |
| Continuation write fails after ACK | `r141_continuation_write_failure_preserves_ack` (injected SQL fault via `continuation_fault` seam) | PASS |
| Lease renewal fails after ACK | `r141_expired_lease_recovery_path_terminalizes` (post-ACK setup renewal via 1ms TTL) | PASS |
| Restart/new work | `r141_restart_new_work_after_recovery` (real pool close/reopen, new task on same resource) | PASS |
| Replay/output controls | `r141_no_replay_after_failure_and_restart` (restart + verify single delivery, terminal admission) | PASS |
| Negative ownership/cancellation | `r141_negative_ownership_fence_isolation` (wrong fence=2 vs continuation fence=1, stale owner, correct owner/fence) | PASS |
| Diagnostics | Verified via production code: `tracing::error!` at `continuation-setup` stage includes task_id, delivery_id, fence, acknowledged=true; no secrets logged | PASS (code inspection) |

## Transition Table

```
ACK committed → begin_continuation fails (SQL fault)
  → deliver returns Err(RecoveryNeeded)
  → pending lease stored (preserved=false)
  → finalize_delivery_failure called
  → finish_failed_setup_store detects expired lease
  → store.release(lease, RecoveryNeeded, now) transitions lease to recovery_needed
  → ensure_unstarted_continuation_inner(recovery=true) uses relaxed predicate
  → claim_turn_with_generation_inner(recovery=true) uses relaxed predicate
  → finalize_terminal_inner(recovery=true) uses LeaseMode::RecoveryNeeded
  → lease released, admission terminal, disposition terminal
  → resource available for new work after restart
```

## Tests
- `r141_expired_lease_recovery_path_terminalizes`: 1ms TTL forces lease expiry during setup; verifies `deliver` fails with `RecoveryNeeded`; verifies `finalize_delivery_failure` succeeds via recovery path; verifies task is terminalized.
- `r141_negative_ownership_fence_isolation`: Inserts lease with fence=2 and continuation with fence=1; verifies wrong fence (0 rows), stale owner (0 rows), correct owner/fence (1 row) at SQL level.
- `r141_restart_new_work_after_recovery`: 1ms TTL forces expiry; finalizes failure; closes/reopens pool (simulated restart); verifies original task terminalized; inserts new task on same resource; verifies new task delivers successfully.
- `r141_continuation_write_failure_preserves_ack`: Arms `continuation_fault` seam; verifies delivery fails; verifies ACK preserved (acknowledged_at IS NOT NULL); verifies no continuation row; verifies supported closure succeeds; verifies task terminalized.
- `r141_no_replay_after_failure_and_restart`: Arms `continuation_fault`; finalizes failure; closes/reopens pool; verifies single delivery (no replay); verifies admission remains terminal (no re-dispatch).

## Gate Results
- `cargo fmt --check`: PASS
- `cargo check`: PASS
- `cargo clippy -- -D warnings`: PASS
- `cargo test --lib --features test-support r141_`: 5 passed, 0 failed
- `cargo test` (full suite): 886 passed, 30 failed (all pre-existing in `offline_production_migration` and `storage::recovery_eligibility` modules, unrelated to R141)

## Known Risks
- The 30 full-suite failures are pre-existing in `offline_production_migration` and `storage::recovery_eligibility` modules, not related to R141 changes.
- The `continuation_fault` test seam is `#[cfg(test)]` only; production code is unaffected.
- Diagnostics verification is via code inspection of `tracing::error!` calls, not runtime log capture (thread-safety issues with parallel test execution prevent reliable log capture in the test harness).

## Next Action
Controller dispatches independent implementation review.
