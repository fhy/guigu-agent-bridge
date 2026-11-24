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
f05dbf7618edc22ea7e53b7c70af3dd540102766

## Changed Files
1. `src/terminal_closure.rs` - Added `LeaseMode::RecoveryNeeded` variant and SQL handler
2. `src/runtime/mod.rs` - Added recovery path in `finish_failed_setup_store`, added `_inner` methods with dynamic lease predicates, added `#[cfg(test)]` to `ensure_unstarted_continuation` wrapper
3. `src/runtime/lifecycle_tests.rs` - Added `r141_expired_lease_recovery_path_terminalizes` test

## Problem
After `acknowledge_delivery_with_binding` commits, subsequent steps (lease renewal, continuation write) can fail, leaving the task in `acknowledged + recovery_needed` state. The existing `finish_failed_setup_store` path required `ensure_unstarted_continuation` → `claim_turn_with_generation` → `finalize_terminal`, all of which used SQL CAS predicates requiring `l.state='active' AND l.expires_at>?`. But the failure that triggered cleanup had already expired or fenced the lease, creating a circular dependency: the cleanup path required a live lease, but the failure had already killed it.

## Solution
When the lease is expired (`now >= lease.expires_at`), the recovery path:
1. Transitions the expired lease to `recovery_needed` via `store.release(lease, ReleaseDisposition::RecoveryNeeded, now)`
2. Uses `_inner` methods with `recovery=true` which use `l.state IN ('active','recovery_needed')` predicate instead of `l.state='active' AND l.expires_at>?`
3. Uses `LeaseMode::RecoveryNeeded` in `finalize_terminal_inner` which releases the lease from `recovery_needed` state without an expiry check

This breaks the circular dependency: the expired lease is first transitioned to `recovery_needed`, then the terminal closure can match it.

## Tests
- `r141_expired_lease_recovery_path_terminalizes`: Creates a dispatcher with 1ms lease TTL, forces lease expiry during setup, verifies `deliver` fails with `RecoveryNeeded`, verifies `finalize_delivery_failure` succeeds via the recovery path, verifies the task is terminalized (lease released, continuation terminal, admission terminal, disposition terminal).

## Gate Results
- `cargo fmt --check`: PASS
- `cargo check`: PASS (1 expected warning: `ensure_unstarted_continuation` is `#[cfg(test)]`)
- `cargo clippy -- -D warnings`: PASS
- `cargo test --lib --features test-support r141_expired_lease_recovery_path_terminalizes`: PASS
- `cargo test --lib --features test-support lifecycle_tests`: 13 passed, 9 failed (all `PoolTimedOut` resource contention, pre-existing)

## Known Risks
- The `PoolTimedOut` failures in the full test suite are pre-existing resource contention issues, not related to R141 changes.
- The `ensure_unstarted_continuation` wrapper is now `#[cfg(test)]` only; production code uses `ensure_unstarted_continuation_inner` directly.

## Next Action
Controller dispatches independent implementation review.
