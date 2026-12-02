# W3 policy-trace-and-bounds

- SHA: `28aa0527d56feca2a245c5b2bc07f365dfafd9e1`
- Host: `sachas-mini.home`
- Range: `HEAD~3..HEAD`
- Worktree changes: none
- free_disk_gib: 124.6
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-reclaim --features= history_` (rust): exit 0
  - Tests passed: 2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-reclaim --features= recovery_covers_the_replica_suffix_and_bounds_source_trim` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-reclaim --features= recovery_checkpoint_requires_a_representable_suffix` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area reclaim_kernel` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-fold --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-tenure --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo clippy --no-deps --locked -p rtdb-reclaim --features= -- -D clippy::disallowed_methods` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/r-w3-rebase-preview.aYSAzW/verification/rtdb/run_area.py --affected 'HEAD~3..HEAD'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/r-w3-rebase-preview.aYSAzW/verification/rtdb/shell_gate.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Reclaim RTDB.Reclaim.TraceMain RTDB.Reclaim.LinkReference` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/r-w3-rebase-preview.aYSAzW/verification/rtdb/audit_axioms.py --module RTDB.Reclaim --module RTDB.Reclaim.TraceMain --module RTDB.Reclaim.LinkReference` (verification/rtdb): exit 0

Result: PASS

The production link gate passed all eleven equivalences.
`grant-skips-reach` failed at `link_grantable` and `floor-excludes-only-older-cuts` failed at `link_history_floor_refuses`.
Verus verified 27 functions and rejected all twelve mutations with their expected diagnostics.
Lake built 27 jobs, including the synthetic `NativeControls`, and the axiom audit checked 2,821 declarations.
The shell runner selected zero thin shells.
Worker emission and replay await the storage switch.
The Rust lint reported the existing `rtdb-types` `cfg(kani)` warning, the unresolved `rtdb_types::Timestamp::now` disallowed-method entry and the erasure module's Clippy suggestions.

- `rust/crates/reclaim/src/decision.rs` `80855b3c7bcb75e264aad67ca1a0129a9fda69f5`
- `rust/crates/reclaim/src/policy.rs` `46bc56809621362f0d9d7cafb3dc1d6bd287aafd`
- `rust/crates/reclaim/tests/kernel.rs` `378a9abda098e54c55fca010d5e8be482860fc35`
- `verification/rtdb/RTDB/Reclaim` `2d3e1692fb9d10298e6b9e0f5aa1f10d8be7374b`
- `verification/verus/reclaim_kernel` `e81c522fa1cfbc43a3c51b1695903a3f2238a727`
