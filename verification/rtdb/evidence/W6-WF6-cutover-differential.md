# W6 WF6-cutover-differential

- SHA: `80eead12b7504623874f038beb7a313613579e42`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 78.6
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 exe rtdb-oracle --emit writer_session` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code HEAD -- rust/crates/tenure/tests/replay.txt` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-tenure --features= kernel_actions_match_the_lean_oracle_across_seeded_traces` (rust): exit 0
  - Tests passed: 1

- The Lean fixture re-emitted byte for byte. The Rust test matched four checksums over 4,096 cases each: writer effects, exact read-back retry, normalized takeover decisions with redirect targets, and predecessor publication.
- The separate `WF6-cutover-oracle-leaf` gate audited 2,520 declarations and passed the S0 and clock import fences. The dirty status comes from the untracked Lake outputs and that leaf gate evidence.

Result: PASS
