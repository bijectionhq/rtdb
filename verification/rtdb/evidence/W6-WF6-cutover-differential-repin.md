# W6 WF6-cutover-differential-repin

- SHA: `7e68487be72a55b157b60a6a8f7930961e547d9b`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 76.1
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-tenure --features= kernel_actions_match_the_lean_oracle_across_seeded_traces` (rust): exit 0
  - Tests passed: 1

- The dirty status comes from the untracked Lake outputs and the earlier leaf gate evidence. Tracked Rust and fixture inputs match the recorded SHA. The rebase preserved the Lean oracle and fixture.

Result: PASS
