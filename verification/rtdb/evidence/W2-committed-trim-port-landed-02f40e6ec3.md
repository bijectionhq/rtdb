# W2 committed-trim-port-landed

- SHA: `02f40e6ec32dc683048baecb227c6b30868bbc52`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 46.3
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py default-writer default-consumer` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-verify-held-slot.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-replication --features= --lib --test end_to_end -- recovery_open recovery_reopens_a_retained_local_log` (rust): exit 0
  - Tests passed: 10
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-verify-held-slot.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-storage --features= --test log -- memory_tail_drains missing_retained_records` (rust): exit 0
  - Tests passed: 2

Result: PASS
