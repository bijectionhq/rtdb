# W2 position-offset

- SHA: `6cbb797c364ab2f20454f4d1226f4568643c5735`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 39.9
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-types --features= --test proofs journal_positions` (rust): exit 0
  - Tests passed: 5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w2-allium-compare.py /tmp/r-w2-allium-skills.KwYDwn/allium 5796ffcfd2` (.): exit 1

Result: FAIL — command exited 1
