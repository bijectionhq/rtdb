# W2 retained-replay-and-conformance-landed

- SHA: `4b1ed0be39b63688cad25c3aa945be75d9f62270`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.7
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor 4b1ed0be39 origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w2-allium-compare.py /tmp/r-w2-allium-skills.KwYDwn/allium 'HEAD^'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py default-consumer` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-verify-held-slot.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-replication --features= --lib recovery_open` (rust): exit 0
  - Tests passed: 8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-verify-held-slot.sh cargo check --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-conformance --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-verify-held-slot.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-conformance --features= --lib iid_rewrite` (rust): exit 0
  - Tests passed: 2

Result: PASS
