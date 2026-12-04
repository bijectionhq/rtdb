# W2 local-retained-base-landed

- SHA: `c30746b1dce6d478992f0f17ff364c5902b28da0`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.6
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor c30746b1dc origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w2-allium-compare.py /tmp/r-w2-allium-skills.KwYDwn/allium 'HEAD^'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py default-consumer` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-verify-held-slot.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-replication --features= --lib --test end_to_end -- recovery_open recovery_reopens_a_retained_local_log` (rust): exit 0
  - Tests passed: 9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-verify-held-slot.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-storage --features= --test read_only_log -- local_cursors_resume regional_replay_rechecks ranges_validate the_local_writer_lock` (rust): exit 0
  - Tests passed: 4

Result: PASS
