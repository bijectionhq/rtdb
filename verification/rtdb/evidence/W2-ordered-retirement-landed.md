# W2 ordered-retirement-landed

- SHA: `6f1ea55c6dbcb0de6dc270882e0c49008cc3f4ed`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 46.8
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w2-allium-compare.py /tmp/r-w2-allium-skills.KwYDwn/allium 13fc2e96a9` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py default-consumer default-writer default-intake` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-replication --features= --lib --test end_to_end -- db_op higher_term_drops_an_inflight_external_writer recovery source_reopen intake admission fold_ a_flush_cut_ending_at_an_interactive_transaction` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101
