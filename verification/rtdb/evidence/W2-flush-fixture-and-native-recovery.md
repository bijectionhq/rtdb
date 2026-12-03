# W2 flush-fixture-and-native-recovery

- SHA: `be8445b98c424a92b42901f670d6f19c16fb10cf`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 41.0
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py default-consumer default-writer default-intake` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-replication --features= --lib --test end_to_end -- fold_ recovery admission intake db_op attach offload retire external trim format_floor source_reopen trusted_source_release higher_term_drops_an_inflight_external_writer a_flush_cut_ending_at_an_interactive_transaction` (rust): exit 0
  - Tests passed: 87

Result: PASS
