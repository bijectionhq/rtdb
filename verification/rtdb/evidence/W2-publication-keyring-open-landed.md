# W2 publication-keyring-open-landed

- SHA: `7763df07c0747463f7ef2b5b320af49ff0ab82ab`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 67.2
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py default-consumer default-writer default-intake` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-replication --features= --lib -- recovery_open_requires_the_authenticated_time_and_complete_catalog_cut recovery_kafka_certifies_external_resume` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101
