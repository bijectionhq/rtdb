# W2 shell-transport-profile-landed

- SHA: `9ca4ff9ef01871b05ce80080775b5f03ecdf8068`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 52.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-replication --features= --lib -- admission_only_projects_catalog_publications snapshot_replay::tests::` (rust): exit 0
  - Tests passed: 5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-pg-source --features= resume` (rust): exit 0
  - Tests passed: 3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-format --features= --lib envelope_chained` (rust): exit 0
  - Tests passed: 10
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-storage --features= --lib sealing_byte_path_attests_the_stored_frame_digest_on_append_and_replay` (rust): exit 0
  - Tests passed: 1

Result: PASS
