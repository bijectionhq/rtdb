# W3 s3-engine-hold-retirement-native-with-cutover-lock

- SHA: `a41f620105f8d7d0428646598c6c4c47e2822845`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 33.6
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 9e62d70da8e0ef7950f5df059f0c82babe668a56..HEAD -- rust/crates/s3 dev/doc/gc.allium` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-s3 --features=versioning --lib reclamation_removes_only_the_explicit_data_versions_of_the_granted_path` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101
