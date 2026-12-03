# W3 storage-config-compatibility-landed-isolated-profile

- SHA: `53b47406c4b7099dfba63535a068c73c4cb2a948`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.8
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-config --features= --profile w3-config-test --config 'profile.w3-config-test.inherits="dev"' --config profile.w3-config-test.debug=0 --test qualification inventory_recognizes_legacy_and_rooted_collection_settings` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo check --locked -p rtdb-config --features= --profile w3-config-test --config 'profile.w3-config-test.inherits="dev"' --config profile.w3-config-test.debug=0` (rust): exit -15

Result: FAIL — command exited -15

The scoped Config regression passed. The additional Config check was stopped while waiting for disk before Cargo started.
