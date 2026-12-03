# W3 garbage-window-retirement-after-index-landed

- SHA: `08bf9a0b59dce78ebe4f272b5d4c07966b9fef5e`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 69.6
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 7c76ef949d..HEAD -- rust/crates/config/src/inventory.rs rust/crates/config/tests/qualification.rs` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import subprocess; assert subprocess.run(["git", "grep", "-q", "garbage_lifetime", "--", "rust"]).returncode == 1'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-config --features= --test qualification inventory_recognizes_rooted_collection_settings_and_reports_removed_ones` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101
