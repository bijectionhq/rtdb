# W5 server-compactor-config-after-directory-landed

- SHA: `f7622321a7753886413f2f79dfa3cecf563cf22e`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 46.8
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh cargo test --locked -p rtdb-server --features multi --test config --test edn -- compactor_config edn_config_ignores_the_retired_nested_compactor_layout_option` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101
