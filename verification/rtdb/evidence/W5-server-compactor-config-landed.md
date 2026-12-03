# W5 server-compactor-config-landed

- SHA: `53f22f7eaaf573d5d108aeb60e28424ec96b918d`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 28.6
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-server --features multi --test config --test edn -- compactor_config edn_config_ignores_the_retired_nested_compactor_layout_option` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101
