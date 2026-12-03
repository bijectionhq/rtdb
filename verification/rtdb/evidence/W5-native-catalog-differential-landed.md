# W5 native-catalog-differential-landed

- SHA: `8fcbc57daf2fecb36f25d5bbb0d3ecc6e94d705b`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 35.6
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash /tmp/rtdb-w5-fresh-oracles-retry.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-index --features= --lib publish_effects_match_the_lean_catalog_fixture` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-maintenance --features= --lib refinement` (rust): exit 0
  - Tests passed: 2

Result: PASS
