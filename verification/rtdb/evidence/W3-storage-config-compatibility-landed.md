# W3 storage-config-compatibility-landed

- SHA: `53b47406c4b7099dfba63535a068c73c4cb2a948`
- Host: `sachas-mini-2.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 30.3
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-config --features= --test qualification inventory_recognizes_legacy_and_rooted_collection_settings` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101

## Compiler diagnostic

Temporal could not load `rtdb_types`.
The Config regression did not start.
The compiler reported `E0463` for `rtdb_types`.
