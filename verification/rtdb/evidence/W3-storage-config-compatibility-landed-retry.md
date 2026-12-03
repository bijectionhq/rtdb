# W3 storage-config-compatibility-landed-retry

- SHA: `53b47406c4b7099dfba63535a068c73c4cb2a948`
- Host: `sachas-mini-2.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 32.8
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized touch rust/crates/types/src/lib.rs rust/crates/temporal/src/lib.rs` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-config --features= --test qualification inventory_recognizes_legacy_and_rooted_collection_settings --verbose` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101

## Compiler diagnostic

Cargo reported unreadable metadata for `idna_adapter`, and the compiler could not load it when compiling `idna`.
The Config regression did not start.
The compiler reported `E0463` for `idna_adapter`.
