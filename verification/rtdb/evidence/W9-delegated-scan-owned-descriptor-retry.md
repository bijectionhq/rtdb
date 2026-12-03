# W9 delegated-scan-owned-descriptor-retry

- SHA: `5d2409e2c94f048f26fe6de31dfd390ecd71c485`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 38.0
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-query --features= --test scan delegated` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101

Format, Index and Maintenance compiled after support for owned publication descriptors landed in `cf9a7ba012`.
Query stopped before running any tests.

- `context.rs:34` calls the withdrawn `Snapshot::catalog_checkpoint` accessor.
- `read_set.rs:171`, `:192` and `:387` supply one-part receipt and batch names to `table_of`, which expects a schema and table pair.
- `read_set.rs:383` omits the flushed position required by `time_map::lookup`, and `:385` matches the retired `TimeLookup::Flushed` variant.
- `scan.rs:3180`, `:3206` and `:3325` initialize page summaries without `iid_filter`.
