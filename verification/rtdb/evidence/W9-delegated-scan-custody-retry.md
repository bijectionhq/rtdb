# W9 delegated-scan-custody-retry

- SHA: `152029c44513053bbf045c29c2a19dc9816bd00a`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 73.2
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-query --features= --test scan delegated` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101

Cargo passed the previous Index errors and stopped in Maintenance.

- `key_tables.rs:76` clones publication descriptors before calling `ObjectRef::try_from`, which takes a borrowed descriptor.
- `merge.rs:683` asks the partition snapshot for the withdrawn `catalog_checkpoint` method when opening a compaction view.
