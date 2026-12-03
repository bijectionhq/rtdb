# W9 delegated-scan-native

- SHA: `9459ed0b823e7ebdd66fba12f427b31e078d1371`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 69.1
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-query --features= --test scan delegated` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101

## Compile diagnostic

The Index history-pin expiry calls compiled. The new entity-directory removal left two E0609 references on the assignment in `crates/index/src/trie_catalog/naming.rs:57`, one for `table.directory` and one for `old.directory`.
Index stopped before Query or any delegated-scan fixture ran.
