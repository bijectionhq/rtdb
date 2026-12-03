# W3 terminal-after-late-write-preview

- SHA: `e0404e20b5ef5c023faab243e7636d33e30fffb3`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 35.4
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-storage --features=remote --lib terminal -- --skip terminal_retirement_observes_only_unversioned_objects_with_a_strong_tag --skip history_and_terminal_require_exact_positions_and_the_completed_cut` (rust): exit 0
  - Tests passed: 2

Result: PASS

This preview used combined tree `cfddfc0c59f965211826d15371c4587c3dc3c4cb`.
It combines Storage's authenticated terminal and late-write fixture tree `c30f59f33ee20c6c3e299a12f2d36269e8c6bac3` with the W3 disposal transition and W7 paired arm validation.
The exact preview tree is retained locally at `refs/w3-previews/terminal-storage-after-late-write`.

- `ledger_terminal_disposal_requires_the_committed_arm_and_current_epoch` passed.
- `ledger_rejects_an_authenticated_terminal_marker_without_its_arm` passed.

The tested terminal implementation includes these blobs.

- `rust/crates/reclaim/src/disposal.rs` `f38ec11f33545d8db0dc7387ca8cec0101e80334`
- `rust/crates/reclaim/src/erase.rs` `51bea9d602e2b66bd5f9dfdc4a14b4b6f67e2fce`
- `rust/crates/storage/src/reclaim/ledger/authenticated.rs` `12159ee88fe54804f7b2e0f0ead0402cf219b95d`
- `rust/crates/storage/src/reclaim/image.rs` `c040381ac2445f523e38d998f28c75367fc0c0ad`

The coordinated implementation switch and its production entry-point gate are pending.
