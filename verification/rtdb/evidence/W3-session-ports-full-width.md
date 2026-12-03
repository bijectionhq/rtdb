# W3 session-ports-full-width

- SHA: `c4d1669ad4b4ce3dd44c33fe6d06809b28e9d858`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 50.7
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-reclaim --features= --test kernel -- session_miss cache_root_blocks shared_child_survives` (rust): exit 0
  - Tests passed: 3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-adapter -p rtdb-storage --features=` (rust): exit 0

Result: PASS

The tested full-width overlay has stable patch ID `08bc01ce07472a237fdb18a442df9b2d5e7d77bd`.
Its `rust/crates/reclaim/tests/kernel.rs` Git blob is `e2cc485cae595b43f578955975023127344f4fc6`.
