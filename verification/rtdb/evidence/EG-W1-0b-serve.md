# EG-W1 0b-serve

- SHA: `c6a19857ffec8e5871239e542b76ed8980904132`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 47.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 6ddb3f3c41f20afc9fc688bd4e5d72a50e719a13 HEAD -- rust` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD -- rust/crates/node/src/ordered_index/tree.rs` (.): exit 0

## Targeted test

- SHA: `6ddb3f3c41f20afc9fc688bd4e5d72a50e719a13`
- Worktree changes: none
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-node --features multi --lib ordered_replay_overlapped_branch_decode_validates_the_reference` (rust): exit 0
  - Tests passed: 1

The landed comparison above verifies that the complete Rust tree matches the tested SHA.

Result: PASS
