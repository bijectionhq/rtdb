# EG-W1 2-serve-compile

- SHA: `1390dd38d03fb7d20ece34084336d2e230eaf5da`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 27.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 56ae9005210e771c9cd1e31c6b7df55d0cdde73b HEAD -- . ':(exclude)verification/rtdb/evidence/**'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD -- rust/crates/node/src/serving/custody_release/mounted.rs` (.): exit 0

## Targeted compilation

- SHA: `56ae9005210e771c9cd1e31c6b7df55d0cdde73b`
- Worktree changes: none
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-flight-sql --features dst --tests` (rust): exit 0

The landed source comparison above excludes only evidence files.

Result: PASS
