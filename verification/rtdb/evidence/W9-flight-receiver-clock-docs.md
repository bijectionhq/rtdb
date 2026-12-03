# W9 flight-receiver-clock-docs

- SHA: `dffa129dce5237f9fbf90d2a3ca35000f56dd1ee`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 30.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n -F 'error::unsupported(super::RECEIVER_CLOCK)' -- rust/crates/flight-sql/src/v1/query.rs` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n -F 'config.take_native_receiver_clock(true)?' -- rust/crates/server/src/runtime.rs` (.): exit 0

Result: PASS
