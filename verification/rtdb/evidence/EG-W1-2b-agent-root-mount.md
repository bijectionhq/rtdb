# EG-W1 2b-agent-root-mount

- SHA: `e496bebb1436d06737125f6805fcf009feb21527`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 36.7
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/heavy-disk-guard cargo test --locked -p rtdb-multi --features=dst --lib the_pool_log_uses_the_shared_parent_root_cache_for_fork_adoption` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/heavy-disk-guard cargo check --locked -p rtdb-e2e --features= --tests` (rust): exit 0
- `gate.py EG-W1 2b-agent-root-mount --range HEAD..HEAD` exited 0 with the two commands above.
- Logkeeper pin: `5645e66cc1181f735c4dd5a41b9376409ceb66b0`.
- The cache test checks the missing-root refusal, then keeper-backed adoption and wake under the same process cache.
- The E2E command verifies the reverse test target compiles.
- Axioms: none.

Result: PASS
