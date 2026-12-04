# W9 delegated-scan-format50-private-intermediates

- SHA: `e50e757bd8269065e164ed3b4f75ad6d9a944585`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 33.9
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/rtdb-w9-page-footprint.Qmm2t5/heavy-disk-guard cargo test --locked -p rtdb-query --features= --test scan delegated` (rust): exit 0
  - Tests passed: 4

Result: PASS

The run placed Cargo intermediates in `targets/rtdb-t4/w9-delegated-format50` to avoid the shared artifact failure at `00cbde5c18`.
The delegated predicate, later-erase fallback, definite-refusal and provider-drain cases passed after the read-constructor and Format 50 cutovers.
