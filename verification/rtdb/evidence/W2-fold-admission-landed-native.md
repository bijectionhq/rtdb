# W2 fold-admission-landed-native

- SHA: `91affc30c931b22f80e9e1187fcc7d7468b48ce3`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.8
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-fold --features=` (rust): exit 0
  - Tests passed: 39

Result: PASS

The native suite included the fold and install differential against the tracked fixture.
The outer invocation held one machine semaphore slot for the gate and checked the disk floor after acquiring it.
