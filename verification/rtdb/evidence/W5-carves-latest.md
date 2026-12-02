# W5 carves-latest

- SHA: `876007f8cbaa4225babbaf1bb0cc1f1b13e46293`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 144.0
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-index --features= --test catalogs checkpoint` (rust): exit 0
  - Tests passed: 5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-maintenance --features= compact` (rust): exit 0
  - Tests passed: 31
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-replication --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-db --features=dst` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-multi --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-server --features=multi` (rust): exit 0

Result: PASS
