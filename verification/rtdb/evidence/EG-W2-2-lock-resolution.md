# EG-W2 2-lock-resolution

- SHA: `699eb04967063de55121c44e5ebefb8af8b04b2b`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env -C rust cargo tree --locked -p rtdb-simulation --features= --edges normal --depth 1` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env -C rust cargo tree --locked -p rtdb-simulation --features=dst --edges normal --depth 1` (.): exit 0

Result: PASS for dependency resolution. Native compilation and simulation replay remain unverified.
