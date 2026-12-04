# W9 delegated-scan-read-and-page-law-landed

- SHA: `00cbde5c18d6e9b9f0de66c5e12b74a93825a7bb`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 33.2
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/rtdb-w9-page-footprint.Qmm2t5/heavy-disk-guard cargo test --locked -p rtdb-query --features= --test scan delegated` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101

Query compiled its library.
The scan test build stopped at `crates/query/tests/scan.rs:416:99` because its shared `libbytes-6e54f0da8cd4becd.rlib` artifact had disappeared.
No test case ran.
