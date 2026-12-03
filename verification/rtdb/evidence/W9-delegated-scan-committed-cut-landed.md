# W9 delegated-scan-committed-cut-landed

- SHA: `9efb2e0a9964e4e217bae735c8f0749e28058617`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 45.1
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-query --features= --test scan delegated` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101

Cargo compiled Query and ran four integration cases.
The delegated predicate case passed.
The later-erase, definite-refusal and provider-drain cases each panicked at `crates/query/tests/scan.rs:813:111` while looking up `public.docs` in the fixture catalog.
The native harness reported one pass and three failures.
