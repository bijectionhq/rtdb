# W2 fold-paged-catalog-oracle

- SHA: `71bdfc37d7fbfacb49e10f9b3579e040dcfbe8fa`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.3
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 exe rtdb-oracle --emit fold` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code HEAD -- rust/crates/fold/tests/fixtures/fold.json` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-fold --features= differential` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Recovery.Image RTDB.Recovery.Oracle` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w2-fold/verification/rtdb/audit_axioms.py --module RTDB.Recovery.Image --module RTDB.Recovery.Oracle` (verification/rtdb): exit 0

Result: PASS

The outer invocation held one machine semaphore slot and checked the disk floor after acquiring it.
All 4,096 emitted cases matched the tracked fixture byte for byte.
The standalone native differential passed against those cases.
The Lean axiom audit checked 9,692 declarations.
