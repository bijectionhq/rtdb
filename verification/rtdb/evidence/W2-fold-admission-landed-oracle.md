# W2 fold-admission-landed-oracle

- SHA: `91affc30c931b22f80e9e1187fcc7d7468b48ce3`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.8
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 exe rtdb-oracle --emit fold` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code HEAD -- rust/crates/fold/tests/fixtures/fold.json` (.): exit 1

Result: FAIL — command exited 1

The regenerated and tracked files each contain 4,096 cases.
The `sigma` encoding differs in every case and the other fields match.
The paged catalog cutover in `24b486a822` removed receipt encoding from the Rust digest and adjusted the tracked fixture. The Lean encoder still emits the receipt segment.
The fixture comparison stopped the separate fresh-fixture differential before Cargo and the generated file was restored to the tracked version.
