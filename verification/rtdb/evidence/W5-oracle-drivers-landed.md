# W5 oracle-drivers-landed

- SHA: `8380b9a3eb43a82e62b5ff9028ddc3fae396ae61`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 37.5
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/w0-heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 exe rtdb-oracle --emit catalog_publish` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/w0-heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 exe rtdb-oracle --emit compaction_heap` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/w0-heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 exe rtdb-oracle --emit compaction_step` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code HEAD -- verification/rtdb/RTDB/Repr/fixtures/catalog.tsv verification/rtdb/RTDB/Repr/fixtures/merge-key.tsv verification/rtdb/RTDB/Repr/fixtures/merge-stream.tsv` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/w0-heavy.sh bash /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/compaction-oracles.sh` (.): exit 0

Result: PASS
