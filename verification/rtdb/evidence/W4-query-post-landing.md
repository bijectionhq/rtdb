# W4 query-post-landing

- SHA: `207b6f649325f0c42194dc91a1898ada149c1158`
- Host: `sachas-mini.home`
- Range: `df9a6a4750fbbd7000a450774e99a4406f9e9606^..207b6f649325f0c42194dc91a1898ada149c1158`
- Worktree changes: none
- free_disk_gib: 70.2
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/cmake/3.31.12/cmake-3.31.12-macos-universal/CMake.app/Contents/bin/cmake --version` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/kernel-wave/r-w4-query/build/r-w4-query-heavy-disk.sh cargo test --locked -p rtdb-query --features= --lib recency_at_cut` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/kernel-wave/r-w4-query/build/r-w4-query-heavy-disk.sh cargo test --locked -p rtdb-query --features= scan -- --skip recency_at_cut --skip erased_under_view` (rust): exit 0
  - Tests passed: 102
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/kernel-wave/r-w4-query/build/r-w4-query-heavy-disk.sh cargo test --locked -p rtdb-query --features= --lib erased_under_view` (rust): exit 0
  - Tests passed: 3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/kernel-wave/r-w4-query/build/r-w4-query-heavy-disk.sh cargo test --locked -p rtdb-query --features= arrow_coalesce_text_lane_projects_selected_run_text_with_offset_and_limit` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/kernel-wave/r-w4-query/build/r-w4-query-heavy-disk.sh cargo test --locked -p rtdb-index --features= visibility` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/kernel-wave/r-w4-query/build/r-w4-query-heavy-disk.sh cargo test --locked -p rtdb-search --features= visibility` (rust): exit 0
  - Tests passed: 5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/kernel-wave/r-w4-query/build/r-w4-query-heavy-disk.sh cargo test --locked -p rtdb-conformance --features= --lib controls` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101
