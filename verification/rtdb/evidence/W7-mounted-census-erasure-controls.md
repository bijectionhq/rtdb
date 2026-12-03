# W7 mounted-census-erasure-controls

- SHA: `d55682bc33dc3b6034a683d3a9e3cb49849989d5`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w7-erase/verification/rtdb/run_area.py erase_kernel` (.): exit 0
- Verus `0.2026.11.20.9da409b` and Z3 `4.16.0`.
- The baseline verified every named function and all 19 mutations matched their expected diagnostics.
- The rebase onto `7fc0b05ac9` changed only `rust/crates/types/src/lib.rs`, which is outside the proof area's `#[path]` inputs.

Result: PASS
