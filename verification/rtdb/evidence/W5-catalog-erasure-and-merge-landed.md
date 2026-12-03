# W5 catalog-erasure-and-merge-landed

- SHA: `48e3898adddc17f1772a692c96cf8451cfb98b0b`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 37.8
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-index --features= --lib -- publish_requires_an_erase_at_its_ordered_catalog_position publish_view_taints_a_resident_file_at_the_erase_cut_before_new_pages horizon_admission_checks_retained_files_at_the_planning_cut every_job_kind` (rust): exit 0
  - Tests passed: 5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-maintenance --features= --lib --test jobs --test drivers --test failures -- erase_mask a_job_ fork manual_compaction_schedules_only_during_a_request cancelling_pending_publication same_time_compaction compaction_heap horizon an_erasure_rewrite_recomputes` (rust): exit 0
  - Tests passed: 30
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area catalog_publish` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w5-post-horizon.1pTNWw/verification/rtdb/run_area.py catalog_publish` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Repr.Catalog.Bounded` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w5-post-horizon.1pTNWw/verification/rtdb/audit_axioms.py --module RTDB.Repr.Catalog.Bounded` (verification/rtdb): exit 0

Result: PASS
