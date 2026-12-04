# W4 query-live-schema-format48-landed

- SHA: `6fb31f238c5d0dccc3b3af674784db0fb3d356f6`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 51.2
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/kernel-wave/r-w4-query/build/r-w4-query-heavy-disk.sh cargo test --locked -p rtdb-query --features= --test scan -- live_catalog delegated --skip a_delegated_predicate_preserves_short_circuit_and_reached_errors` (rust): exit 0
  - Tests passed: 5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/kernel-wave/r-w4-query/build/r-w4-query-heavy-disk.sh cargo test --locked -p rtdb-query --features= --lib -- held_lifetime_lookup recency_at_cut a_sketched_column_sizes_equality_filters_and_equijoins_by_its_distinct_values a_connected_intermediate_keeps_logical_order_and_can_build_on_a_smaller_right_input zero_and_bounded_unknown_inputs_rank_ahead_of_unbounded_unknown_inputs` (rust): exit 0
  - Tests passed: 5

Result: PASS
