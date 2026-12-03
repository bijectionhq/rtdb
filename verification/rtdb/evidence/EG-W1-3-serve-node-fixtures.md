# EG-W1 3-serve-node-fixtures

- SHA: `02e13daafd42d174f40a301348315b35aa2cdec3`
- Host: `sachas-mini-2.home`
- Worktree changes: none
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code b9f3dde3071563a4fa87c83c9f2c5a7dfe0b51f6 HEAD -- rust/Cargo.lock rust/crates/node/tests/native.rs rust/crates/node/tests/statement.rs rust/crates/node/src/ordered_index rust/crates/node/src/statement.rs rust/crates/query/src/cursor.rs rust/crates/query/src/compiled.rs rust/crates/query/src/runtime_schema.rs rust/crates/columnar/src/memory.rs` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD~3' HEAD -- rust` (.): exit 0

## Targeted preflight

- SHA: `b9f3dde3071563a4fa87c83c9f2c5a7dfe0b51f6`
- Worktree changes: none
- Cargo: `1.98.0-nightly (a335d47ff 2026-06-26)`
- Rustc: `1.98.0-nightly (13f1859f2 2026-06-27)`
- Target: `$HOME/code/kernel-wave/targets/rtdb-t4`
- `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`, `RUST_MIN_STACK=16777216`
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-serve-heavy.yO1Ivk/retry-heavy cargo test --locked -p rtdb-node --features multi --no-fail-fast --test native --test statement -- --exact ordered_index_retires_erased_keys_and_drop_recreate_gets_a_fresh_generation rebuilding_a_missing_ordered_root_preserves_the_incremental_manifest computed_parameter_projection_uses_arrow_arithmetic_and_preserves_nested_payloads prepared_vector_projection_reads_arrow_operands_for_division_comparison_and_text query_rebinding_admits_syntax_in_the_reached_budget_through_plan_admission` (rust): exit 0
  - Two `native` and three `statement` tests passed.

The landed comparison matches both fixtures, their checkpoint and statement paths, and the query and memory accounting inputs explicitly listed above.
The broader Node runtime gate remains open.

Result: PASS for targeted preflight and landed comparison.
