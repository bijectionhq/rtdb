# EG-W1 3-serve-runtime-baseline

- SHA: `511b93929b25262a26c60d4bab4cc772022d03f6`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- Cargo: `1.98.0-nightly (a335d47ff 2026-06-26)`
- Rustc: `1.98.0-nightly (13f1859f2 2026-06-27)`
- Target: `$HOME/code/kernel-wave/targets/rtdb-t4`
- `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`, `RUST_MIN_STACK=16777216`

## Node

- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-serve-heavy.yO1Ivk/retry-heavy cargo test --locked -p rtdb-node --features multi` (rust): exit 101
  - 180 passed and one failed before Cargo stopped at `entity_directory`.
  - The sealed-directory point read attempted to open retired trie metadata.
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-serve-heavy.yO1Ivk/retry-heavy cargo test --locked -p rtdb-node --features multi --no-fail-fast --test explain --test fragments --test history --test native --test resources --test returning --test search --test series --test session --test statement --test vector` (rust): exit 101
  - 300 passed and 14 failed across the remaining integration targets.
  - Failures were in `native` (4), `search` (5), `series` (1) and `statement` (4).

## Flight SQL library

- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-serve-heavy.yO1Ivk/retry-heavy cargo test --locked -p rtdb-flight-sql --features dst --lib --test store_purge_wire` (rust): exit 101
  - 136 passed and one failed in the library target before Cargo reached `store_purge_wire`.
  - `v1::store_only_tests::release_checked_readers_admit_only_the_store_read_actions` found `rtdb.store.v1.ReadWriterHandoff` alongside the four expected actions.

The counts are from Cargo’s individual test-target summaries.

Result: FAIL for the Node and Flight library runtime baseline.
