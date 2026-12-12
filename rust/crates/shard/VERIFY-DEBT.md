# shard-seam slice 2 verification debt

From `rust/`, run the existing fixtures and goldens after the implement-first hold.

- Passive placement and evidence moves: `cargo test --locked -p rtdb-shard --lib multi::passive`, `cargo test --locked -p rtdb-shard --lib owner::passive`, `cargo test --locked -p rtdb-shard --lib multi::reads::certificate`, `cargo test --locked -p rtdb-writer --lib n1_frames_keyring_names_and_units_equal_the_pre_shard_build`, `cargo test --locked -p rtdb-writer --lib n1_writes_nothing_of_the_multi_shard_protocol`, and `cargo test --locked -p rtdb-fold-persisted --lib never_placed_open_admits_the_pinned_schema_identities`.
- From the repository root, run `PATH=/Users/sachaichbiah/.claude/jobs/45919ade/tmp/bin:$PATH dev/lint-vocabulary.sh` and `python3 -B tools/crate-graph/persisted.py --check` with Cargo metadata available.
- Progress and retention monitor moves: `cargo test --locked -p rtdb-shard --lib owner::reads::fresh`, `cargo test --locked -p rtdb-shard --lib owner::monitor::retention`, and `cargo test --locked -p rtdb-shard --lib multi::monitor::grant_vector`.
- Writer lanes, exact replay and lease actor moves: `cargo test --locked -p rtdb-shard --lib multi::actor`, `cargo test --locked -p rtdb-shard --lib multi::tests::executor`, `cargo test --locked -p rtdb-shard --lib multi::tests::tenure_fences`, and `cargo test --locked -p rtdb-shard --lib multi::tests::x9_live`.
- Passive exact metadata replay and archive page planning: `cargo test --locked -p rtdb-shard --lib multi::tests::tenure_fences`, `cargo test --locked -p rtdb-shard --lib multi::reads::certificate`, and `cargo test --locked -p rtdb-writer --lib n1_frames_keyring_names_and_units_equal_the_pre_shard_build`.
