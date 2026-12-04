# Verify debt

The owner ordered the full end-to-end implementation first, with build, test and proof deferred to one final pass (2026-12-04).
Each commit that lands behaviour with unrun tests or proofs appends a line here, naming the commit and what the final pass must run.
Until then nothing is built: no `cargo check`, build, test or clippy, and no proof runs; the only per-commit gate is `dev/lint-vocabulary.sh`.
The final pass works through this list at one RTDB and Logkeeper SHA pair and deletes the file when it is empty.

## Standing items

- Clippy `-D warnings` fails outside multi and e2e: crypt `aad.rs:7`, `aad.rs:10`, `key_table.rs:135`, `receiver_clock.rs:132`, `tokens.rs:526`; fold `history.rs:143`; plan `expr.rs:515` (`never_loop`, deny by default); plain warnings in format, index, storage, maintenance, tls and trie (reported by logkeeper-04).
- Joint M4 e2e ×5 and the full `verification/run.py` sweep, at the final SHA pair.
- Bijection-side changes since 6fd9daa92fb (CC-RV-37, CC-RV-40) were reviewed from source only.
- (f) in-writer roll: when (f) lands after API-v1, the `drop_writer` + `wake_locked` in `CellLifecycle::fork_as` (dfeed9e3b8) is replaced by the in-writer roll, so a fork no longer disrupts the parent's in-flight appends; `an_append_in_flight_while_a_fork_rolls_the_parent_is_never_lost` must stay green across that change.

## Per commit

- `66a664fca3` seal_terminal proto: no serving side yet; TERM-v1 adds the service and its tests.
- `test(e2e): a disposed D′'s tombstones hold no name or label` (phase3): run `RUST_MIN_STACK=16777216 cargo test --locked -p rtdb-e2e --test scenarios after_search_a_fork`; the decode expects D′'s root cut to be `ForkCut::DeclaredLoss { lost: parent }`.
- `refactor: the Java compatibility crate is rtdb-compat` (cgmove): not built; run `cargo check --locked -p rtdb-compat -p rtdb-expr -p rtdb-kafka -p rtdb-server --tests` and `cargo test --locked -p rtdb-compat`.
- `refactor(types,compat): Java text and case rules live in rtdb-compat` (cgmove): not built; run `cargo check --locked -p rtdb-types -p rtdb-compat -p rtdb-expr -p rtdb-sql -p rtdb-kafka --tests`, `cargo test --locked -p rtdb-compat --test java_text`, `cargo test --locked -p rtdb-compat java_` and `cargo test --locked -p rtdb-expr --test strings`.
- `tidy(storage): drop the three storage::Log capability flags nothing overrides` (w5-iface): run `cargo check --locked -p rtdb-storage -p rtdb-replication --tests`; nothing was compiled.
- `test(e2e): a handoff, a failover, a restore, a pool move and a drop each end a session's placement` (ROLLDELIV-v2 token scope): run `cargo test -p rtdb-e2e --test scenarios ends_a_sessions_placement`; nothing was compiled. Park and wake are covered by `a_park_and_a_wake_on_the_same_node_end_a_sessions_placement` (23d93249e3); a declared loss, a same-node failover and a pool move back are covered structurally by `a_placement_is_continued_only_at_its_own_head_or_by_a_same_writer_roll` (the placement token commit).
- `test(e2e): an append in flight while a fork rolls the parent is never lost`: run `cargo test -p rtdb-e2e --test scenarios an_append_in_flight_while_a_fork_rolls_the_parent_is_never_lost` (x5); nothing was compiled.
- `tidy(types): delete java_hash_map, which nothing uses` (cgmove): not built; run `cargo check --locked -p rtdb-types --tests`.
- `refactor(types): the legacy SimpleTimeZone rule steps are free functions` (cgmove): not built; run `cargo test --locked -p rtdb-types legacy_zone` and `cargo test --locked -p rtdb-types --test legacy_zone`.
- `refactor(types): the legacy TimeZone rules are public` (cgmove): not built; run `cargo check --locked -p rtdb-types --tests`.
- `refactor(types,compat): LegacyTimeZone lives in rtdb-compat` (cgmove): not built; run `cargo check --locked -p rtdb-types -p rtdb-compat -p rtdb-server --tests`, `cargo test --locked -p rtdb-compat --test legacy_zone` and `cargo test --locked -p rtdb-compat legacy_zone`.
- `tidy(storage): drop the search release checks no caller asks` (w5-iface): run `cargo check --locked -p rtdb-storage --tests`; nothing was compiled.
- `tidy(node): drop the funded serving verbs no attachment serves` (w5-iface): run `cargo check --locked -p rtdb-node -p rtdb-flight-sql --tests`; nothing was compiled.
- `tidy(node,flight-sql): query tokens are not a serving capability` (w5-iface): run `cargo check --locked -p rtdb-node -p rtdb-flight-sql --tests` and `cargo test --locked -p rtdb-flight-sql --test flight v1_contract`; nothing was compiled.
- `fix(node,multi): a placement is bound to the head CAS that installed its writer`: run `cargo test --locked -p rtdb-node --features multi --lib a_placement_is_continued_only_at_its_own_head_or_by_a_same_writer_roll`, `cargo test --locked -p rtdb-node --features multi --lib sql_delivery_continues`, and `cargo test -p rtdb-e2e --test scenarios a_statement_prepared_before_a_handoff_away_and_back_is_not_delivered`; check flight-sql's `dst.rs` and adapter tests for the new `ApplicationPlacement::segment`; nothing was compiled.
- `refactor(node): ranked IVF is a capability an attachment hands out` (w5-iface): run `cargo check --locked -p rtdb-node -p rtdb-flight-sql --tests` (with and without `--features multi,search`) and `cargo test --locked -p rtdb-flight-sql ranked_ivf`; nothing was compiled.
- `refactor(multi): break the cell's references into the process and edge modules`: check `cargo check --locked -p rtdb-multi -p rtdb-pgwire -p rtdb-pg-codec -p rtdb-e2e --tests`, then run `cargo test --locked -p rtdb-multi admin:: peer:: front:: control::` and `cargo test --locked -p rtdb-pgwire capability`; nothing was compiled.
- `refactor(types): TypedRange, a range of entity ids over their order-preserving encoding` (queue item c): run `cargo test --locked -p rtdb-types typed_range`; nothing was compiled.

## Regressions

- flight-sql Store Append returns Internal "Source reader did not advance" (`replication/src/driver/intake.rs`, the `position <= leader.resolver()?.source_position()` checks at the interactive-attachment and physical arms).
  Failing test: `cargo test --locked -p rtdb-flight-sql --test flight store_watch_returns_the_first_touch_and_resumes_across_disjoint_writes` (v1_contract.rs:92, red on main at 4537029fbc).
  Bisect, stopped: last good `69b5ee82a3` (2026-12-03 13:15), first known bad `cdc67305f1` (2026-12-04 06:13), 2233 commits apart; most commits in between do not compile, and some fail the test differently and were skipped.
  Hypothesis: a source-log position change in that window, either `4b1ed0be39` (the provider's retained replay cursor), `c30746b1dc` (local logs reopened with a retained base) or `02f40e6ec3` (uncommitted trim removed from the log port), makes the source reader hand back a position the resolver has already applied, so a plain append after the first reads as not advancing.
  Next step: bisect the replication and storage log commits in that window first; fix with the test red.
  Blocks: no queue item builds on Store Append or on source-reader advance (`replication/src/driver/intake.rs`, the source-log ports) until this is fixed; an item that needs either is flagged to logkeeper-c7 instead.
  Suspects against classic code (`git show --stat` and hunks): `c30746b1dc` touched a classic port, `LocalLog::recover_unsealed_append_tail`, which only `LogOpen::ClassicReplica` reopens reach, and the shared `open_log` body; `4b1ed0be39` (`replication/src/open.rs`, `logs.rs`, `storage/src/log/mod.rs`) and `02f40e6ec3` (the memory log and the generic log port) touched no classic-named arm or port. All three are in the non-Multi engine: `ReplicationDriver` has no Multi caller, and the failing test opens a non-Multi `Node`.
  Resolution: the regression is in non-Multi code (`ReplicationDriver` intake), and deleting non-Multi deployments resolves it by removing that code; the final pass must confirm that Multi's append path (`db/src/multi/pipeline.rs`, `db/src/multi/timed_store.rs`) has no equivalent, by running the ported Store Append and Store Watch cases on a Multi node.
- Disposal pacing and the node clock: checked, no violation found.
  `options.clock` in `db/src/domain/collection.rs` only sets when a Dispose marker fires again (`next_disposal_pass`).
  Pin expiry and condemned-past-deadline are judged by the keeper witness (`witnessed_lower`, collection.rs:446 and :928), and reachability judges every other deletion.
  Not yet tested: a skewed node clock cannot delete early; the final pass may add an e2e case beside `a_dropped_parent_is_reclaimed_around_what_its_live_fork_child_still_reads` (d521f1580b).
- `refactor(db,multi): a lineage position is a cut or a cap, never a basis` (phase3): checked only; run `cargo test --locked -p rtdb-db fork` and `cargo test --locked -p rtdb-multi cell::tests` for the renamed tests.
- `fix(node,multi): a session reads on across a roll on its node`: the e2e scenarios ×5, judged on `no longer holds` and `rtdb/request-cancelled`; the fresh-snapshot-basis retry and the idle-roll key assertion never ran, and the across-roll and park/wake scenarios ran only before the rebase.
- `tidy(config): drop the Classic S3 key preflight` (classic-b): check `cargo check --locked -p rtdb-config --features s3 --tests` and `cargo check --locked -p rtdb-s3 --tests`, then run `cargo test --locked -p rtdb-config --test qualification`; nothing was compiled.
- `fix(node): multi SQL delivery continues onto the attachment a roll reopened`: run `cargo test --locked -p rtdb-node --features multi --lib sql_delivery_continues` (compiled once, its final services fix never ran) and the across-roll e2e scenario ×5.
- `tidy(storage): drop the uncalled classic key-slot accessor` (classic-b): check `cargo check --locked -p rtdb-storage --tests`; nothing was compiled.
- `fix(multi): a fork rolls an expired parent segment before it forks`: run `cargo test -p rtdb-e2e --test scenarios a_fork_of_a_parent_whose_segment_expired_rolls_it_and_forks` and the erasure scenario with its fork child; nothing was compiled.
- `tidy: point stale references at the current paths, and drop what is gone` (phase3): `verification/run.py` was not run. It lost the durable-trie-retirement check, two publication cases whose tests are gone, and ten hashed inputs that no longer exist. The final pass runs `verification/run.py --native-replay`.
- `test(e2e): the planned handoff's time bound reports each phase`: the MEMBER_TTL bound in the handoff scenario failed once under load, unexplained; run the scenarios ×5 and, on a failure, read the phase timeline to decide between a liveness gap and a bound that measures post-handoff work; nothing was compiled.
- `tidy: clear the clippy sites in crypt, fold and plan`: run `cargo clippy --locked -p rtdb-crypt -p rtdb-fold -p rtdb-plan -p rtdb-replication --tests -- -D warnings`, `cargo test --locked -p rtdb-fold history` and the crypt Verus check over `aad.rs`; nothing was compiled.
- `refactor(storage,s3): drop the JVM literal S3 key layout` (classic-b, FORMAT 63): check `cargo check --locked -p rtdb-storage -p rtdb-format --tests`, `-p rtdb-s3 --features versioning --tests`, `-p rtdb-node --features s3 --tests` and `-p rtdb-config --features s3 --tests`; run `cargo test --locked -p rtdb-format --test config the_jvm_literal_s3_layout_is_refused` and `cargo test --locked -p rtdb-format format_floor`; nothing was compiled.
- `refactor(kafka): the HTTP transport leaves Connect's registry for the Kafka client stack` (w2-kafka): not built; run `cargo check --locked -p rtdb-kafka --tests`, `cargo test --locked -p rtdb-kafka http_client` and `cargo test --locked -p rtdb-kafka connect::registry`; the transport tests now build their client from `NativeTls::from_registry` directly, with no keystore path.
- `refactor(search): SearchRuntime's repair queue and resident caches are objects of their own` (w5-qgod): not built; run `cargo check --locked -p rtdb-search -p rtdb-node --tests`, `cargo test --locked -p rtdb-search runtime` and `cargo test --locked -p rtdb-search logical`.
- `refactor(query): a query's tracing is one value on QueryContext` (w5-qgod): not built; run `cargo check --locked -p rtdb-query --tests` and `cargo test --locked -p rtdb-query trace`.
