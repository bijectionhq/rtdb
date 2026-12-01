# Running RTDB simulation and fuzzing

The production Logkeeper simulation runs the real quorum writer, request handlers, and journal codec on a Tokio current-thread runtime with a paused clock.
It uses `LocalListener` for the wire protocol and dedicated temporary directories for the three journals.
Each run can drop commit or activation requests before delivery or lose their replies after the journal has synced them.
The simulated disk fault persists a partial round and makes the journal process stop before acknowledging it.
The replacement replays the original segment from disk.
With a partitioned replica, the writer progresses on a quorum and later repairs the replica after the partition heals.

A run checks that a successor cannot open without the required quorum, that a healthy quorum restores write progress, that the old writer is fenced, and that each journal eventually reads the same committed records in order.
The recorded observations are protocol checkpoints.
The operating system still provides files and sync operations, and replay checks those observations and the failed assertion identity.
The harness does not capture Tokio task polls or operating-system scheduling.

## Replay and campaigns

Run from the repository root.

```sh
cargo build --manifest-path rust/Cargo.toml --locked -p rtdb-logkeeper \
  --features simulation --example production_dst
dst=rust/target/debug/examples/production_dst
"$dst" run 7 > run.json
"$dst" replay run.json
"$dst" corpus rust/crates/logkeeper/tests/fixtures/production-dst.json
"$dst" campaign 0 1000 4 build/dst
```

Reports hold the executable digest, the authored scenario, the ordered observations, and any failed check.
Replay uses the same executable.
It stops at the first differing observation or failure identity.
On a failure, a campaign saves one example per check and recovery fault and exits nonzero.
It also retains scenarios that panic on the scenario thread.
The coverage counts include the observed checkpoints and the combinations that completed.
`production_dst minimize REPORT` tries removing the torn write or partition and simplifying the payload while preserving the failed check.
Add the resulting report's `scenario` to the regression corpus after fixing the failure.

## Coverage-guided checks

From `rust/`, use nightly Rust and `cargo-fuzz`.

```sh
cargo +nightly fuzz run --features fuzzing journal_decoders -- -max_total_time=60 -max_len=4096
cargo +nightly fuzz run --features fuzzing bitemporal_visibility -- -max_total_time=60 -max_len=72
```

`journal_decoders` compares the production streaming and random-access decoders, including check-summed inputs that reach protobuf decoding.
`bitemporal_visibility` compares the emitted rectangles with a point-by-point fold of a generated history of puts, deletes, and erases, including operations with the same system time.
The pull request workflow runs the regression corpus and short fuzzing campaigns.
The scheduled workflow sweeps a new seed range and spends more time on the fuzz targets.

## Whole-cell verification

`cargo test --manifest-path rust/Cargo.toml --locked -p rtdb-multi --test chaos` runs the real gateway, node, directory, journal, and local object store code together.
The cold-recovery test publishes a checkpoint, writes a correction after it, kills the holder, and uses an independent interval model to check SQL results at each historical basis on the replacement.
It also verifies that the replacement can accept a new write.
The interrupted-trim test in the `cell` suite runs its schedule twice against fresh Rust cells.
It loses the directory's response after the directory applies the replica anchor, replaces a journal and the holder, and then loses a second original journal.
The two runs must agree on checkpoint and retained log positions, recovered SQL history, and the results observed after applying the original await token and committing another write.
The scenario gates the directory response explicitly and uses real sockets for the rest of the cell.

```sh
cargo test --manifest-path rust/Cargo.toml --locked -p rtdb-multi --test cell \
  journal_replacement_keeps_acknowledged_history_after_interrupted_trim -- --exact
```

The S3 integration suite covers a combined failure where the successor loses its successful pack-completion response while the old holder's completion is still delayed.
The test verifies that the successor publishes the checkpoint and that releasing the stale upload leaves the recovered pack intact.
