# Clock audit of the kernel crates

The law: no correctness decision depends on a node's local clock.
Expiry, deadlines, pin and hold lifetimes, and condemned-past-deadline are judged by a keeper witness (`witnessed_lower`, the folded witness) or by log position.
The node's clock may pace work (timers, backoff, scheduling, caches) or feed metrics, and nothing else.

`tools/crate-graph/purity.py` found 55 node-clock reads in the kernel crates when this audit started (`storage` 27, `multi` 19, `db` 4, `replication` 2, and one each in `directory`, `logkeeper` and `tx`); the report's seed counted 56, one storage read having gone since.
Lines are as of the commit that adds this file.

## How pacing reads the clock

Pacing, and the monotonic half of a lease, read the runtime's clock, written out as `tokio::time::Instant::now`.
Tests pause and advance it (`#[tokio::test(start_paused = true)]`, `tokio::time::advance`) and so does the simulator, so it is the injected clock for pacing.
`purity.py` counts it as its own category, runtime clock (pacing), with its own allowlist, `tools/crate-graph/runtime-clock.allow`, under the same ratchet: counts only fall, and a new read fails `purity.py --check` until it is recorded there and in the table below.
Certificate validity reads `rtdb_identity::Clock`, which the process root sets to `SystemClock` and the simulator replaces.

## Classification

Kinds:

- **pacing**: decides only when work runs, how long to wait, or how long a cached read answers; a fence, a keeper witness or a refusal decides correctness.
- **metrics**: feeds a timer, a trace or a benchmark.
- **decision**: the outcome depends on the clock's value.
- **lease**: a monotonic bound on an allowance an issuer or a witness already decided; the local clock can only cut it short, and the issuer's settlement wait covers bounded rate drift (verification/kernel/6-erasure.md, `L_KEY` and `GRANT_WINDOW`).

Status:

- **runtime clock**: now reads `tokio::time::Instant::now`, counted in `runtime-clock.allow`.
  A lease's monotonic half reads it too, and its `Instant` is a `tokio::time::Instant` through `query`, `index`, `pgwire`, `node` and `flight-sql`; a paused clock expires it.
- **injected**: now reads an injected `rtdb_identity::Clock`.
- **kept**: still read, and still in `purity.allow`.

| Site | Read | Kind | Why | Status |
| --- | --- | --- | --- | --- |
| `db/src/multi/store_hold.rs:448` | `Instant::now` | lease | Carries the hold's remaining allowance to the transport; the keepers' `upper` decided the allowance (`expires_at - upper`) and that it is above zero. | runtime clock |
| `db/src/multi/store_hold.rs:449` | `SystemTime::now` | lease | The wall half of the same `DeliveryDeadline`, relayed to the gateway; it can only end delivery earlier. | kept: the runtime has no wall clock |
| `db/src/multi/timed_store.rs:125` | `tokio::time::Instant::now` | pacing | Bounds the wait for the Kernel's authorization; every admission is judged again by `admit_timed` on a fresh witness. | runtime clock |
| `log/src/signed_time.rs:49` | `Instant::now` | pacing | When a witness started waiting unfolded, so the writer appends a `Beacon` (`beacon_due`). | runtime clock |
| `directory/src/lib.rs:39` | `SystemTime::now` (`now_ms`) | pacing | Member, keeper-hint and retry-record TTLs in the registers: routing, failover candidacy and the format gate are hints a keeper fence or an install refusal backs (`writer_silent`, `format_gate.rs` module doc). | kept: the registers' TTLs are wall-clock by contract between nodes |
| `log/src/seat_writer.rs` (`Stand::seated`) | `Instant::now` | pacing | When a segment's writer was seated or rolled in place, so the writer reseals one `roll_lead` before its lifetime (`needs_reseal`); lateness is judged by witness (ER-11). | runtime clock |
| `multi/src/agent.rs:124` | `Instant::now` | pacing | A tenancy's last use, for parking an idle database (`watch.rs`). | runtime clock |
| `multi/src/agent.rs:278` | `Instant::now` | pacing | Same. | runtime clock |
| `multi/src/agent.rs:329` | `Instant::now` | pacing | Same. | runtime clock |
| `multi/src/agent.rs:514` | `Instant::now` | pacing | Same, at install. | runtime clock |
| `multi/src/agent/admission.rs:239` | `Instant::now` | pacing | Seeds the activation token buckets. | runtime clock |
| `multi/src/agent/admission.rs:274` | `Instant::now` | pacing | How long an activation may queue. | runtime clock |
| `multi/src/agent/admission.rs:284` | `Instant::now` | pacing | Same deadline, checked per tick. | runtime clock |
| `multi/src/agent/admission.rs:308` | `Instant::now` | pacing | Refills the buckets and ages the unwrap lease. | runtime clock |
| `multi/src/agent/watch.rs:45` | `tokio::time::Instant::now` | pacing | Which databases the writer tick visits now. | runtime clock |
| `multi/src/agent/watch.rs:66` | `tokio::time::Instant::now` | pacing | A database used or appended to is visited a tick later. | runtime clock |
| `multi/src/agent/watch.rs:74` | `tokio::time::Instant::now` | pacing | When a database last appended, so its witness beacon is visited β later. | runtime clock |
| `multi/src/agent/watch.rs:115` | `tokio::time::Instant::now` | pacing | A visited database's next deadline. | runtime clock |
| `cell/src/databases.rs:168` | `Instant::now` | pacing | How long a read of the worker records answers. | runtime clock |
| `cell/src/format_gate.rs:65` | `Instant::now` | pacing | How long a read of the neighbourhood answers the format gate. | runtime clock |
| `multi/src/command.rs:191` | `SystemTime::now` | decision | Certificate validity when the identity is loaded; X.509 is defined on wall time, and a keeper witness is only reachable over TLS. | injected |
| `multi/src/command.rs:199` | `SystemTime::now` | decision | Same, for an issued identity. | injected |
| `multi/src/command.rs:220` | `SystemTime::now` | decision | The standing of a certificate that is never renewed. | injected |
| `multi/src/command.rs:223` | `SystemTime::now` | pacing | When to look at that standing again. | injected |
| `multi/src/command.rs:226` | `SystemTime::now` | decision | The standing again. | injected |
| `cell/src/peer.rs:225` | `SystemTime::now` | decision | A dialled peer's certificate validity. | injected (`Dialer::with_clock`) |
| `cell/src/peer.rs:269` | `SystemTime::now` | decision | An accepted peer's certificate validity. | injected (`peer::serve`) |
| `cell/src/zone_peers.rs:95` | `Instant::now` | pacing | When the zone's peer roster was read. | runtime clock |
| `cell/src/zone_peers.rs:98` | `Instant::now` | pacing | Same, after a failed read. | runtime clock |
| `replication/src/appender.rs:504` | `Utc::now` | pacing | The production `ReplicationClock` the driver is given; it stamps an ordering hint, and `store_clock` holds it above the inherited floor. | kept: it is the injected clock's production source |
| `replication/src/driver/apply.rs:122` | `Instant::now` | metrics | The replica process timer. | kept |
| `storage/src/cache.rs:481` | `Instant::now` | metrics | Scan-range read timing. | kept |
| `storage/src/cache.rs:534` | `Instant::now` | metrics | Same. | kept |
| `storage/src/disk_cache/ranges.rs:306` | `Instant::now` | metrics | Provider read queue trace. | kept |
| `storage/src/disk_cache/ranges.rs:316` | `SystemTime::now` | metrics | Same trace's end stamp. | kept |
| `storage/src/disk_cache/ranges.rs:323` | `Instant::now` | metrics | Fetch timing. | kept |
| `storage/src/log/mod.rs:650` | `tokio::time::Instant::now` | pacing | How long `await_tip` waits. | runtime clock |
| `storage/src/log/read_only.rs:412` | `tokio::time::Instant::now` | pacing | How long a read-only tail polls. | runtime clock |
| `storage/src/log/read_only.rs:420` | `tokio::time::Instant::now` | pacing | Same deadline. | runtime clock |
| `storage/src/object_store.rs:1053` | `Instant::now` | pacing | At most one sweep of the mapped objects a second. | runtime clock |
| `storage/src/publication_batch/segments.rs:23` | `Instant::now` | metrics | `checkpoint-bench` admission wait. | kept |
| `storage/src/publication_batch/segments.rs:101` | `Instant::now` | metrics | `checkpoint-bench` origin. | kept |
| `storage/src/publication_batch/segments.rs:103` | `Instant::now` | metrics | `checkpoint-bench` start. | kept |
| `storage/src/publication_batch/segments.rs:212` | `Instant::now` | metrics | `checkpoint-bench` phase timing. | kept |
| `storage/src/read_lease.rs:44` | `Instant::now` | lease | Converts the lease's cutoffs to a local wakeup for work holding plaintext. | runtime clock |
| `storage/src/read_lease.rs:52` | `Instant::now` | lease | Remaining allowance of the provider cutoff. | runtime clock |
| `storage/src/read_lease.rs:89` | `Instant::now` | lease | Refuses work past the provider cutoff. | runtime clock |
| `storage/src/sealing/delivery.rs:53` | `Instant::now` | lease | Opens a `GRANT_WINDOW` answer window. | runtime clock |
| `storage/src/sealing/delivery.rs:54` | `SystemTime::now` | lease | Its wall half, relayed to the gateway. | kept: the runtime has no wall clock |
| `storage/src/sealing/delivery.rs:65` (×2) | `Instant::now`, `SystemTime::now` | lease | `is_live`: both clocks must still be before the cutoff, so either can only end delivery earlier. | runtime clock; wall half kept |
| `storage/src/sealing/delivery.rs:74` | `Instant::now` | lease | A relayed deadline becomes a local one, capped at `GRANT_WINDOW`. | runtime clock |
| `storage/src/sealing/delivery.rs:76` | `SystemTime::now` | lease | The relayed wall deadline against this host's wall clock; the monotonic `GRANT_WINDOW` cap bounds it whatever the skew. | kept |
| `storage/src/sealing/delivery.rs:409` | `Instant::now` | lease | A unit grant's window. | runtime clock |
| `storage/src/sealing/delivery.rs:410` | `SystemTime::now` | lease | Its wall half. | kept |
| `storage/src/sealing/delivery.rs:573` | `Instant::now` | lease | Limits a release permit to its read lease. | runtime clock |
| `storage/src/sealing/delivery.rs:574` | `SystemTime::now` | lease | Its wall half. | kept |
| `storage/src/sealing/mod.rs:571` | `Instant::now` | lease | The local erasure custody's `PLAINTEXT_DELIVERY_WINDOW` lease. | runtime clock |
| `tx/src/transact/store_clock.rs:46` | `Instant::now` | pacing | How long the ordering turn waits before reporting a clock that has not caught up. | runtime clock |

No read decides an expiry, a deadline, a pin or hold lifetime, or a condemned-past-deadline judgement.
Those are judged by a keeper witness: pins by `FoldMeta::live_pins(witnessed)` (`db/src/domain/collection/root_objects.rs`), condemned files by `condemned_kept` (`db/src/domain/collection.rs`), punctures by `judge_punctures`, and Store holds by the keepers' `upper` (`store_hold.rs`).
Those that need only a bound on now ask Logkeeper's `Clock::bounded_time`, which may reuse an interval within `witness_reuse`, widened at both ends: `witnessed_lower`, `judge_punctures` and the erasure and disposal `within_margin`.
Those whose answer is checked against their own challenge ask a fresh `Clock::witness`: the decision clock, `check_erased_since` and the pin-expiry timer.
Disposal is paced by `options.clock` (`next_disposal_pass`) and decided by reachability.
The certificate checks are the only decisions on a clock, and they read the injected identity clock.

## Tests

- `a_skewed_node_clock_cannot_delete_what_a_disposed_parents_live_fork_child_reads` (`db/src/multi/tests.rs`): a node clock far ahead deletes nothing a live fork child reads.
- `an_expired_pin_on_a_parked_database_lets_its_roots_be_collected_with_no_record_written` (`db/src/multi/tests.rs`): a node clock past a pin's expiry expires nothing.
- `a_disposed_issuers_condemned_file_a_live_child_reaches_is_due_by_erase_by_and_raised_past_it` and `a_puncture_is_late_by_keeper_witnessed_time_and_never_by_the_nodes_clock` (`db/src/multi/tests/erasure.rs`).
- `a_spent_unwrap_pace_refills_on_the_runtime_clock` (`multi/src/agent/admission.rs`) and `a_cached_read_falls_due_on_the_runtime_clock` (`cell/src/format_gate.rs`) run the pacing on a paused runtime clock.
- `a_provider_lease_expires_on_the_runtime_clock` (`storage/src/read_lease.rs`) and `an_answer_window_closes_on_the_runtime_clock` (`storage/src/sealing/delivery.rs`) expire a lease on a paused runtime clock, its wall half still open.

## Left to do

- `directory::now_ms` becomes an injected register clock once the `multi` agent, worker, control plane and relay take one.
