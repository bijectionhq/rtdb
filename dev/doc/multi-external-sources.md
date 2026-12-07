# External sources on RTDB

Status: implemented per Pass F (`dev/doc/source.allium`, `allium/rtdb-multi.allium`).

External sources feed an RTDB database through its own writer via the writer-declared `rtdb-tx::ingest` port and the closed `Request::Source` family on `decide_kernel`.
No second writer, no JVM runtime configuration, no dead-letter queue, and no bypass of `decide_kernel` exist.

## Requirements

1. Exactly-once ingest: each batch's rows, payload-free quarantine records, optional `FrontierFixed`, and inclusive cursor advance commit atomically in one log record via `Request::Source`.
2. Folded source state: the binding, frontier, cursor, replay boundary, reinstatement set, lease high-water mark, and pending lease releases live in `rtdb-source-state::SourceRegister` inside `FoldMeta`.
3. Single writer authority: ingest runs inside the database's own writer serving region and nowhere else.
4. Ordinary rows: ingested rows receive keyed IIDs at ingest and participate in erasure, compaction, forks, and restores like every other row.

## Architecture and crate boundaries

- `rtdb-source-state` (`Foundation`): pure persisted source values — `SourceKindId` (`Postgres` | `Kafka`), `CredentialRef`, `Tier`, `Mark`, `Lane`, `LaneCursor`, `UpstreamId`, `Position`, `Cursor`, `Frontier`, `FrontierFixed`, `SourcePhase`, `DecodeEnvironment`, `RefusalPolicy`, `ApplyStatus`, `Evidence`, `HaltedReason`, `UpstreamLease`, `PendingRelease`, sealed `SourceBinding::{Owned, Inherited}`, `SourceSection`, and `SourceRegister`.
- `rtdb-record-decode` (`Foundation`): pure synchronous exact value admission (`admit`), locale-free `TimestampFormat`, typed `Refusal`, and Avro/JSON/Protobuf/primitive decoders.
- `rtdb-pg-codec::source_value` (`Foundation`): exact PostgreSQL column decoding with schema-qualified `DecodeEnvironment::text_types` opt-in; OID 16384 is never decoded as Transit.
- `rtdb-outbound` (`Storage and log`): `NonZeroTimeout`, `EgressPolicy` / `Destination` (checking hostnames and resolved socket addresses), verified rustls `TransportSecurity::{VerifiedTls, Plaintext}` (no `SslMode::Prefer`, no OpenSSL, no `webpki_roots`), rustls `HttpClient`, and the `TokenSource` OAuth 2.0 Monitor Object on an injected `Monotonic` clock.
- `rtdb-tx::ingest` (`Write path`): writer-declared contract (`IngestPort`, `IngestBatch`, `IngestRow`, `QuarantineRow`, `SourceWrite`, sealed `CommittedThrough`, `SourceRuntime`, `SourceRunHandle`, `SourceStatusView`, `UnrunnableReason`, Amendment 9 `source_refusal`).
- `rtdb-source` (`Ingestion`): closed immutable `SourceKinds` registry, `SourceSupervisor` Active Object (sole retry owner), per-site fault classifier and closed `UpstreamOutage`, single pure `owes_snapshot` helper, `SourceStatus` Monitor Object, `Mirror` and closed `RowTransform`s, `SecretVaultCredentials` over `rtdb-keys::secret_vault::SecretVault`, and head-free `LeaseRelease`.
- `rtdb-source-postgres` (`Ingestion`): passive PostgreSQL snapshot and `pgoutput` adapter over `rtdb-outbound` and `rtdb-source`; never depends on `rtdb-tx` or `rtdb-unit-store`.
- `rtdb-source-kafka` (`Ingestion`): passive pure-Rust fetch-only Kafka wire client (manual assignment of all partitions, `SCRAM-SHA-256`/`512`, `OAUTHBEARER`, Castagnoli CRC32C, Gzip/Snappy/LZ4/Zstd) and immutable-only Schema Registry client over `rtdb-outbound` and `rtdb-source`; never depends on `rtdb-tx` or `rtdb-unit-store`.
- `rtdb-source-import` (`Roots`): offline CLI converting legacy JVM `.properties`, JAAS, JKS/PKCS12 keystores, `SimpleDateFormat` patterns, and Kafka Connect / Postgres configs into native RTDB settings and credentials.

## Cursor, frontier, and phase

Every `Cursor` carries its `UpstreamId` and a map from `Lane` (`Lane::Single` for Postgres, `Lane::Partition(i32)` for Kafka) to an inclusive `LaneCursor` (`Unread` | `Through(Mark)`).
Admission accepts a position iff its `UpstreamId` matches and `position.mark > through` (or the lane is `Unread`).
Advancing merges lanes monotonically via `max` and refuses cross-upstream merges.

Every from-start binding starts with an unfixed frontier and fixes `FrontierFixed { upstream, frontier }` atomically with its first batch.
Row-bearing or quarantine-bearing batches arriving while the frontier is unfixed are refused with `rtdb/source-frontier` (`NOT_APPLIED`).
`Frontier::phase(&Position)` derives `Snapshot` vs `Stream` exclusively from `position.mark < lane_frontier.high_water`, never from `Mark::tier`.

## Supervision, faults, and acknowledgement

One `SourceSupervisor` Active Object runs per bound database inside the writer's serving region.
Adapters (`UpstreamReader`) are passive and hold no clocks, sleeps, or retry loops.

Every batch commits through `IngestPort::ingest` -> `Request::Source(SourceStep::Ingest)` -> `decide_kernel`.
The writer returns `Ingested::Committed` or `Ingested::AlreadyIngested`, both carrying the sealed `CommittedThrough` token constructible only inside `rtdb-tx::ingest`.
`SourceSupervisor` acknowledges upstream strictly through `CommittedThrough` (PostgreSQL `StandbyStatusUpdate`; Kafka fetch loop uses manual seek without consumer-group offset commits).
On cancellation, `SourceSupervisor` performs one best-effort final acknowledge bounded by `final_ack_deadline`.

Per-site fault classification maps every failure to a sealed `SourceFault`:
- `Transient(Evidence)` (the default for unrecognised errors): retries with deterministic jittered exponential backoff over injected `Monotonic` and `Entropy`, transitioning `SourceStatus` to `Degraded` and recording an incident after `degraded_after`; never folds a durable halt.
- Binding-intrinsic faults (`Misconfigured`, `Unauthorized`, `MissingResource`, `UpstreamBehind`, `UpstreamChanged`, `Protocol`, and `Refused` under `RefusalPolicy::Halt`): fold durable `OwnedBindingState::Halted(HaltedReason)` through `Request::Source(SourceStep::Halt)` carrying typed `Evidence { site, detail }` with no upstream message text.
  SQLSTATE `42501` and HTTP `401`/`403` classify as `Unauthorized` at every site.
  A halt with a stale `bound_at` is refused (`rtdb/source-rebound`) and folds nothing.
- Uninstalled kind (`UnrunnableReason::KindNotInstalled`): node-local condition recorded in `SourceStatus` and `IncidentSink` without retrying or halting the binding.

## Value admission and quarantine

Decoders and mappers are pure synchronous functions over the binding's folded `DecodeEnvironment` (default timezone, closed WHATWG charset, reader schema policy, schema-qualified Postgres `text_types`).
Under `RefusalPolicy::Halt`, a value-admission refusal folds `Halted(HaltedReason::Refused(RefusalSummary))` with `ApplyStatus::NotApplied`.
Under `RefusalPolicy::Quarantine`, a refused record stages a payload-free `QuarantineRow` (upstream, lane, mark, refusal code, field path, target table, upstream type — zero payload bytes) written atomically into `rtdb_source.refused` in the same record as the cursor advance.
Because quarantine rows hold no payload, RTDB erasure never needs to rewrite them, and a quarantined upstream record deleted by upstream retention before a later rebind is unrecoverable.

## Replay over erases and re-decoding

Within one binding (`bound_at`), redelivered batches trim by the inclusive folded cursor without re-decoding committed records.
Re-decoding an upstream range occurs only under a new `bound_at` (after rebind or restart) using the running build's decoder and mapper semantics.

Each erase ledger entry records the issuer's `Cursor` at the erase, and `SourceRegister::replay_below` retains the furthest cursor reached per `UpstreamId`.
- Snapshot-phase puts are dropped when any lineage erase removed the entity (by keyed IID or `ErasePredicate`) and that erase is not in `SourceRegister::reinstated`.
- Stream-phase puts reinstated after an erase record those erases in `SourceRegister::reinstated` so later snapshots keep the re-inserted entity.
- Stream-phase puts below `replay_below` are dropped when matched by an erase whose recorded cursor covers or is incomparable with the row's position (`Cursor::covers_or_incomparable` fails closed).

## Upstream leases and parked wake probes

PostgreSQL slot names derive deterministically from `(database_id, lease_generation)` as `rtdb_<hex(database_id)>_<gen>`.
`SourceRegister::lease_generation_high_water` strictly increases on every fresh lease and outlives `Unbind` and `LeaseReleased`.
When a binding with a lease is unbound or replaced, `SourceBinding::release()` constructs a `PendingRelease { kind, lease, credential }` (carrying no binding settings) and inserts it into `pending_releases`.

Pass C's `DueRunner` derives `DuePurpose::LeaseRelease(Release::Superseded(..))` for `pending_releases` (firing unconditionally) and `DuePurpose::LeaseRelease(Release::AtEnd(..))` for the active binding's lease only under `Disposition::Ended(EndDisposition::Dropped)` (gated on `End::Dropped` by `DueRunner`).
`SourceKinds::release(&PendingRelease)` reads no head, never wakes the database, treats an absent slot as `AlreadyGone` (`Done`), and treats `55006` (active slot) as `StillHeld` under `DueRunner`'s backoff.
While a writer serves, `IngestPort::lease_released(generation)` clears the entry via `Request::Source(SourceStep::LeaseReleased)`.

When a database is parked with a runnable binding, `DueRunner`'s source-watch sampler calls `SourceKinds::probe(binding, cursor)` without reading a head.
`SourceKinds::probe` reads the same pure `owes_snapshot` function that M9 restart uses: if the kind's snapshot is unresumable (`Postgres`) and `owes_snapshot` is true, it answers `Pending` immediately without contacting upstream.
Otherwise it performs a stateless peek (`pg_logical_slot_peek_binary_changes(..., 1)` for Postgres; per-lane `ListOffsets` high-water comparison for Kafka), returning `Pending`, `Quiet`, or closed `UpstreamOutage`.

## Fork and restore

- **Fork**: `SourceRegister::fork_for_child()` projects every owned binding into `SourceBinding::Inherited` carrying no settings, no credential, and no lease, clears `pending_releases`, resets `lease_generation_high_water` to zero, and retains `replay_below` and `reinstated`.
  A fork child never runs or releases its parent's source.
- **Restore**: `SourceSection::Rewind` transitions an owned binding to `OwnedBindingState::Rewound`, keeping its cursor, `replay_below`, `lease_generation_high_water`, and `pending_releases` intact until rebound explicitly.

## Refusals (Amendment 9)

Every source refusal carries typed `apply_status` (`NOT_APPLIED` or `MAY_HAVE_APPLIED`):
- `rtdb/source-frontier`: row- or quarantine-bearing batch submitted while the frontier is unfixed, or duplicate `FrontierFixed`.
- `rtdb/source-upstream-mismatch`: cross-upstream cursor or position merge/admission.
- `rtdb/source-not-owner`: foreign database owner on bind or unbind.
- `rtdb/source-not-running`: ingest or restart when no owned `Running` binding exists.
- `rtdb/source-rebound`: ingest, restart, or halt naming a stale `bound_at`.
- `rtdb/source-kind`: source kind not installed on the node.
- `rtdb/source-misconfigured`: invalid kind settings or mapper configuration.
- `rtdb/source-overflow`, `rtdb/source-precision-loss`, `rtdb/source-invalid-utf8`, `rtdb/source-invalid-charset`, `rtdb/source-invalid-timestamp`, `rtdb/source-invalid-decimal`, `rtdb/source-invalid-default`, `rtdb/source-unmapped-type`, `rtdb/source-missing-id`, `rtdb/source-missing-timestamp`, `rtdb/source-schema-mismatch`, `rtdb/source-cast-failed`, `rtdb/source-invalid-field`, `rtdb/source-null-not-allowed`, `rtdb/source-size-limit`: closed value-admission refusal codes.
