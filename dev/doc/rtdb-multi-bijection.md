# RTDB multi in Bijection

> Superseded by the control-plane cutover (`dev/doc/control-plane-cutover.md`) and Logkeeper [authority specification](https://github.com/bijectionhq/logkeeper/blob/1b70ea771670b4d2bbfd5f5058e2e665fe4edf01/docs/endgame/SPEC-r4-authority.md) (SPEC revision 4): the directory records, directory CAS claims, leases and per-deployment activation described here are deleted. The head register `head/<pool>/<db>` names the writer, location is `route/<cell>/<name>` plus `rank`, and names live in the pool's `name/<pool>/<name>` registers (SPEC r4 §3 and §5.1). Kept as the record of the Bijection mapping.

How the endgame in [`allium/rtdb-multi.allium`](../../allium/rtdb-multi.allium) fits Bijection's hosting infrastructure, and what it lets Bijection retire.
The staging of RTDB itself is [`rtdb-multi-plan.md`](rtdb-multi-plan.md); this page is the Bijection side of the same route.
Paths starting `bijection/` are in the Bijection repository.

## In one sentence

A Bijection deployment becomes an RTDB deployment, and three things collapse into one:

- **The Conductor becomes the RTDB writer.**
  It embeds an RTDB node and holds the deployment it serves.
- **Bijection's cell catalog becomes the RTDB directory.**
- **The commit path moves.**
  It goes through RTDB's per-deployment log on the cell's log servers instead of through the Publication Appliers and the Kafka cell history.

Bijection keeps what is specific to it: the kernel (labels, Cedar, tasks, receipts, branch semantics), Funrun and V8, search, connectors, Big Brain and the relays.
The storage engine, the ordering authority and most of the placement machinery become RTDB's.

## Component by component

| Bijection today | With RTDB multi | Fate |
| --- | --- | --- |
| **Usher**: terminates HTTP and sync connections, finds the serving Conductor | The same role, routing by the RTDB directory and affinity, and also terminating pgwire and Flight SQL for Python and ADBC | **Merged**: Usher is the RTDB gateway, with Bijection's protocols added |
| **Conductor**: claims deployments under a catalog `Placement{epoch, writer}`, hosts the application, owns the transaction, submits writes | Embeds an RTDB node; claiming a deployment is the RTDB claim (directory CAS, seal, recover), and the placement epoch is the RTDB epoch | **Kept**, now the writer; one placement authority instead of two |
| **Publication Appliers ×2 and the MSK Kafka cell history**: one ordered history per cell, guarded changes, receipts, recovery roots, the catalog | Ordering is per deployment, in the writer's resolver, made durable by a quorum append to the log servers; the catalog moves to the directory; recovery roots become RTDB checkpoints and manifests | **Retired** |
| **Cell catalog** (`Place`, `Claim`, `AdmitMember`, `RetireMember`, `SetCellRouting` in `bijection/crates/native_commit/src/catalog.rs`) | Directory records for deployments and members, plus the cell's routing data | **Becomes the directory** (decision 2) |
| **Tiered store, tenant LSM, `tenant_lsm_s3`, recovery archive, physical forks** | RTDB blocks, tries, packs, manifests, the reaper, lineage forks | **Retired** |
| **Flush pool** | Writers flush their own small packs; large flushes and search-segment builds may remain a pool | **Mostly retired** |
| **Compactor pool** (table runs and search) | Compaction jobs on the RTDB worker pool, adopted by the writer through `TriesAdded`; search merges stay | **Becomes the RTDB worker pool** |
| **Search pool** (2 GiB cache, affinity by storage namespace) | Unchanged role; builds from the deployment's change feed and reads RTDB objects; its affinity key is RTDB's storage identity | **Kept** |
| **Funrun** | Unchanged; its scoped reader reads through the Conductor at an exact RTDB basis | **Kept** |
| **`object_cache`** (range cache on the Conductor's NVMe) | RTDB's node-wide fair cache, keyed by immutable object and range | **Replaced** |
| **Cell Controller** (Go, Big Brain): ECS, members, placement, draining, demand metrics | Keeps ECS and capacity, and drives placement through directory CAS; the rendezvous score already exists in Go with shared test vectors | **Kept as the RTDB controller** |
| **DynamoDB key authority** | Implements RTDB's per-deployment data keys and per-epoch storage credentials | **Kept**, behind RTDB's `credentials` interface |
| **Aurora, the Big Brain API, the wake supervisor, relays, file and blob buckets** | Unchanged; a cell parks once every deployment in it is parked and its directory is quiescent | **Kept** |

## Request paths

### Mutation

1. Usher routes the request to the deployment's writer, the Conductor at rank 1.
2. Funrun runs the TypeScript in the Conductor's workspace; interactive transactions stay in Bijection, as in Architecture A of the RTDB architecture proposal.
3. The Conductor's admission produces a finished batch, with `ASSERT`s for read-set validation.
4. The embedded writer resolves it, appends it with one quorum append (about 2–4 ms), and applies it.
5. The Conductor returns the outcome and the basis.

The Kafka append, the Appliers' decision, the pgwire hop to a separate XTDB process and a second fence all leave the commit path.
The lease key in every read set that the `WorldStore` contract uses for "single writer per world" is no longer needed: the writer's epoch already fences the only writer.

The `CommitHostedStaged.v6` Flight action carries the exclusive log cutoff and
SHA-256 of the exact verified receiver clock certificate envelope. A guarded
replica provider must retain this pair through original-log recovery.
The writer seals the cutoff and digest in the record's acceptance stage and derives the guarded log frame from that stage.
The timed acceptance audit requires the frame to repeat the sealed pair and returns the envelope digest with the original voter evidence.
Archive capture records the original stream's digest of each timed entry before opening its payload, so a resealed checkpoint transfer still names the entry its original voters hold.
`verification/multi/lean/TimedEvidenceAudit.lean` proves both rules: the audit reports only the sealed clock evidence, and a resealed copy names its exact original voters while an original append cannot carry a digest.

**Proof checked on 2026-11-23.** Verus 0.2026.11.20.9da409b verified six items and rejected all eleven controls at their intended checks. [Sealed log evidence study](https://github.com/bijectionhq/rtdb/commit/caa85ae0c4495256c4ca03d22839bdcb382622df)
The checked Rust decisions require both log fields or neither, a positive log cutoff at or above the stage cutoff, and a 32-byte digest with at least one nonzero byte.
Audit accepts equal optional pairs, comparing the cutoff and every byte of the digest, and the checked round trip accepts a writer's unchanged timed pair.

**Source inspection.** The resolver writes both fields from one typed cutoff, `enqueue_replica_with` hands the decoded stage's log evidence to `GuardedAppend`, and Logkeeper derives the log frame from it.
The audit calls the checked comparison on the sealed and framed pairs, then takes its reported cutoff and digest from the sealed pair.
Logkeeper validates the raw frame's paired fields on append and recovery.
The Verus correspondence relies on byte preservation in Rust's slice-to-array conversion, Protobuf encoding and deployment sealing, and on exact record selection and digest binding by the certified-range reader.
Receiver certificate verification, clock bounds, and quorum durability remain premises.

Source inspection places the Logkeeper sample under the writer lock after encryption and payload copying, before advancing the log position or sending a replica request.
The ordered log and memory log use the same check under their append locks and support only guards without a log cutoff.
The live upper sample is the clock reading plus one microsecond.
It must be representable, positive, at least the retained staging sample, and strictly below the guarded cutoff.
A supplied log cutoff must be at or after the guarded cutoff.
The append timestamp is the clock reading itself.

When the optional log condition holds, the decision on nonnegative inputs agrees with Bijection's `guardedReplicaAppend` in `PhysicalTiming.lean` for a supported provider.
Bijection's `exclusive_wire_cutoff` Verus law establishes that comparing an integral microsecond sample strictly against the ceiling-converted cutoff preserves the strict comparison in nanoseconds.
The RTDB check takes both cutoffs in microseconds.
Physical acceptance still depends on the installed clock bounds and timely original-quorum durability.

For a strict placed acceptance, `rtdb-multi audit-acceptance` reads one replica offset for the exact installation, database id and log epoch.
It requires a matching write quorum, checks the sealed record against that quorum's digest, and exports the original staging sample, cutoff and append timestamp.
Each log records its own upper clock sample after syncing the original guarded append.
The sample is synced as local metadata before the reply and survives restart and compaction with the exact entry.
Only a sample strictly below the record's log cutoff supplies a vote, including after recovery.
Recovery copies carry the entry without creating observations of the original append.
Recovery keeps a sealed guarded tip on an exact durable commit witness or a timely original quorum from the recorded log roster.
Trimmed or non-responding logs and originals missing samples remain possible voters.
Recovery drops the tip only when those still capable of supplying a timely original vote cannot form the recorded write quorum.
The successor stays closed while the outcome is unknown.
Recovery of a retained guarded tip records its commit on the predecessor quorum before copying the tip to a new ensemble.
An interrupted copy can therefore recover the predecessor's selected outcome while the directory still names that predecessor.
On 2026-11-23 Verus 0.2026.11.20.9da409b checked 12 items in the [guarded-tail recovery area](https://github.com/bijectionhq/rtdb/blob/23cc4ae4a4f4bb3afffc5917e389ca3b23af5855/verification/verus/guarded_tail_recovery/area.json), and all 16 mutations failed at their declared laws.
The checked Rust functions classify sealed and exact probe evidence, count each log slot once, decide the tail, and check the predecessor commit target and threshold.
Source inspection traced log identity and digest binding and the await of predecessor recovery before either destination copy path.
Durable log acknowledgments, authenticated log identity, exact digest equality, single-writer epoch ownership, and valid log clock bounds remain premises.
The raw timed entry binds the original stream, log identities and quorum size across moves and archives.
The audit reports current quorum agreement separately from the original quorum's sync bound.
It can read a retained original sample matching the certified entry even when that log lacks a local commit marker.
Each log in the recorded original roster contributes its earliest positive original sample strictly below the stored cutoff.
The sync bound is the recorded write-quorum-th smallest of those samples and is absent when fewer logs qualify.
The audit also reports its process's rounded clock immediately after establishing quorum agreement.
The audit time includes probe latency and requires bounded clock uncertainty when compared with the writer's sample.

**Proof checked on 2026-11-23.**
Verus 0.2026.11.20.9da409b checked 11 items in the [original sync audit area](https://github.com/bijectionhq/rtdb/blob/23cc4ae4a4f4bb3afffc5917e389ca3b23af5855/verification/verus/original_sync_audit/area.json) over the shipped Logkeeper decisions.
The bound proof covers arbitrary observations for a valid recorded roster and quorum, including duplicate log replies and ties between different logs.
The lookup proofs check exact reply coordinates, original sample admission, and selection of the carried digest for a resealed entry.
All 17 controls failed at their expected laws, covering foreign and duplicate votes, equal and late cutoffs, a later sample from the same log, a weaker quorum, omitted ordering, copy and nonpositive votes, mismatched reply and lookup coordinates, lost carried digest, and missing server sample.

**Source inspection.**
The client supplies the certified entry's roster, quorum and cutoff to the bound calculation and probes original logs using authenticated endpoint identities.
The server computes the retained digest from the selected entry in the requested original stream.
The proof takes log identity and sample provenance, the retained chain's binding to exact bytes, the validity of the recorded origin, and the installed physical clock bounds as premises.

#### Hosted writer handoff

The directory assigns the preferred node for a hosted application.
Logkeeper's sealed stream epoch and the RTDB lease determine which node can commit.
A successor replays through the sealed head before taking writes.
Use `rtdb-multi observe-writer` and `rtdb-multi move-observed-writer` when an operator needs to bind a move to an exact writer observation.

#### Log provenance evidence

On 2026-11-23, TLC 2026.11.19.180144 (`bc1b506`) exhausted 19,954 distinct states of [`LogProvenance`](https://github.com/bijectionhq/rtdb/commit/448ca0d61b4f8f0f737d92e6e016d07a299fd645#diff-1bb14af68d53932db084027342bb3a11e8dfa5c7737a54361eafa17ba6a757a7) for one log stream, two retained entries, three writer epochs and two sample values.
It checked five safety laws covering original-only sync observation, refusal to replace a local original at the same LSN and entry epoch, preservation through compaction, restoration on replay, and exact reports of local provenance and samples.
Nine mutations failed their named laws.
They bypassed overwrite protection, dropped provenance or the sample during compaction or replay, sampled a copy locally, imported its remote sample, resampled a replayed original, or reported a copy as original.
Three witnesses report from a compacted base after restart and cover a sampled original, an original whose frame survived a crash before its sample was persisted, and a moved copy without a sample.
A fourth reports a later-epoch replacement without the superseded original's sample.

Source inspection ties the local marker to `Store::mutate`, which calls `track_sync` for the admitted `AppendObserved` and queues that observation with the append.
`StreamState::overwrite` checks for the observation slot at the matching LSN and entry epoch, including an empty slot before sampling or after a restart.
`DbLog::flush` writes the origin marker with the append, then persists an observation after the append sync only while the same held entry owns the observation slot.
`DbLog::compact` writes both pieces of evidence to the new base and `DbLog::moved` changes payload locations.
`Replay::segment` restores the slot from the frame's origin marker and fills it from the observation frame, and `Store::digest_page` projects both into the exact reply.
A transfer into another log uses the copy path with the receiving log's own provenance.

The model assumes valid framing, successful durable publication of the modeled writes and bases, exact entry identification, and the surrounding authority and digest-read admission checks.
It abstracts the first frame sync and the second observation sync as separate transitions and takes filesystem recovery, clock bounds, cutoff enforcement and quorum selection as premises.

#### Framing decoder evidence

**Proof checked on 2026-11-24.** Verus 0.2026.11.20.9da409b with Rust 1.100.0 and Z3 4.16.0 checked 56 items in the [framing decoder area](../../verification/verus/framing_decoders/area.json).
All 27 mutations failed at their declared laws, including clearing the certification bit on write, on each of the two reads, and at the end of the composed round trip.

The checks cover the shipped source and replica header dispatch, replica frame and envelope mapping, eligible source, replica and log round trips, and fixed retirement bytes.
The protobuf wire traversal checks field keys and lengths, progresses across the complete outer envelope, and bounds group nesting at 100.
Recovery hold detection validates all outer fields before using the presence of a length-delimited field 8.
The log reader checks the declared length against the remaining extent before requesting the body, checks the checksum of the exact body, and decodes that body.
A proper prefix of an encoded frame cannot match a complete record, even when its shorter body could otherwise decode.
A read at a retained location also requires its whole extent to match the declared frame.
The frame writer and located decoder round-trip the whole record, including the certification bit, under the Prost contract.
The sequential reader returns the exact Prost-decoded record on every successful read, including the certification bit.

**Source inspection.** Replay and retained payload lookup call the checked log functions.
The activation writer stores the publication mode in protobuf field 17 of the log record, and replay restores it from that activation or from the compacted snapshot's own mode field.
The mode determines whether publication requires a decision certificate.
`LogProvenance` abstracts retained entry origins and sync samples, and `ActiveLogletReadIndex` abstracts decisions and their quorum installation.
The [Prost contract](../../verification/verus/foreign_contracts/prost.md) is a premise for generated-message behavior, including full consumption, unknown fields and round trips within the supported nesting depth.
Protobuf permits non-minimal varints, valid extra fields and equivalent serializations.
The legacy source flush marker keeps its historical interpretation.
The remaining premises are exact reads, byte-buffer and endian operations, CRC calculation, available encoding capacity and log bodies that fit the u32 length field, and the existing placed-attempt codec and stage validator.
Filesystem durability, application of replayed records to stream state, and the recovery decision to truncate the final segment are outside the decoder proof.
**Authored.** The Prost conformance cases include a wire-tag and reader fixture for both activation modes.
Native execution of those cases remains unverified.

### Query from the application

Funrun reads through the Conductor at the transaction's basis, served from the writer's tail and cache.

### Python, ADBC and Flight SQL

Usher terminates Flight SQL and routes by basis:

- a pinned or historical basis goes to the snapshot tier, on any node with a warm cache and no live index;
- a fresh basis goes to the writer, or to a log-fed subscriber if the deployment is hot.

This replaces Bijection's separate Flight SQL gateway.

#### Hosted write uploads

An installed placed writer can discover `rtdb.owned.DecideHostedStream.v1` through Flight `ListActions` and offer it in the `x-rtdb-owned-write` header on `DoExchange`.
Each `FlightData.data_body` carries one section or one complete Arrow IPC message.
The upload starts with the existing hosted decision prefix through the deadline and any log cutoff, then the primary control groups and the packed fact schedule.
Each scheduled stream carries its relation and IPC byte length followed by its Arrow messages and IPC end marker.
An empty Flight frame seals the upload, and the owner requires clean end of input immediately after that seal.
The upload is limited to 16,384 frames and the existing 64 MiB message limit less 1,024 bytes, including the four-byte fact length accounted for in the unary carrier.
The owner allows 30 seconds to receive the complete upload.
The ordered decision uses the same installed writer proof, custody checks, effect ordinals, refusal alternative and commit receipt as the packed unary action.
An interrupted upload releases its request buffers, and a lost reply to a complete upload uses the original attempt recovery.

### Subscriptions, watches and exports

These read the deployment's log through `subscribe`, the RTDB counterpart of the `WorldStore` `changes` feed.
Convex-style reactivity stays on the writer, which already has the tail.

### Branch review and landing

- A durable branch is an RTDB fork in the same lineage: constant time, sharing the parent's objects.
- A review reads the fork.
- Landing is a commit at head, with the replay's inputs as its read set.
- Private, short-lived workspaces stay in Conductor memory, as today.

### Erasure

RTDB `ERASE` removes visible versions.
Assertion erasure keeps the original position and valid extent so the erased winner continues to shadow.
Each payload needs its own wrapped data key and destructible wrapping capability, including when several assertions belong to one erasure unit.

The local operation broker can stage an assertion envelope under a single-use identity scoped to the original deployment and database id.
It authenticates the wrapped key and sealed body for separate purposes and keeps the wrapping capability out of the general key and archive APIs.
A broker tombstone refuses both further opens and reuse of that stage.
The hosted S3 key service has a distinct object prefix for assertion capabilities.
It refuses versioned custody and uses conditional writes for staging and withdrawal.
The original vault can reconcile its own retirement obligation after source loss. Its commissioned custodian reopens the exact family fence and order, verifies the signed release drains, tombstones the complete vault inventory, and retains its signed settlement for retries.
The installed service still needs an authenticated source-order and release-drain route. A complete erasure report also requires settlements from the configured backup and derivative custodians.
Native ingress, exact ordered placement, current disclosure and the multi-custodian destruction barrier still need to use this envelope before assertion erasure can be offered.
See [the fixed assertion deadline](../../verification/redesign/R7-eraser.md#option-2-assertion-deadline) for the private custody ledger, passive backup frame and deployment obligations.

### Wake

A request for a parked deployment activates it with one directory CAS and one GET of its boot object, about 10–300 ms depending on the cache.
Whole-cell wake works as today, but recovery needs only the directory and object storage: there are no recovery roots and no retained Kafka suffix to replay.

## The `WorldStore` contract on RTDB multi

The contract is `bijection/crates/storage_contracts/src/world.rs`, described in `bijection/llm-wiki/wiki/storage-engine-contract.md`.

| Kernel operation | RTDB multi | Status |
| --- | --- | --- |
| `read(world, at, range)` | A query at a basis: the snapshot tier at or below the checkpoint, the writer or a subscriber above it | Covered |
| `commit` with label-filtered read-set validation and a deadline | A routed transaction with `ASSERT NOT EXISTS` per read range, as `XtdbWorldStore` does today; later a native validation hook in the resolver (Architecture B) | Covered; the native hook is an optimisation |
| `Op::Merge` (`AddI64`, `MaxU64`) evaluated at the commit position | The writer resolves serially, so `UPDATE … SET n = n + k` runs at the commit position | Covered, and simpler than the XTDB adapter's merge at read time |
| `fork(world, rev)` | Lineage fork, constant time | Covered |
| `pin(world, at, until)` | Not yet in the spec: the reaper protects only snapshots shorter than `max_snapshot_lifetime` | Gap 1 |
| `erase(unit)` | `ERASE` removes visible versions | Protected custody and physical erasure remain open |
| `changes(world, after)` | Log `subscribe` above the checkpoint; below it the log has been trimmed | Gap 2 |
| Receipts and lost-response recovery | The idempotency window covers `idempotency_window`; kernel receipts outlive it | Receipts stay kernel keys, unchanged |
| `drop_world` | Deployment deletion, or fork deletion with shared objects transferred | Covered |

## What the spec needs for Bijection

These are recorded as open questions in `rtdb-multi.allium`, to be folded into its rules as they are designed.

1. **Long-lived pins.**
   A deployment record carries pins, each a basis and an expiry.
   The reaper keeps every object reachable from a pinned manifest, and a flush keeps the tail a pin depends on reachable.
   Pinned reviews and Flight readers need this.
2. **A change feed below the checkpoint.**
   A subscriber that falls behind the trim point resumes from blocks, as a scan ordered by system time between two bases, then switches to the log, so exports and watches never see the gap.
3. **Embedding as a supported form.**
   The spec treats a node as a process.
   Bijection needs a node-library contract: a Conductor embeds the writer role, the gateway-to-node RPC becomes an in-process call, and the Conductor's memory budget and NVMe cache are the node's.
4. **Many forks per deployment.**
   Each fork is a directory record of about 300 bytes, with its own log only while active.
   The directory's sizing must count branches, not just deployments.
5. **Label flow at the commit position, natively** (optional).
   An admission hook in the resolver avoids one `ASSERT` per read range on large read sets; this is Architecture B's bounded admission hook.
6. **Search inputs.**
   Search segments are built from the change feed, as today but from a different source, unless search moves into RTDB later.

## What Bijection retires

**Outright** (storage engine and cache), about 82k lines:

| Crate | Lines |
| --- | ---: |
| `tiered_store` | 39k |
| `tenant_lsm` | 29k |
| `storage_format` | 7k |
| `lsm_compaction` | 2.7k |
| `object_cache` | 2.1k |
| `tenant_lsm_s3`, `storage_io`, `remote_storage` | 2.3k |

**In large part** (ordering, recovery, placement and physical branches), to be made precise from the boundary inventory in `storage-engine-contract.md` (about 140 entry points):

- the publication queue, recovery roots and archive, and catalog placement in `native_commit` (111k lines in all, much of it kernel that stays);
- `publication_workers` (12k), `metadata_domain` (20k), and metadata installation and assignment in `native_store_runtime` (11k);
- the physical-fork parts of `branch_engine` and `branch_runtime` (46k together).

**From operations**:

- the Publication Applier service pair;
- MSK Kafka on the commit path (it may stay for CDC sources);
- recovery-root custody;
- the separate XTDB or RTDB service, and its pgwire hop;
- two of the three placement authorities that would otherwise coexist: the catalog placement, the store's `WriterEpoch` and head lease, and RTDB's term.

**Conceptually**, Bijection keeps one fence (the RTDB epoch), one placement record, one log per deployment, one storage format, one cache and one reaper, where today it runs two orderings — the cell's Kafka history and the store's publication queue — each with its own fence and its own garbage collection.

## Commissioning

Hosted gateway, node and reaper roles use signed application and activation log bindings.
The private installation gateway prepares the hosted database id in activation and publishes its certified commissioning cut.
Native backup and recovery use authenticated checkpoint manifests and signed stream history.
See [Hosted Multi](rtdb-multi-writer-driven.md#412-hosted-multi) for runtime configuration and ownership.

## Decisions

1. **Embedded or separate.**
   Embedding the writer in the Conductor gives the largest simplification and the lowest latency: shared placement, no hop.
   It couples Conductor and RTDB release cycles.
   The recommendation is embedded, which phase B1 assumes.
2. **Who owns the directory.**
   Either the RTDB directory becomes Bijection's cell catalog, or Bijection's catalog implements RTDB's `Directory` contract; the Appliers already apply epoch-checked placement and could be the first backend.
   In the end there is exactly one, and the recommendation is the RTDB directory, since RTDB's single-writer safety rests on it.
   Its production backend is DynamoDB, which Bijection already runs for key authority, and its log servers are logkeepers on EC2 with instance-store NVMe, like the Conductor hosts.
3. **Search.**
   Built from the change feed with ownership unchanged, or moved into RTDB later.
4. **Files and blobs.**
   They stay in Bijection's per-tenant buckets; moving them under RTDB's storage roots and reaper is possible and not required.

## One order, sharded resolution, and `Bound`

An installation's appends share one version line.
Today one writer bounds ordering, resolution and its resident set (object storage is elastic); Bijection's `kernel.md` states this ceiling honestly.
RTDB's endgame splits an ordering tier from place-sharded resolvers and storage, with epoch-fenced place handoff and no change to commit order (modeled in [`verification/future/ShardedOrder.tla`](../../verification/future/ShardedOrder.tla)).

`rtdb.store.v1.Append` accepts `Bound { key, delta, min, max }` operations over 64-bit signed big-endian integers (absent key = `0`).
At the append's version, the store adds `delta` and refuses the whole append (`rtdb.store/bound`, mapped to `rtdb.owned/bound` in Bijection) if the sum leaves `[min, max]` or overflows `i64`.
Concurrent `Bound`s on the same key never conflict with each other.
