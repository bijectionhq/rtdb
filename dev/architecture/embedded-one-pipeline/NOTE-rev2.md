# Embedded RTDB on WriterCore, revision 2

Use one ordered decision, append, acknowledgement, fold, capture and replay pipeline for hosted and embedded RTDB.
Embedded composes the same solitary Home and WriterCore over volatile media and drives it on the caller's task.
Introduce the shared seams while the old engine still serves, then switch the complete embedded assembly and delete its superseded state in dependency order.
This is a design pass with no implementation or measurements.

RTDB citations are relative to the repository at `c648d75b3e3a4ba460231d8eb1b3fe613cf49fc6`.
Bijection citations use `21bceb8d94e426dddd894b2351d7911bf7cc6048`. Paths starting with `crates/store/` refer to that tree.
Logkeeper citations use RTDB's pin `09bcf49c18abb145adbd14912f952c9ed2fede3d` (`Cargo.toml:91–97`).
This revision incorporates [the first review](REVIEW-1.md), the adopted N = 1 note at `~/.claude/jobs/45919ade/tmp/design-n1/NOTE-final.md:134–223,225–283,331–365`, and the Bijection decisions in `implementation/designs/embedded-one-pipeline/BIJECTION-ANSWERS.md:3–6`.

## 1. Media, authority, and passive progress

| Seam | Current implementation and required change |
| --- | --- |
| Store | `FsBlobStore` stages and syncs files. Use the existing `MemoryBlobStore` implementation of the blob, inventory, hold and retirement contracts with the existing `RegisterSpace`/`RegisterStore` and `UnitStore` assembly. There is no need for a new `rtdb-store-mem` crate. Give the local family separate object, register and key namespaces with a shared accounting boundary. Audit actual paths for RAM-only staging and spill. `StagePayload::File` goes to the filesystem even in the current RAM provider, and unit publication and scratch can do blocking file work. Route all reached operations to owned RAM bytes or return a typed resource refusal on exhaustion. (`rust/crates/store-fs/src/blob_store.rs:142–179,276–331,582–616`, `rust/crates/blob/src/memory.rs:56–97,149–225,280–292,341–439`, `rust/crates/store/src/register.rs:490–539`, `rust/crates/host/src/memory.rs:77–93`, `rust/crates/unit-store/src/memory.rs:24–41`, `rust/crates/unit-store/src/publication.rs:306–333`, `rust/crates/scratch/src/lib.rs:243–270`.) |
| RTDB log | Retain the concrete `SegmentLog`, canonical protected frames and fold. The opener takes a recovered seat, epoch, head, root and tail. The log checks frame/group budgets, acknowledges a contiguous prefix and distinguishes a definite refusal from partial send. Use the existing `DatabaseLog::over`/`PoolLog::over` roles, with an admitted `Writer` returned by `Heads` and the real `HeadReads`, `SegmentReads`, `Maintenance` and `Clock` contracts. Preserve epoch, stream mapping, witnessed interval, ack validation, checkpoint, covered trim and readback. Acknowledgement attests to the live instance's retained prefix. Its custody ends with the instance. (`rust/crates/writer/src/pipeline.rs:295–305,365–375`, `rust/crates/writer/src/opener.rs:281–344`, `rust/crates/writer/src/pipeline/seat.rs:311–337`, `rust/crates/log/src/database_scope.rs:43–62,135–142`, `rust/crates/log/src/segment_log.rs:545–566,584–624,655–725`, Logkeeper `contract/src/roles.rs:126,199,218,354,426,450`.) |
| Logkeeper | `rtdb_log::memory::in_process` removes sockets and uses controllable witnesses, but opens a temp-directory `SegmentStore` whose WAL has a worker. Logkeeper's `MemoryKeepers` uses real segments and a RAM WAL but is a test provider that can yield, and its `MemoryLog` is a reference model. The regular client spawns writer and keeper lanes. The Logkeeper owner needs to factor the actual client/keeper commit and apply steps into a supported inline provider using RAM heads, segments, WAL and keys, local identity and witnessed time. Demand the same epoch, bounds, contiguous-ack and claim/reconcile checks from that provider. An RTDB owner count of one does not specify Logkeeper quorum or signer trust. A testkeeper, dummy witness, assembled memory host, or stripped-down RTDB log cannot satisfy the production interface. (`rust/crates/log/Cargo.toml:9–10,19–28`, `rust/crates/log/src/memory.rs:68–89,173–206,228–282,334–418`, `rust/crates/host/src/memory.rs:151–167`, and Logkeeper `keeper/src/store.rs:91–138`, `keeper/src/store/commit.rs:94–125`, `keeper/src/core/mod.rs:180–245`, `testkit/src/memory.rs:21–57,125–152,510–538`, `testkit/src/reference/mod.rs:1–3,32–67`, `src/writer.rs:355–372`, `src/writer/lanes.rs:18–56`.) |
| Driver and authority | Extract passive owner operations under the active hosted loop. The passive owner owns transient prepare/apply state and publishes complete captures after ack. The hosted loop keeps mailbox, scheduling and batching. In local assembly the caller owns the operation through completion. Home owns sequencing and the one reservation book, the family authority owns the claim and membership fence, and the media own bytes. Feed progress monitors may await a later caller decision. Opening, submitting, reading a ready cut, reclaiming and closing need no detached task, runtime, network, OS worker or timer. Explicit pump calls drive mandatory due work. (`rust/crates/writer/src/pipeline/writer.rs:941–971,1429–1455,1698–1741,1974–1981,3035–3099`, `rust/crates/database/src/replica.rs:190–212`, `.claude/skills/rtdb-object-boundaries/SKILL.md:9–41`.) |

### Graph and N = 1 prerequisites

The current Database serving band permits normal dependencies on lower Write path, Index and Storage and log crates but singles out `embedded` as Foundation-only.
The downward writer edge and the same-band database edge both fail today.
Upward dev edges fail even when their use is a fixture.
See `dev/architecture/README.md:172–199,260–272`, `tools/crate-graph/ideal.py:18–55,77–101,126–166` and `rust/crates/embedded/Cargo.toml:9–21`.

Make a named graph amendment before introducing the edges.
Keep `embedded` in Database serving as a composition entry, keep common capture, query and token code in `database`, and keep writer operations below both.
Authorize `embedded -> database` for the serving entry and `embedded -> shard, writer` for solitary composition and passive owner authority.
Name the downward volatile-provider dependencies at their actual use sites: `blob`, `store`, `keys`, `unit-store`, `log` and, where assembly constructs the RAM spill provider, `scratch`.
Pass provider handles through the existing ports, keeping erasure/retention operations in their existing owners and no reverse edge from either shared serving or writer.
Keep all other embedded edge restrictions, especially adapters, hosts, cloud providers and the reverse direction.
Compose integration fixtures in `embedded`, `conformance` or `host`. Writer tests exercise their own operations with the plane double.
Move the Adapter API's engine-backed purge check to an allowed caller using its public codec and retain independent codec unit tests in Adapter API (`rust/crates/adapter-api/Cargo.toml:28–39`, `rust/crates/adapter-api/src/typed/purge.rs:198–209`, `rust/crates/conformance/Cargo.toml:9–20`).

Production opening waits for B6's real solitary Home, then B1b's inline sequencer, and C9's single book at reserve, admit/check, finish, and restore fencing together.
Use `Registration::Never` with no remote coordination and in-memory reservations, following the adopted N = 1 predicates and transition laws.
The present opener defaults to `NoPlane`, which refuses starting a runtime, and `ShardPlane::turns` currently selects writer-local authority without a runtime.
Neither path is a production stepping stone for embedded.
Phase D removes `NoPlane` from production under its own prerequisites while writer's isolated tests retain the double.
The hosted `Registration::Never` byte and operation-count oracle starts before any shared extraction.
See `rust/crates/writer/src/opener.rs:320–344`, `rust/crates/writer/src/multi/plane.rs:391–394`, `rust/crates/writer/src/pipeline.rs:321–326`, `rust/crates/writer/src/pipeline/turns.rs:107–131,285–298`, `rust/crates/shard/src/plane.rs:293–298` and N = 1 note:147–149,169–183,195–196,215–223,225–283.

### First-poll capture and delivery

The shared read body must take an admitted capture and a delivery guard before its first production use in embedded.
Today even an exact resident read calls `admit_replica_read`, which asks the writer mailbox for masks after looking up the in-force floor.
Bijection polls once under its lifecycle lock and treats suspension as an error.
See `rust/crates/database/src/serving.rs:680–702`, `rust/crates/database/src/read.rs:133–174`, `rust/crates/writer/src/pipeline/writer/ports.rs:862–865`, `rust/crates/writer/src/pipeline/writer.rs:1219–1223` and Bijection `bijection/crates/store_embedded/src/read.rs:248–266`.

Extract the common read entry below the handle, using one capture operation that admits database, caller scope, selected version, signed floor, current family mask, incarnation and retained objects together.
Use the same cut, census, query, token and read-budget operations and the same final delivery checks for both drivers.
The hosted capture gets authority through the hosted driver and keeps follower waits where applicable.
The local capture is admitted by the same owner/family serialization as writes, pins the precise roots and current mask, and either holds admission through delivery or rechecks the live mask, floor and scope under a delivery lease.
An erase, drop or restore can take effect before the read is captured or after delivery, or invalidate the in-flight answer. A stale mask can never deliver plaintext.
Token issuance and held-answer custody must commit under that admission or be abandoned without returning a token.
The local ready path must be first-poll complete through the actual Store calls for head, exact, census resume, ordinary and held-answer redemption, indexed registration, and typed errors.
Require every local provider reached by those operations to complete inline, including token keys and capture/delivery checks.
Keep the real lock through delivery in Bijection, with no runtime, network or blocking spill.
A synchronous local entry may expose the result directly once that property holds.
See the query and delivery sites at `rust/crates/database/src/serving.rs:236–257,562–607,712–749,877–919` and the existing post-hydration held-answer recheck at `rust/crates/embedded/src/memory.rs:375–407`.

## 2. Coordinates, time, local evidence and tokens

| Contract | Cutover design |
| --- | --- |
| Coordinates and birth | Store uses published **database versions** for its positions and event ordinals within each version. Home **LSN** locates authenticated frames and identifies the marker for a restore incarnation. Obtain both from the signed home placement/frame and common version lookup. Never cast one to the other. Created genesis is the first native cut at version/LSN 1. For a fork, authenticate the exact parent database, version, home LSN, recorded time, root and optional filter. Materialize or pin the dirty retained selection inline through that cut. Expose the child's actual signed birth version and its in-force floor, independent of the parent's requested position. This works for filtered births, whose canonical frame need not share the parent coordinate. No synthetic cut 0 or parent-frame numbering in the child. The empty database remains readable immediately at its actual genesis. Use the engine event ordinal and partial-consumption rule on the new line for cursor/feed receipts. (`rust/crates/embedded/src/memory.rs:203–243,274–305,709–756`, `rust/crates/typed/src/changes.rs:18–45`, `rust/crates/tx/src/log_entry.rs:96–139`, `rust/crates/writer/src/pipeline/fork.rs:160–177,294–328,419–453`, Bijection `bijection/crates/store_embedded/src/lib.rs:220–257` and `bijection/crates/store_embedded/src/lifecycle.rs:786–823`.) |
| Exact restore and floor | Factor one admitted exact-cap path out of the signed cut lookup and restore fold. Accept a cut at or above the in-force signed restorable floor if it belongs to the branch and is still admitted. Check requested identity, version, home LSN and recorded time, recheck under the owner/family fence, and obtain a keeper-authenticated local opening or admitted inherited birth/floor proof. Resolve through the exact version, including at the floor or a dirty cap between catalog publications. Build the covering root inline and apply the exact cap with the current masks, monotone generation floors, clearance and deadline reconciliation. Below floor is a typed `CutRetired`. An undone, wrong-branch or future cut has its typed result. A timestamp lookup can never round an exact request down to an older cut. Retain ordered invalidation of the strict interior between cap and marker in version space and expose marker home LSN for incarnation, separate from marker version. For a changed Store restore, publish and attest one `Restored` marker, including its recorded cap and resulting reservation fence. Keep Store's current-head `Unchanged` response, including the optional kept fork. Raw `MemoryDatabase::restore(head, time)` does emit a marker. If direct RTDB continues to expose that command, it must explicitly request a marker at the exact head through the same operation, even with nothing to undo. A retry of an already accepted restore must finish the same administrative decision and return its original marker. (`rust/crates/embedded/src/memory.rs:257–272,309–338`, `rust/crates/writer/src/pipeline/restore.rs:100–159,198–210,780–800,906–953`, `rust/crates/fold-persisted/src/history/restore.rs:225–237,263–283,300–322`, `rust/crates/writer/src/pipeline/floor_raise.rs:14–64`, Bijection `bijection/crates/store_embedded/src/lifecycle.rs:536–625,827–835`.) |
| Time | Store gives the common writer an admitted R55 window and commit-relative terms. Keeper-witnessed time assigns the commit and the predecessor enforces monotonicity. Preserve caller application valid-time values verbatim and evaluate relative terms at the original assigned time, including replay. Old Store lowering supplies an internal candidate timestamp from its own state. Raw `MemoryDatabase` accepts a requested time and rejects equal-to-predecessor, while observed time can advance by one. Keep this distinction in conformance through an explicit exact-time admission of the shared clock step, using an injected witness. If a direct production caller still needs exact requested system time, it must be monotone and admitted by the witness or get a typed refusal. Retiring that raw surface is an owner decision. (`rust/crates/embedded/src/memory.rs:557–561,627–631`, `rust/crates/tx/src/time.rs:38–52`, `rust/crates/tx/src/family/typed.rs:628–655`, `spec/writer.allium:223–228`, Bijection `bijection/crates/store_embedded/src/append.rs:421–437`.) |
| Tokens and feeds | Start a new token/key namespace at reinstall. Within the new engine generation, retain keys for every still-admitted artifact and bind tokens to purpose, database, relevant incarnation and scope, and the required cut or query context. Retain the typed semantics of legacy history pins, page continuations, partial commits, live witnesses, census holds and held Count answers. Stable engine generation does not remove existing invalidation by expired pins, floor, undo, erasure, incompatible scope or restore fences. Authentication should survive ordinary rotation while the old generation remains admissible. Every redemption still applies those checks. Ensure legally retained pre-cap reads and artifacts stay redeemable under their original contract. Carry explicit restore/generation transitions to feeds rather than losing the cursor silently. Bind held handles and recipes to the same admitted custody object through retirement and purge. Old token bytes, numeric cuts, empty initial head, and event IDs have no migration promise across repin. (`rust/crates/embedded/src/memory.rs:408–427,709–756,780–873`, `rust/crates/embedded/src/memory/retention.rs:170–222,307–325`, `rust/crates/database/src/read_tokens.rs:70–136`, `rust/crates/database/src/feeds/adapter_changes.rs:1–19,91–106`, Bijection `BIJECTION-ANSWERS.md:3–6`.) |
| R79 | Preserve `CutEvidence::Embedded` and `Verdict::Embedded` for a reply admitted by the local engine in the caller's trusted instance. Define the verdict by the local trust boundary. The log now has RAM frames, but this verdict offers no portable proof, does not update R79 `ClientState`, and cannot be accepted as evidence from a wire peer. Require a local typed reply/provenance at the verifier boundary rather than exposing the unbound unit variant to a transport verifier. The hosted exact-seal and placed certificate branches retain their existing checks. A local restore/fork opening for custody or Bijection's Store attestation is separate from the public R79 read verdict. (`rust/crates/embedded/src/memory.rs:70–78,1707–1719`, `rust/crates/history/src/certificate.rs:310–357`, `rust/crates/database/src/serving.rs:717–728`, Bijection `bijection/crates/store_embedded/src/read.rs:213–225`.) |

## 3. Family capture, FINAL RULE and settlement

**Admit the whole retained family first.**
Today the embedded judge holds the family lock across decision/publication, visits retained histories for current live members and all admitted table generations, and deduplicates inherited source versions.
Fork joins under the same lock, restore forgets undone sources, and reclamation drops old sources.
The hosted predecessor's retained-family hook returns an empty vector.
See `rust/crates/embedded/src/memory.rs:274–338,549–562,603–624`, `rust/crates/embedded/src/memory/purge.rs:151–187`, `rust/crates/embedded/src/memory/retention.rs:307–325`, `rust/crates/tx/src/transact/adapter_resolve.rs:630` and `spec/erasure.allium:292–309`.

Land the retained read/floor/pin and lifecycle machinery before this inversion.
Expose a fallible, admitted capture to the existing judge with the issuer's ordered predecessor and every admitted retained source of each live descendant, including sealed members, filtered births, dropped generations still in retention, and dirty state.
Bind the source database/line, table generation, original version/event ordinal, place, row image and its source label declaration to the capture.
Enumerate the current masked unit postings and exact retained layers under charged work.
Deduplicate by canonical source event identity across inherited copies and keep independent sibling events distinct.
A failed member read, missing root, failed label check or exhausted budget prevents the claim and mask.
A successful empty inventory can proceed.
The fence must serialize, or validate and claim atomically against, every descendant write/publication, fork join, seal/drop, restore, floor/pin change and erase between capture and acknowledgement.
For embedded, use the family authority under caller serialization with one lock order (directory admission, family permit, owner state).
No acquisition of directory admission from inside the family operation.
If the design stages work off-fence, it must prove unchanged membership, per-member cut and retained set, floor, mask and generation immediately before the atomic claim. Retry begins from a fresh inventory on any change.
SHARD owns the hosted cross-owner implementation of that port.
The shared per-owner operations provide exact predecessor proofs and fallible iteration.

**Apply the FINAL RULE to every copy.**
The held row's outer attachment set is its hold unit plus exact source generations left open by the decision. The protected image inside it preserves the original units.
Subject erasure applies to the source row and other rows carrying the subject attachment.
The held image remains readable under the hold label.
Hold erasure/lift selects the hold attachment.
Exact generation erasure selects only copies with the exact attached generation, so G1 purge leaves G2 intact. A generation closed at capture stays only inside the image.
Apply admission to direct, conditional and generated held puts, including order and visibility checks.
See `rust/crates/typed/src/judge.rs:580–620,741–754,952–986,1006–1013`, `rust/crates/typed/src/erase.rs:37–61`, `rust/crates/embedded/src/memory.rs:1016–1018,1076–1088,1672–1704`, `rust/crates/embedded/src/memory/purge.rs:369–408` and `spec/erasure.allium:292–311`.

| Custody reached by an erase | Selector and required retirement |
| --- | --- |
| Rows, indexes, retained roots, change pages, plaintext buffers and shared child views | Index the stored outer attachments by canonical version identity. Remove the selected versions' row content, postings, derived data, feed images and cached plaintext across every admitted view. Keep lawful payload-free events and protected kept totals. Bind surviving references and holds before dropping roots, and fence all still-readable in-flight captures before certifying settlement. |
| RAM log, sealed evidence, stages and their keys | Assign protection from the same authorized outer attachments at content creation. Never derive custody from bytes inside a held image. A physical pack or decision can share a manifest but must permit exact selective retirement. If a protected object mixes payloads, establish an authenticated replacement for surviving reachable content before retiring old material, or protect disjoint retirement units separately at write time. Keep public commitments and necessary payload-free replay facts. Trim only a covered prefix or puncture all keys that could recover the erased content, including pinned copies and staging, and leave the lawful held copy readable. |
| Recorded answers and witnesses | Record the shared answer dependency evidence, including exact held-row attachments for answers over held rows. Retire a dependent body, key and cached plaintext when its own dependency is selected, while tokens preserve their typed refusal path. A scalar or a contribution that survives by law is represented by its allowed payload-free facts. |

These obligations extend the existing embedded data/files inventory to the canonical storage paths.
Use the current collector's reach and retirement model for roots, keys and file evidence, and preserve the log trim and protection boundaries (`rust/crates/erasure/src/passes/collection.rs:267–289`, `rust/crates/log/src/segment_log.rs:545–566,584–624`, `rust/crates/writer/src/record_protection.rs:113–155`, `rust/crates/database/src/read_tokens.rs:90–136`, `spec/erasure.allium:496–531`).

**Separate the completion points.**
Before acknowledging a claim, complete capture and stage all necessary hold and custody inputs.
An accepted claim commits the held writes, closes the units and records the finite member/media debts together.
Publish the current family mask before any caller can read or mutate against the old state.
Raw embedded submit settles the issuer's own retained custody before returning success.
Descendants are masked immediately and may still report pending until an explicit raw member pump drives their ordered resolution and retirement.
Bijection Store auto-drains the issuer and every linked member, including sealed members that still hold data, under the same directory admission before returning a successful erase.
Record each member's resolution using its actual native cut and Store control receipt. Keep the logical erase receipt at the issuer's original cut.
Resolve dropped custody from proved destruction or tracked references. Dropping a handle cannot discharge bytes a surviving child still holds.
A child joining after a claim must be born without reachable closed payload or join its outstanding custody debt before the family reports settlement.
Never reopen a settled claim by creating a new reference to its selected payload.
Model an embedded member's write seal as an ordered admission fence with custody-only authority for later member resolutions.
Preserve the Store's terminal read/attestation cut while recording the purge control cut in the member's retained control history.
The embedded seal cannot use the hosted Cold seal as its implementation: that operation unseats the writer, while the old embedded purge can publish after client writes have been sealed.
Bind the new admission state to the shared append path with a narrow operation for authenticated family settlement.
See `rust/crates/embedded/src/memory.rs:274–305,342–346`, `rust/crates/embedded/src/memory/purge.rs:190–206,295–318`, `rust/crates/writer/src/pipeline/park.rs:138–160` and Bijection `bijection/crates/store_embedded/src/lifecycle.rs:651–661`.
Hosted regional settlement may remain `Pending`.
The local proof of settlement covers the live family's inventory, not hosted regional custody.

**Resume from the acknowledged fact.**
The folded receipt, family mask and resumable debt identity must be recoverable from the acknowledged prefix, independent of whether the caller received the reply, and must outlive the relevant history cuts.
Before the claim, resource refusal has no row, mask or status effect.
After acknowledgement, preserve the original retry envelope, committed receipt, and member obligations. Report committed-but-unsettled or unknown outcome according to available evidence.
An exact retry under the current serving identity reads the receipt before fresh clock, guard or turn admission, reconciles any missing acknowledged fold and drains the same remaining members, with no new erase.
Claiming one member resolution is idempotent by erase/member identity, with separate records for its ordered cut and the proved retirement. Retry finishes incomplete retirement without another marker.
A replay after full settlement returns the original receipt and recorded Store boundaries.
On evidence of failed fold or partially reconciled custody, fail closed for affected reads and newer writes until the current mask and prefix are installed.
This also covers interruption after parent ack, after child ack, and after the last retirement but before the Store reply.
See `rust/crates/embedded/src/memory.rs:567–569,603–624`, `rust/crates/embedded/src/memory/purge.rs:263–318,339–343`, `rust/crates/writer/src/pipeline/writer.rs:3035–3123`, `rust/crates/database/src/adapter.rs:214–261`, and Bijection `bijection/crates/store_embedded/src/lifecycle.rs:287–339`.

## 4. Retry lifetime, wide decisions, and the remaining owner operations

### One receipt, retained for the generation

The embedded receipt map is independent of historical snapshots, and ordered submit replays before consulting the reservation book.
The hosted predecessor clips receipt retention by the history window, uses witnessed lower time to expire it, and can return `KeyExpired` before assigning time.
Bijection keeps a Store retry envelope and maps an applied receipt on an undone cut to `RetryUnverifiable`.
See `rust/crates/embedded/src/memory.rs:116,349–355,502–515,619–624`, `rust/crates/embedded/src/memory/predecessor.rs:126–132`, `rust/crates/embedded/src/memory/retention.rs:307–325`, `rust/crates/tx/src/transact/adapter_resolve.rs:72–82,249–263`, `rust/crates/typed/src/judge.rs:1249–1280` and Bijection `bijection/crates/store_embedded/src/lib.rs:188–199`, `bijection/crates/store_embedded/src/append.rs:421–437,509–552`.

Configure the shared receipt boundary for the lifetime of the live embedded generation.
Index the canonical request fingerprint, principal, retry identity and original outcome (including branch, assigned time, version and return ordinals), or retain a payload-free redacted identity when policy disallows returning the body.
Compaction, floor raise, witnessed expiration, and in-place restore cannot make a used key absent.
Replays cost no new log append or reservation, mismatch yields `KeyConflict`, and a redacted or undone outcome returns the typed `RetryUnverifiable` for its original cut.
The Store's enclosing basis and seal remain part of its retry identity. Bind and stage that envelope with the same acknowledgement/retry boundary.
Preserve existing unrecorded outcomes and deferral semantics.
Use the same judge and receipt classification for both drivers, with hosted time-based retention continuing under its existing policy.

Generation-lifetime receipts and a fixed memory cap require a finite admission budget.
Reserve the worst-case receipt, index, proof/debt and Store-envelope space for a new recorded outcome before making a claim. Release unused credit on proved refusal/abandonment.
Retire payloads when allowed, retaining key identity or its redacted form until drop.
On exhaustion return a typed resource refusal for new decisions before applying anything. Eligible replays and debt drainage have pre-funded resources and still work.
Pre-fund mandatory erase work against admitted family data and outstanding debts, including space for a new legal erase after ordinary write credit is full.
Bound the family and its accepted payload/attachment inventory so that required erase capture, settlement and the return of its status have protected admission credit.
A proposal that cannot fund this under its configured capacities cannot start that configuration.
An erase must never need fresh client-write receipt credit to finish a previously accepted claim.
This introduces an explicit capacity boundary for a long-lived instance and needs owner approval.
Time expiry or silent eviction would change the current same-key retry and at-most-once contract, including after reclaim.

### A large decision gets one terminal append

The current Store cap on mutation and guard counts applies only to erase-carrier batches.
The old engine judges an ordinary wide batch as a single operation.
The hosted planner emits one frame per append decision and the log splits groups only between complete frames, refusing a packed record over 4 MiB.
See Bijection `bijection/crates/store_embedded/src/append.rs:439–448,511–517`, `rust/crates/embedded/src/memory.rs:557–582,619–624`, `rust/crates/writer/src/pipeline/writer.rs:3721–3750`, `rust/crates/writer/src/pipeline/writer/append.rs:80–117` and `rust/crates/log/src/segment_log.rs:132–135,849–869,1001–1013`.

Keep the existing small encoding.
For a decision whose packed frame would exceed the log bound, add a shared append representation with a bounded authenticated decision manifest reference in the terminal frame.
Carry the prepared canonical sections by reference through the same judge and prepare/ack/fold operation.
Reuse the staged-publication unit-key and object publication discipline (`rust/crates/writer/src/pipeline/writer/publication.rs:69–88,115–161`), without exposing part commits to callers or writing a separate embedded log format.
Set a maximum canonical decoded size, part size/count and total work budget during admission.
Use immutable content-addressed protected parts, with ownership, ordered part hashes, exact decoded lengths, schema, decision footprint, scope/epoch, predecessor, assigned version/time and retry fingerprint bound to the single terminal manifest.
Parts are prepared and fetchable before claim, remain invisible to reads and history until terminal ack, and are collected on proved abandon or retained on unknown completion until reconciliation.
Copy, replay, fork/restore and collection must resolve the same authenticated manifest and account for each part's attachments and retirement before any covered trim.
Bad, missing, reordered or oversized parts prevent installation and preserve the mask already in force.
A collector can retire lawful payloads only after a covered checkpoint or a replayable, authenticated retirement projection proves what each missing attachment means.
An unexplained missing part is corruption, never proof of erasure.
Re-admit the decision if the predecessor, scope, epoch or witness fence changes while its parts are staged.
Keep the same ordinal stream and receipt for the entire decision.
There is one visible group at one version, even if a feed page drains it partially.
Provision a supported envelope of at least 64 MiB of canonical decision data in the wide fixture, subject to owner approval of the deployment limits and resource trade. Retain erasure's existing guard/mutation bounds and charge held-image expansion before claim.
An individually admissible collection of rows with an incompressible aggregate just over 4 MiB must succeed at the real Store call under that budget.
A request above the admitted envelope must refuse before claim. An exact retry of a previously acknowledged admissible request still returns its original outcome.
A lower Store envelope imposed solely to fit today's frame is an owner decision.

### Equivalent features to invert and gaps to fill

| Feature | Surviving body and added obligation |
| --- | --- |
| Census, Count, guards, recorded answers and indexed changes | The hosted read and witness paths already exist. Move cursor/recipe issuance, visible predecessor reads, registration and change paging into the common admitted capture. Keep named-census hold semantics, first surviving occupancy at order, contributor changes, and partial-commit invalidation. Retain current row/IID, scope, place and membership admission. (`rust/crates/embedded/src/memory/place_census.rs:30–118`, `rust/crates/embedded/src/memory.rs:362–429,780–873`, `rust/crates/database/src/serving.rs:236–257,562–607,758–809,852–919`, `rust/crates/tx/src/transact/adapter_resolve.rs:1032–1075,1492–1520`.) |
| Reaction dues and application deadline fire | Writer append already stages deadline and reaction changes with the selected decision. The embedded command directly updates its slot, and cell's runner uses the deadline index/CAS. Extract that passive slot decision at the owner boundary with witnessed lower time and arming identity. Keep application deadline fire as an idempotent slot transition without a new row transaction. Keep reaction cursor advancement, selected writes and new arming atomic in the same append, including after restore. The caller pumps. Feed readers wait on the progress monitor. (`rust/crates/embedded/src/memory/deadlines.rs:21–42,68–112`, `rust/crates/writer/src/pipeline/writer.rs:1558–1568,3160–3167`, `rust/crates/cell/src/due_runner/row_deadlines.rs:109–177`.) |
| Automatic expiry nomination and apply | Implement C7's fixed-cut nomination in the shared owner planner before deletion. Use a retained/pinned index root plus staged overlay at one admitted version, one witnessed cutoff, and an exclusive continuation in `(expiry, table, key)` order bound to that capture and scope. Yield the nominated row version or exact arming identity for the ordered recheck. Keep the capture until all pages are consumed or the operation refuses. The append step separately checks every nomination against the current ordered predecessor, version, expiry and mask, and retires only that nomination or folds its lawful expiry effect. A replacement after page one or a new earlier-sorting entry on the live head cannot change page two. Stale nominations cannot delete replacements. The existing hosted sweep reopens current roots and takes a fresh head basis per page. (`rust/crates/embedded/src/memory.rs:766–777`, `rust/crates/writer/src/pipeline/expiry/owner.rs:128–176,185–195`, Bijection `bijection/crates/store_embedded/src/append.rs:774–825`, N = 1 note:185–196.) |
| Local release and reclaim | Use common floor/restore/pin and collector machinery. Seal stops write admission while retained reads and family purge still work. Drop removes the member's readable and mutable custody under the family permit and preserves referenced data only through a surviving owner with the same erasure liabilities. Reclaim clamps to live feed/census/history/fork pins, raises the signed floor before trimming, and runs its required collection on the caller. Receipt and erase-status survival follows the generation ledger budget. (`rust/crates/embedded/src/memory.rs:342–359`, `rust/crates/embedded/src/memory/retention.rs:165–224,285–325`, `rust/crates/writer/src/pipeline/floor_raise.rs:14–64,79–108`, `rust/crates/writer/src/pipeline/fork.rs:430–454`.) |

## 5. Bijection repin and acceptance oracles

**Store boundary.**
Keep the Store-facing port, retry/envelope and lifecycle outcomes, suspension and admission policy, and scheduling entry points.
Replace the concrete embedded engine constructor and implementation behind the port at the repin.
Keep the Store directory/serving identity and any Store-specific signing policy at that boundary, sourcing heads, floor, home LSN, frame commitment and version/event ordinals from the new admitted engine.
Remove independently synthesized engine positions and mirrored fold state once their common projections exist.
Project a signed birth as the genesis where Store calls for genesis, even though its position is nonzero.
A dirty fork's parent cut and child's first cut are separate.
Expose the actual native signed floor and restore marker version and home LSN to the paths that currently infer them from `Pos` or the retained frame map.
Maintain the existing typed Store translation for retry, undo, retirement, suspension and terminal state.
Keep administrative, feed, deadline and erase pumping explicit and local.
Block successful erase on family settlement through §3, including exact retry.
See Bijection `bijection/crates/store_embedded/src/lib.rs:188–209,220–257,503–509`, `bijection/crates/store_embedded/src/read.rs:213–266`, `bijection/crates/store_embedded/src/lifecycle.rs:307–339,536–625,786–835` and `bijection/crates/store_embedded/src/append.rs:547–606`.

**Receipt admission edge case.**
Within the same incarnation an exact replay survives a lapsed or ended turn.
A credential from a previous incarnation never grants a new turn or mutation.
Keep hosted R60's explicit stale-ticket refusal before lookup at its admission boundary. A receipt-only retry through the current Store scope can query the prior receipt without redeeming a stale turn.
Preserve embedded's exact recorded replay under the current Store admission, or its typed `RetryUnverifiable` for an undone receipt.
A new attempt or a prior conflict proof goes through the C9 restore fence.
Test replay with a previously valid turn, the same retry without a turn, and a fresh retry carrying the old turn.
See `spec/writer.allium:127–139`, `rust/crates/embedded/src/memory.rs:502–525` and Bijection `bijection/crates/store_embedded/src/append.rs:382–405,509–552`.
If Store callers rely on presenting an old turn on an otherwise current receipt replay, preserve that as a receipt-only operation without passing the old credential as a writer grant.

**Determinism.**
Drive both assemblies with the same sequence of logical operations, injected identities, witness intervals, wall/monotonic time, fault schedule, and test entropy.
Pass the existing narrow `Entropy` port to live record protection, staged filter sealing and the other public-evidence producers.
`RecordPayload::new` currently fills its own salt, and that salt affects the record leaf, clear frame commitment, filter digest and derived restore commitment.
It must come from the injected source even if the simulator excludes ciphertext.
Keep real private entropy in production, including for blinded commitments. Derive separate purpose-bound randomness for the different consumers or preserve a fixed deterministic ordering of calls in the fixture.
Inject identities, signing inputs and any remaining entropy feeding compared public commitments at the Bijection/Logkeeper seams too.
Two independent runs of the new path under one seed must yield identical decisions, admitted coordinates, cursor/event order and promised public commitments, including record, filtered birth and restore commitments and verified evidence fields.
Opaque ciphertext and nonce bytes can be left outside the oracle only where no compared public field depends on them.
If a public field binds ciphertext, deterministically inject its test inputs or compare the verified semantic fields the API promises, with that field's scope explicitly approved before the oracle is frozen.
Across old versus new engines compare logical cuts and effects using an operation-to-cut trace, accounting for the repin decisions, and compare the new engine against replay of its own native frames at the real coordinates.
See `rust/crates/effects/src/lib.rs:22–58`, `rust/crates/effects/src/deterministic.rs:544–595`, `rust/crates/unit-store/src/record_payload.rs:19–72,403–405`, `rust/crates/writer/src/record_protection.rs:113–155`, `rust/crates/history/src/frame_header.rs:643–645` and Bijection `bijection/crates/store_embedded/src/lib.rs:220–240`.

**Fixture and budget before inversion.**
The following are proposed cutover acceptance limits, with no measured baseline yet.
Pin the old RTDB and Bijection revisions named above, exact scripted operations and inputs, witness and entropy seeds, build profile, CPU and callgrind configuration, and the same externally completed operation counts and outcomes.
If the old Store pin differs, use a behavior-equivalent import-path-only fixture for the old RTDB revision and record both baseline revisions.
Count all work through the operation's promised completion, including synchronous family settlement, retry readback and a trailing due-work drain.
Report end-to-end Store counts and core-only counts separately to identify shifted work.
Measure instructions and allocation counts end to end. Wall time is an advisory p50/p99 check (within 2% and 5% respectively on same-machine repetitions).
Current embedded create is in-memory initialization. The opener and genesis add key/root and frame setup, and append processes full and rolled evidence packs after installing the head.
A warm transaction number alone misses these costs (`rust/crates/embedded/src/memory.rs:203–235,619–624`, `rust/crates/writer/src/opener.rs:320–344`, `rust/crates/tx/src/log_entry.rs:96–139`, `rust/crates/writer/src/pipeline/writer.rs:3081–3094`, `rust/crates/writer/src/pipeline/cut_evidence.rs:17,387–392`).

| Frozen workload pair | Proposed acceptance limit |
| --- | --- |
| Warm, 4,096 completed guarded point transactions with 1 KiB rows, including a fixed mix of inserts and replacements, separately with live reservation/witness registration | At most 1.01× old instructions per committed transaction and no increase in allocation count per committed transaction. No mailbox, runtime/worker activation, network, filesystem operation or hidden timer. Charge receipts and required due maintenance. |
| First-poll head, exact, held-answer and census/indexed continuation reads over the same fixtures, plus partial change paging | At most 1.01× old instructions per completed case, counted independently. Every ready read and its admitted refusal finishes on first poll without a runtime through the Store boundary. |
| Cold create plus the first committed 1 KiB write, run over 64 fresh instances | At most 1.10× old instructions for the full create-and-first-write operation. Include keys, genesis, root/census setup and any initialization deferred to first readback. |
| Dirty parent with 256 1 KiB writes, exact fork at the 192nd write, then 64 child writes and restore to its exact birth, with shared and half-filtered variants measured independently | At most 1.10× old instructions for each fork and restore plus their required root, due and settlement work, and for each complete trace. Test at-floor, just-below-floor, head/no-op and forced-marker variants independently for correctness. |
| Eight identical periods of 1,024 committed replacements over 256 live 1 KiB keys, one held answer and a 256 KiB kept held-image set, pinned retained window of 256 committed mutations, periodic witness, flush, roll/pack, floor raise, trim and collection | At most 1.01× old total instructions per committed transaction with maintenance included and no net increase in allocations per operation. Assert the replacement actually crosses a full pack and a roll and retires a covered prefix before the final sample. Configure test thresholds explicitly for both media where the API permits. Drain obligations at each barrier. |
| Same sustained fixture at the end of each period after reclaim | At most 32 MiB retained working custody, including heads, roots, frames, staged data, indexes, caches, keys and held bodies, plus a separately metered 16 MiB generation ledger for receipt/status/envelope/debt metadata, for a 48 MiB owned-byte ceiling. Meter references once at physical ownership and record peak bytes in addition to the post-reclaim ceiling. From period 2 onward the working-custody samples must stay within 1 MiB of period 2 under the same retained input. Ledger growth is only charged to new identities and stops at its cap. Test the cap, with existing retry and reserved settlement credit still usable. |

Fixture counts and ceilings are proposals, independent of production defaults or proof of the budget.
Before freezing the fixture specify the exact table, key order, labels, condition mix, held-data and erase cadence, seeds, clock increments and roll/flush policy.
Add a distinct wide-decision fixture with just-under, just-over and maximum admitted sizes and a distinct family-erase fixture with caller-visible completions.
Check memory and instruction accounting on both and report separately from the point-write limit.
Keep the adopted hosted append bytes, instruction and allocation counts, append count and in-flight ceiling, keeper/store operations at open, wake and reseat, follower catch-up I/O and solitary Home footprint as independent oracles at each applicable shared change (N = 1 note:225–283).
If canonical protection or lifecycle work cannot meet the proposed limits, the owner must explicitly change the budget or keep the legacy deployment pending a design that meets it.

## 6. Landing sequence and deletion dependencies

Each phase is an independently reviewable landing with the owning specs, regression cases and any moved bindings.
Extraction phases leave the old live entry intact.
Never deploy split ownership of a head, family ledger, token custody or book, and never write one user request into both engines.
Differential fixtures run the same script on isolated histories.
Phase 5 switches the public embedded entry after all its provider and operation dependencies land.
These are embedded activation dependencies.
Shared prerequisites can land independently in the companion N = 1 sequence, including C7 before C10.
The embedded public constructor waits for both.

1. **Contracts and graph.** Decide §2's published coordinates and R79 boundary, generation/capacity and wide manifest policy, plus the narrow edges in §1. Freeze old Store and hosted baselines before extracting code. Record the direct RTDB explicit-time and forced-marker disposition.
2. **Shared passive seams.** Extract the hosted read entry below handle admission first, including capture and delivery. Extract owner request/acknowledged-prefix operations and entropy injection with the hosted driver still using them. Build the inline Logkeeper role provider and RAM storage/media coverage. Establish first-poll readiness through a legal composition fixture. B6/B1b enable production solitary Home and C9 changes reserve, check, finish and restore fence together. Keep the hosted oracle through B1a/B4/B6 and subsequent applicable C steps. Work at the approved writer ports and wait on SHARD/Logkeeper for their implementations.
3. **Retained lifecycle, then family custody.** Land exact version/LSN lookup and authenticated genesis/dirty shared and filtered birth/restore, retained capture, pins, signed floors and trim/reclaim under the family authority. Land sealed retention and drop. Exercise a descendant joining, mutating or losing retention during capture. Only then enable the fallible retained-family capture and claim, exact attachment inventory, synchronous issuer settlement, ordered linked pump, and resume after acknowledged failures. Connect local Store auto-draining to those same operations. A failed or incomplete family inventory prevents enablement.
4. **Complete the remaining shared owner bodies.** Land shared lifetime receipt policy and budget before any submit cutover, the wide-terminal manifest before accepting Store writes with the old envelope, and common admitted reads, census, count/held answers, live witnesses, reservation footprints and partial feeds before retiring their side maps. Land application deadline/reaction and fixed-cut expiry nomination before retiring their indexes. Staging, replay, purge and root retirement must account for the new manifest before enabling it. Check the real embedded constructor only when phases 2–4 satisfy the dependencies. Use the same shared lower operations regardless of the driver.
5. **Replace the entry and delete by ownership in one coherent cutover.** Repoint conformance's concrete parent/child fixture and embedded/host/adapter integration consumers at or before removal of any old call. The replacement constructor is the sole embedded engine entry. Remove legacy submit, receipt and turn logic once the new ordered operation owns them. Remove the private read, predecessor, census, answer and feed maps once the common capture owns their projections. Remove private due and expiry state after the owner operations cover it. Remove the family, retention, fork and restore purger and remaining snapshots once their shared custody owns all reachable content. These removals may be tidy commits where there is no remaining compiled or serving caller and no second dispatch. Put each behavior and law move in the same commit as deletion of its previous binding. Remove `MemoryDatabase` and old imports, with no aliases, and leave the unrelated query/session `MemoryDatabase` fixture alone. Release an RTDB revision with the full replacement, then repin Bijection against that exact revision and reinstall in one downstream cutover.
6. **Repin acceptance.** Update Bijection's Store assembly, exact-coordinate and evidence projections and retry/envelope plumbing. Re-establish cursors, tokens and witnesses after reinstall. Run the Store and deterministic replay oracles against the pinned replacement at the phase authorized to qualify it. No cutover ships if an owner decision or mandatory case remains unresolved.

The in-tree concrete calls are `rust/crates/conformance/src/memory.rs:20–38,42–62,79–91,231–235`, `rust/crates/embedded/tests/typed_submit.rs:1–27`, `rust/crates/adapter-api/src/typed/purge.rs:198–209` and `rust/crates/host/tests/session_serving.rs:4095–4112`.
The unrelated query fixture is defined at `rust/crates/query/src/context.rs:1556–1565`.
Re-scan workspace imports and shell bindings immediately before the cutover.
Bijection pins RTDB by Git rev in `Cargo.toml:90–100` at its cited revision.
The reservation prose reference is also owned by SHARD (`rust/crates/shard/src/multi/home/reservations.rs:49`). Request that its owner update that reference.

## 7. Owning specs, proof obligations and future regression cases

Update each owning Allium spec and its architecture record with the behavioral landing that moves the implementation.
Keep the same laws and mutant strength as the bound sources disappear.
The acceptance case names below are proposed, to be written in the implementation changes and recorded as owed checks.
The note itself changes no laws, bindings or test code.

Keep `RTDB.Env`'s durable log premise and `RTDB.System.DurableAcknowledgement` for hosted storage.
For a volatile provider, prove the common serialization, decision/replay, captured read and retirement laws over the live generation, with loss of that generation ending service.
Give its provider a separate live-prefix premise and discharge fenced epoch, append/apply, monotone witnesses, readback and covered trim from the real Logkeeper role implementation.
Do not instantiate restart durability or declared-loss certification with volatile acknowledgements.
The read and erasure proofs compose on the same captured family claim, and the media proof covers immutable objects, CAS, key retirement and capacity.
Point the subsystem namespaces `RTDB.Writer`, `RTDB.Transaction`, `RTDB.Log`, `RTDB.History`, `RTDB.Read`, `RTDB.Erasure` and `RTDB.Storage` at those common transitions and bind the local provider premises separately.
See `spec/rtdb.allium:8–44,46–76,81–99`.

| Spec and shell bindings | Rebind to the surviving implementation and retain or add these controls |
| --- | --- |
| `writer.allium` (R55, ordered writes, reservations, `ReplayRecordedReceipt`), `transaction.allium` (deciding and replaying), `log.allium` (accepted prefix). Bindings include `embedded-reservation`, `reservation-order`, `adapter-judge-step`, `bound-judge` | Bind to the actual inline request, Home book and shared decision/acknowledgement/fold. Kill changes that acknowledge a partial or wrong-epoch prefix, let a stale turn through, use wall-clock expiry, bypass a signed footprint or permit a second outcome for an expired/redacted/undone key. Cover after-reclaim increment retry, mismatch, retry after restore, reservation deferral, ledger exhaustion, and wide parts staged/abandoned/acknowledged. Check partial feed draining preserves the single version and receipt. |
| `history.allium` (`RaiseFloor`, `BirthOffsetZero`, exact restore chain), `read.allium` (cut admission, delivery and feeds), `storage.allium` (inventory/retirement). Bindings include `version-ordinal-index`, `change-feed`, `sealed-changes`, `cut-verifier` | Bind birth, coordinate, delivery and trim to the actual exact cut lookup including read-vs-frame coordinates. Kill floor truncation, time-rounding an exact cap, cut/LSN casts, stale mask delivery, wrong event ordinal or accepting local evidence on a certified wire path. The current R79 shell uses absent frame as its source predicate. Move the local-evidence law to trusted reply provenance with unchanged state, add a transport downgrade mutant, and cite the owner decision in the law table for any removed literal log-absence premise. Compare native genesis, dirty filtered/unfiltered birth, exact floor, undone interior, marker, and elapsed pin cases. |
| `read.allium`, `transaction.allium`. Bindings include `place-census`, `answer-guard`, `derived-read-footprint`, `placed-typed-reads`, `primary-row-page` | Bind requirements to the captured read with common admission and delivery and the ordered predecessor. Mutants still catch stale occupancy, bad scope/incarnation, bad recipe/handle, wrong contributor replay or an early cursor advance. Qualify actual Store head/exact, census, held-answer redemption and indexed registration with a no-runtime first-poll harness. |
| `erasure.allium` (FINAL RULE and family mask/settlement), `storage.allium` (references and retirement), `log.allium` (covered trim). Bindings include `held-image-erasure`, `held-copy-subject-erase`, `kept-settlement` and the existing collection controls | Bind fallible inventory and family claim, and the collector of roots, rows, answers, frames, stages and keys. Kill mutations that omit a retained dropped generation or filtered child, pass an inventory failure as empty, publish beyond an unfenced child, purge a held image for its inner subject, spare a G1 attachment, purge a G2 attachment, or return successful Store settlement before recording/draining every live child's original obligation. Exercise direct, conditional and captured held puts, subject/H/lift/exact-generation erasure, sealed and dropped descendants, restore/fork/replay and interruption at every acknowledgement boundary. Retain the protected counted/kept evidence rules. |
| `spec/writer.allium:121–126`, `spec/history.allium:21`, `transaction.allium` reaction and sweep, `spec/shard.allium:333–346`. Bindings include `row-deadline-head`, `shard-sweep` | Move explicit fire and fixed-cut nomination to per-owner operations with separate ordered deletion. Keep existing arming and selected-append cursor mutants. Add mutants for an early/stale event, a later index root on page two, inclusive continuation, accepting a stale expiry after replacement, and dropping the capture before paging ends. |

The old direct embedded bindings are enumerated by searching `verification/rtdb/shells/` for `embedded/src/memory`. Examples include `verification/rtdb/shells/cut-verifier.json:33`, `verification/rtdb/shells/embedded-reservation.json:8–35` and `verification/rtdb/shells/held-image-erasure.json`.
Record the exact original law and mutant for each MOVED row when the implementation changes that path.
Any actual GONE BY DESIGN row needs an approving spec or decision citation in that implementation commit, including a current literal structural premise if the owner elects to retire it.
No proof or shell is removed here.
Any future persisted-name vanish-diff uses the reasoned persisted snapshot update, with format authority and migration handled by the relevant implementation lane.

## 8. Owner decisions and lane handoffs

| Decision | Consequence |
| --- | --- |
| Adopt the named crate graph amendment and confirm the solitary Home milestone order. | Embedded becomes a composition entry in its current band. Shared serving stays in `rtdb-database` and the writer does not take a SHARD dependency. SHARD supplies B6/B1b, C9, portions of C2/C7/C10 used here, and the hosted owner side of the family claim/admission and settlement ports. |
| Confirm Logkeeper's supported local admitted configuration and trust root. | It must support real fenced acknowledgements, replay, exact local coordinate openings and covered trim on the caller. Decide how Bijection signs, translates or exposes local Store evidence. Keep R79 local provenance and wire trust distinct. |
| Confirm disposition of raw RTDB requested-time submit and forced-marker-at-head restore. | Bijection needs neither caller commit time nor a marker for Store's `Unchanged` case. Direct callers need the explicit monotone, witnessed admission and marker option in §2 if those contracts remain. Retirement or a narrower witness policy for existing direct callers requires explicit approval. |
| Approve the admission capacities and acceptance limits. | A fixed memory budget and generation-long retry identity imply a typed refusal when a live generation exhausts its ledger. Agree on the supported maximum wide envelope, proposed numerical gates, and budget for mandatory retention and settlement. Any intentional decrease in supported wide submissions or inability to meet the latency ceiling needs an explicit owner trade. |
| Confirm token eligibility wording and public determinism scope. | Preserve usability of all still-admitted artifacts in the generation, including through benign key rotation and retained history, with existing floor, erasure, undo and incarnation semantics. A stronger promise of redeeming through an actual closure or undo needs an independent semantics decision. Approve which ciphertext-dependent public fields must match byte-for-byte in seeded simulation. |

## 9. Review findings and their resolution

| Finding | Design change and required evidence |
| --- | --- |
| 1 HIGH · synchronous family settlement | §3 separates issuer completion, immediate masks, explicit raw member pump and Bijection Store auto-drain. Ack recovery and idempotent retirement preserve one resolution cut per member. Test parent and child ack failures, exact retry, ordered cuts and purge status. |
| 2 HIGH · FINAL RULE physical selection | §3 binds every medium to stored outer attachments, preserving private source units only inside the image. Exercise direct, conditional and captured copies, subject/H/lift/G1/G2 and retained/replayed/physical paths. |
| 3 HIGH · retained-family prerequisites | §6.3 lands exact lifecycle, floor and pins before the fallible fenced family claim in §3. Test dropped generations, filtered children, races with descendant mutation and a failed capture that must leave the mask open. |
| 4 HIGH · first-poll reads | §1 puts passive capture and delivery in phase 2. Require real Store head/exact, census, held-answer and indexed registration calls to finish on first poll without a runtime. |
| 5 HIGH · exact coordinates and time | §2 defines birth and parent cut separately, exact restore and signed floor, version versus marker LSN, event ordinals, scoped generation-bound artifacts, and requested versus observed time. §5 tests exact lifecycle, distinct Store/raw head behavior and the new-generation-only repin. |
| 6 HIGH · graph and N = 1 order | §1 names the intended same-band/downward edges and legal fixture owners. §§5–6 require hosted byte/count oracles and B6/B1b plus C9 before production opening. |
| 7 HIGH · retries outlive history | §§3–5 keep a generation-scoped receipt/identity and pre-funded resumable obligations above the shared judge. Cover after-reclaim replay, mismatch, redaction/undo, lapsed turn, and capacity refusal. |
| 8 HIGH · atomic wide batches | §4 puts bounded protected parts behind one terminal decision and version. Exercise the real Store over 4 MiB, envelope refusal, retry, missing/reordered parts and replay after retirement. |
| 9 MEDIUM · salted commitments | §5 injects record and fork-filter salts and all compared commitment inputs through the effects boundary, including the derived restore commitment. Compare two runs of the new engine under one seed. |
| 10 MEDIUM · expiry continuation | §4 pins one version, witnessed cutoff and exclusive ordered continuation, then rechecks nominations at order. Race replacement and an earlier-sorting new expiry against page two. |
| 11 MEDIUM · moved and unbounded cost | §5 gives numeric cold, dirty lifecycle, read and sustained archive/trim/collection limits, post-reclaim residency and separate generation credit, while keeping the hosted oracles. |
| 12 MEDIUM · R79 local verdict | §2 preserves `Verdict::Embedded` with unchanged verifier state through admitted local provenance. §7 moves the binding and tests rejection on remote and certificate paths. |
