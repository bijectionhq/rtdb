# Embedded RTDB on WriterCore, revision 3

Use one ordered decision, append, acknowledgement, fold, capture and replay pipeline for hosted and embedded RTDB.
Embedded composes the same solitary Home and WriterCore over volatile media and drives it on the caller's task.
Introduce the shared seams while the old engine still serves, then switch the complete embedded assembly and delete its superseded state in dependency order.
This is a design pass with no implementation or measurements.

RTDB citations are relative to the repository at `34d5b45086148fc351fb27bdbfcda5637520d6a7`.
Bijection citations use `21bceb8d94e426dddd894b2351d7911bf7cc6048`. Paths starting with `crates/store/` refer to that tree.
Logkeeper contract references in the predecessor note were taken at its earlier pin. The RTDB source baseline here uses `c11ddc708b3484b24ec19810a044d0d38de1e579` (`Cargo.toml:91–97`).
The inline provider must implement the pinned R88 roles, including scoped head evidence and authenticated covered-drop admission.
This revision resolves [the second review](REVIEW-2.md) and carries forward [the first review](REVIEW-1.md), the adopted N = 1 note at `~/.claude/jobs/45919ade/tmp/design-n1/NOTE-final.md:134–223,225–283,331–365`, and the Bijection decisions in `implementation/designs/embedded-one-pipeline/BIJECTION-ANSWERS.md:3–6`.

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
Authorize `embedded -> database` for the serving entry and `embedded -> shard, writer, erasure` for solitary composition, passive owner authority and inline execution of retirement.
Name the downward volatile-provider dependencies at their actual use sites: `blob`, `store`, `keys`, `unit-store`, `log` and, where assembly constructs the RAM spill provider, `scratch`.
Make Embedded the composition owner of the local implementation of Writer's `DomainReclaim`.
The adapter supplies `ByReachability` and `ErasureStorage` from Erasure with the same unit store, keys, lineage, registers, masking marks, incident and object inventory ports as the local opener.
It passes exact keeper time and the authenticated head to collection, erase and terminal disposal, returns the real disposal verdict and shares the collector's `ErasureBehind` registry with writer admission.
It delegates successor/reference resolution to the same reachability sources that Cell uses.
Use a small passive `ParkedFloorReader` binding to the opener's signed reader and the local family's terminal-retention registry, covering a sealed member with a retained cut and an ended member with live incoming references.
A missing or unreadable retention fact refuses collection. An authenticated empty successor set is a valid result.
Supply the opener per call as the existing port does, avoiding an opener-to-adapter-to-opener cycle and a reentrant mailbox or directory lock.
The adapter receives only already-admitted snapshots or the passive lookup required by the executor.
Keep erasure policy, retirement, re-purge and collection logic in Erasure and the decision kernel in Reclaim. Cell binds its own hosted services to those same operations.
SHARD supplies any placed-owner collection evidence through its existing authority.
Writer and Database require no new reverse edge to Erasure or Embedded.
Land the allowlist and working local composition in phase 1 before the passive fixture attempts to collect.
The current port chain is `rust/crates/writer/src/reclaim.rs:53–133`, `rust/crates/writer/src/opener.rs:461–484`, `rust/crates/cell/src/erasure_bridge.rs:81–102,156–210,250–266` and `rust/crates/erasure/src/storage.rs:34–44,77–110`.
Keep the normative graph and `tools/crate-graph/ideal.py:126–147` in sync.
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
| Coordinates and birth | Store uses the authenticated public projection of **database versions** defined below for its positions and event ordinals within each version. Home **LSN** locates authenticated frames and identifies the marker for a restore incarnation. Obtain both from the signed home placement/frame and common version lookup. Never cast one to the other. Created genesis is the first native cut at version/LSN 1. For a fork, authenticate the exact parent database, version, home LSN, recorded time, root and optional filter. Materialize or pin the dirty retained selection inline through that cut and separately admit the live generation floor by C10 below. Expose the child's actual signed birth version and its in-force floor, independent of the parent's requested position. This works for filtered births, whose canonical frame need not share the parent coordinate. No synthetic cut 0 or parent-frame numbering in the child. The empty database remains readable immediately at its actual genesis. Use the engine event ordinal and partial-consumption rule on the new line for cursor/feed receipts. (`rust/crates/embedded/src/memory.rs:203–243,274–305,709–756`, `rust/crates/typed/src/changes.rs:18–45`, `rust/crates/tx/src/log_entry.rs:96–139`, `rust/crates/writer/src/pipeline/fork.rs:160–177,294–328,419–453`, Bijection `bijection/crates/store_embedded/src/lib.rs:220–257` and `bijection/crates/store_embedded/src/lifecycle.rs:786–823`.) |
| Exact restore and floor | Factor one admitted exact-cap path out of the signed cut lookup and restore fold. Accept a cut at or above the in-force signed restorable floor if it belongs to the branch and is still admitted. Check requested identity, version, home LSN and recorded time, recheck under the owner/family fence, and obtain a keeper-authenticated local opening or admitted inherited birth/floor proof. Resolve through the exact version, including at the floor or a dirty cap between catalog publications. Build the covering root inline and apply the exact cap with the current masks, monotone generation floors, clearance and deadline reconciliation. Below floor is a typed `CutRetired`. An undone, wrong-branch or future cut has its typed result. A timestamp lookup can never round an exact request down to an older cut. Retain ordered invalidation of the strict interior between cap and marker in version space and expose marker home LSN for incarnation, separate from marker version. For a changed Store restore, publish and attest one `Restored` marker, including its recorded cap and resulting reservation fence. Keep Store's current-public-head `Unchanged` response, including the optional kept fork, even when housekeeping has advanced the native head. Raw `MemoryDatabase::restore(head, time)` does emit a marker. If direct RTDB continues to expose that command, it must explicitly request a marker at the exact head through the same operation, even with nothing to undo. A retry of an already accepted restore must finish the same administrative decision and return its original marker. (`rust/crates/embedded/src/memory.rs:257–272,309–338`, `rust/crates/writer/src/pipeline/restore.rs:100–159,198–210,780–800,906–953`, `rust/crates/fold-persisted/src/history/restore.rs:225–237,263–283,300–322`, `rust/crates/writer/src/pipeline/floor_raise.rs:14–64`, Bijection `bijection/crates/store_embedded/src/lifecycle.rs:536–625,827–835`.) |
| Time | Store gives the common writer an admitted R55 window and commit-relative terms. Keeper-witnessed time assigns the commit and the predecessor enforces monotonicity. Preserve caller application valid-time values verbatim and evaluate relative terms at the original assigned time, including replay. Old Store lowering supplies an internal candidate timestamp from its own state. Raw `MemoryDatabase` accepts a requested time and rejects equal-to-predecessor, while observed time can advance by one. Keep this distinction in conformance through an explicit exact-time admission of the shared clock step, using an injected witness. If a direct production caller still needs exact requested system time, it must be monotone and admitted by the witness or get a typed refusal. Retiring that raw surface is an owner decision. (`rust/crates/embedded/src/memory.rs:557–561,627–631`, `rust/crates/tx/src/time.rs:38–52`, `rust/crates/tx/src/family/typed.rs:628–655`, `spec/writer.allium:223–228`, Bijection `bijection/crates/store_embedded/src/append.rs:421–437`.) |
| Tokens and feeds | Start a new token/key namespace at reinstall. Within the new engine generation, retain keys for every still-admitted artifact and bind tokens to purpose, database, relevant incarnation and scope, and the required cut or query context. Retain the typed semantics of legacy history pins, page continuations, partial commits, live witnesses, census holds and held Count answers. Stable engine generation does not remove existing invalidation by expired pins, floor, undo, erasure, incompatible scope or restore fences. Authentication should survive ordinary rotation while the old generation remains admissible. Every redemption still applies those checks. Ensure legally retained pre-cap reads and artifacts stay redeemable under their original contract. Carry explicit restore/generation transitions to feeds rather than losing the cursor silently. Bind held handles and recipes to the same admitted custody object through retirement and purge. Old token bytes, numeric cuts, empty initial head, and event IDs have no migration promise across repin. (`rust/crates/embedded/src/memory.rs:408–427,709–756,780–873`, `rust/crates/embedded/src/memory/retention.rs:170–222,307–325`, `rust/crates/database/src/read_tokens.rs:70–136`, `rust/crates/database/src/feeds/adapter_changes.rs:1–19,91–106`, Bijection `BIJECTION-ANSWERS.md:3–6`.) |
| R79 | Preserve `CutEvidence::Embedded` and `Verdict::Embedded` for a reply admitted by the local engine in the caller's trusted instance. Define the verdict by the local trust boundary. The log now has RAM frames, but this verdict offers no portable proof, does not update R79 `ClientState`, and cannot be accepted as evidence from a wire peer. Require a local typed reply/provenance at the verifier boundary rather than exposing the unbound unit variant to a transport verifier. The hosted exact-seal and placed certificate branches retain their existing checks. A local restore/fork opening for custody or Bijection's Store attestation is separate from the public R79 read verdict. (`rust/crates/embedded/src/memory.rs:70–78,1707–1719`, `rust/crates/history/src/certificate.rs:310–357`, `rust/crates/database/src/serving.rs:717–728`, Bijection `bijection/crates/store_embedded/src/read.rs:213–225`.) |

### Public cuts and signed housekeeping

Keep the Store head unchanged after reclaim.
An ordered `HistoryFloorRaised` is necessary for the native fold, and its version/LSN consumes native space.
The old reclaim only changes the retained boundary, while Store lowers its history window after submit and observes its current head again for lifecycle and expected-head operations.
See `rust/crates/embedded/src/memory/retention.rs:307–325`, `rust/crates/writer/src/pipeline/floor_raise.rs:14–20,39–64` and Bijection `bijection/crates/store_embedded/src/lib.rs:245–257,372–395`, `bijection/crates/store_embedded/src/append.rs:485–495` and `bijection/crates/store_embedded/src/lifecycle.rs:752–770`.

The common authenticated cut reader derives a public cut from the acknowledged native prefix.
The projection uses admitted record/section semantics and applied outcomes, with an exhaustive classification for the Store contract.
Visible cuts are genuine births, applied commands that own a Store commit, changed restore markers and live member resolution commits that the Store reports.
An applied standalone protection-generation raise, application event or ordered erase still has its public commit when its Store command earns one.
Pure history-floor, root, schema-admission bookkeeping, checkpoint, replacement and trim controls advance custody or the native frontier only.
Logical schema changes presented to the Store remain visible.
A frame containing an admitted public effect advances the public cut once, even when it also carries maintenance sections.
A sealed member's custody-only resolution has its exact native coordinate in the family settlement receipt and retains the member's previously sealed public cut.
An unknown classification or unverified control span makes the local projection unservable.
The hosted signed stream and existing hosted coordinate contract stay in force.

A projected cut contains the original public version, native home LSN, recorded time, frame or birth commitment and incarnation.
Capture pairs it with current authenticated native authority, in-force floor, mask and pins.
Maintain the projection in the verified fold and reconstruct it from signed cut/archive evidence or from a verified checkpoint of the prefix with the retained index and visible anchor.
Seal coverage and the anchor prove that a later native prefix skipped only authenticated controls after the selected public head.
An uninstalled acknowledged floor control, unknown prefix or inconsistent floor proof must be reconciled or cause a retryable refusal before delivery.
The Store consumes this evidence through common serving, without a Store-owned position allocator, a second fold or inference from a gap in version numbers.
Projection may create numeric gaps in the new generation.
All retained public positions and partial cursor coordinates remain exact.

Submit returns the original public commit and immediately observing head after a floor raise at a later native position returns the same commit, with the new signed floor now in force.
Choose reclaim floor targets among admitted public cuts and check the signed floor's version and recorded time against the exact target and live pins.
A below-floor public request is `CutRetired`. A hidden maintenance coordinate is outside the public coordinate domain and must refuse exact admission without rounding.
Pin and trim preserve the public anchor, exact history and original commitments even when physical media change.
Head reads and attestation name the selected public cut and the current mask/floor proof.
A feed can traverse authenticated controls and remember its native progress internally, but publishes only a public commit/cursor.
A control-only suffix gives no new public cursor, and a partial public commit is drained at its original ordinal before traversal proceeds.
A public commit with zero matching events may still advance the public scan frontier once its full extent has been examined.

Under the owner/family fence, an expected-head comparison binds database/scope/incarnation and the admitted public cut. Order or append still fences on the actual native predecessor and epoch.
Exact fork/restore asks the common verifier for the original public cut's native version/LSN/time and opens that exact data cap under current authorities.
Store restoring at its public head is `Unchanged` after reclaim. A changed restore publishes one public `Restored` marker and fences native authority.
Its strict undone interval is recorded in native database versions, projected to the public commits it invalidates, and its home LSN identifies the new incarnation.
Raw forced-marker restore uses the same operation with its explicit mode and derives the marker from the accepted native decision.
Exercise actual floor movement through Store, with immediate head, head-match, feed, exact fork, at-floor read/restore, just-below-floor refusal, current-head no-op and retry after interrupted floor collection.

### C10 fork admission from current authority

Use two independently authenticated inputs under the C10 family/owner birth fence.
The exact retained root and cap select contents, definitions, history, time and the parent's original evidence.
The current ordered admission predecessor (root plus acknowledged suffix) supplies the protection-generation floor and current mask.
Bind both facts, their database/line, epoch or ownership fence, and child identity to the admitted birth.
When a retained root already covers the older cap, it remains a valid source of data even if it cannot prove the live floor.
`Forks::fork_root` selects such a root in `rust/crates/writer/src/pipeline/fork.rs:684–706`. `open_fork` derives metadata from it in `rust/crates/fold-persisted/src/catalog/roots.rs:184–215`, and `DbHead::fork_child` inherits the generation floor from its supplied parent metadata in `rust/crates/fold-persisted/src/history/fork_child.rs:104–119,186–194`.
Reusing that root's floor as current would admit an obsolete generation.
This is the protection-generation floor, distinct from the restorable history floor and the tenure-fence register.

The owner recovers any acknowledged suffix, holds or validates current admission through the birth claim, and joins the retained floor with the certified live floor pointwise using `GenerationFloors` and `DbHead::with_generation_floors`.
Carry the whole monotone register through shared and filtered births, including protections absent in selected data.
Seal the joined register with the child's birth image and verified parent opening before registering the child or returning its initial head.
Reuse pages from the selected root, using an authenticated child birth image carrying the joined register where the compact parent-root reference cannot reconstruct it.
The reopen path loads that authority from the admitted birth and never re-derives it from the historical root alone or samples a later parent head.
If the parent epoch, mask or admission predecessor changes before claim, reacquire both proofs. After accepted birth, an exact retry finishes the same birth with its joined floor and any later family erase still applies by the ordinary family fence.
A failed, stale, or incomplete live-floor proof refuses birth before it is served.
The same shared join belongs on C10, with SHARD obtaining the current facts from every contributing owner at its admitted Home fence and passing them through the common birth port.
For `Registration::Never`, preserve the exact hosted oracle where the admitted floor is already represented by the root.
If the corrected suffix case alters a hosted golden artifact, record the intentional correction, obtain owner approval, and recapture and replay-check it under the adopted N = 1 drift procedure before enabling it.

The regression publishes a root covering V, raises protection P to G7 in a standalone append still only in the live suffix, then forks exactly at V without any erase mask.
Exercise both shared and filtered births without first publishing a fresh parent root, and reopen each child's exact birth.
A normal G6 put must return `GenerationBelowFloor`, G7 must pass floor admission, and the child must still contain the lawful data at V.
Race a raise against birth, then lose the birth reply. It must either precede the raise or carry it as ordered, and replay must return the original decision.
See the old embedded copy from the live head and its regression in `rust/crates/embedded/src/memory.rs:274–304,1880–1914`, `rust/crates/fold-persisted/src/history/generation_floors.rs:48–57` and `rust/crates/typed/src/judge.rs:1006–1013`.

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
| RAM log, sealed evidence, stages and their keys | Use the covered replacement below for whole-key records, including small mixed frames and staged parts that share a retirement key. Bind attachment evidence before retirement and protect newly written parts by their authorized outer attachments. Keep original commitments and payload-free replay facts. Close every path to the selected bytes, including archived frames, stage keys and leased plaintext. |
| Recorded answers and witnesses | Record the shared answer dependency evidence, including exact held-row attachments for answers over held rows. Retire a dependent body, key and cached plaintext when its own dependency is selected, while tokens preserve their typed refusal path. A scalar or a contribution that survives by law is represented by its allowed payload-free facts. |

These obligations extend the existing embedded data/files inventory to the canonical storage paths.
Use the current collector's reach and retirement model for roots, keys and file evidence, and preserve the log trim and protection boundaries (`rust/crates/erasure/src/passes/collection.rs:267–289`, `rust/crates/log/src/segment_log.rs:545–566,584–624`, `rust/crates/writer/src/record_protection.rs:113–155`, `rust/crates/database/src/read_tokens.rs:90–136`, `spec/erasure.allium:496–531`).

### Synchronous retirement of mixed frames

Use one covered replacement operation in the shared owner/collector pipeline for a mixed object whose physical key cannot retire one payload.
A small frame keeps its existing encoding, commitment and record key.
`SegmentLog` seals and opens the complete frame and `RecordKeys` punctures at frame granularity.
The present roll/drop path waits for covered segments and does not provide a selective replay projection for retained exact cuts.
See `rust/crates/log/src/segment_log.rs:520–544,551–574,595–626`, `rust/crates/writer/src/record_protection.rs:113–155`, `rust/crates/writer/src/pipeline/flush.rs:739–766` and `rust/crates/writer/src/pipeline/cut_evidence.rs:263–305`.
An erased row can share that key with a lawful H image and an unrelated row. Leaving the key open leaks the row, while puncturing before replacement loses the survivors.

1. **Claim.** Preflight the covered rewrite under the family claim, using the exact outer-attachment inventory and original frame identities to fund the worst affected segments, roots and mixed objects.
   Maintain a bounded inverse index from the canonical outer attachments and dependent answers to their frame/part, page and key custody as those copies are admitted.
   Bind each inventory posting to authenticated source evidence and the exact payload ordinal and current aliases. Revalidate it against the original opening at rewrite.
   Index recovery follows acknowledged append/replay and object publication. A stale, incomplete or unexplained index prevents settlement.
   The acknowledged erase identifies its selected units and the members that owe retirement.
   Fence delivery and new key/plaintext acquisition for selected custody before exposing the accepted mask. Resolve the acknowledged prefix before serving if any installation is interrupted.
2. **Cover.** On the caller's task, force an authenticated roll when a selected source is in the open segment, even if ordinary thresholds are far away.
   Retain the old extent and original seals until the replacement is admitted.
   Stream authenticated originals under the retirement permit and materialize an exact retained projection under the claimed mask. This covers every still-admitted cut and event ordinal, including pinned changes, held answers, inherited views, exact caps, unaffected sections and surviving staged or wide decisions.
   Build versioned roots, lawful change/replay material and necessary payload-free folds, with reachability and fresh keys for survivors.
   A latest-head checkpoint alone is inadequate when an older cut still exposes a survivor.
   Record the original branch, version/LSN, time, schema and frame/batch commitments, the mask and erase identity, exact coverage and the replacement digest in a typed authenticated retirement fact from the common writer/keeper authority.
   Admit it only against the verified original opening and actual retirement inventory before any puncture.
   This fact attests to the lawful projection and commits its new digest. Preserve the old commitment as evidence and discard any salt or preimage material that could recover selected plaintext.
   Preserve the old exact evidence and native-to-public cut index independently of the replay bodies.
3. **Install.** Publish the covered root and replacement, prove that all admitted retained views and dependent references can reopen through it, and record its checkpoint/retirement admission under the original erase/member identity.
   Redirect all internal readers to the admitted projections under the fence before closing the original key paths.
   Defer ordinary covered-drop puncture and trim of the affected extent until the replacement's coverage and its dependent references are admitted.
   Keep the signed floor and cursor coverage intact. If legal pins still block a physical segment drop, puncture the original recoverable paths after coverage admission and keep only ciphertext and payload-free evidence as the applicable retention contract permits.
   Use covered trim only when Logkeeper also admits the segment drop.
   A missing part or original body without the matching authenticated retirement fact is corruption.
   For staged custody, reuse the exact key-allocation retirement check from R87. Writer's `PublicationPages::staged_payload_retired` and `Directory::retired_for_scan` already distinguish proved puncture from read failure (`f24bae2d87`, `rust/crates/writer/src/pipeline/writer/publication.rs:167–185`, `rust/crates/writer/src/publication/directory.rs:339–359`). A replay projection additionally needs the replacement and coverage proof above.
4. **Retire.** Puncture the old record keys and every archive/staging alias that can open the selected bytes, settle required storage deletion and reclaim allocator/cache ownership.
   Track key leases, decrypted frames, scratch buffers and pinned materializations under the same retirement gate. A logical pin keeps the cut and may reacquire the replacement. It cannot grant an independent engine-owned key or plaintext lease that escapes revocation or drain.
   Require every preexisting holder to release or revoke before the barrier can certify destruction, with owned decrypt buffers disposed under the provider's retirement contract.
   Inline operations run to that barrier or return committed-but-unsettled when they cannot finish immediately. A subsequent caller pump resumes it. A detached worker or lease timeout cannot be the success condition.
   The engine's custody boundary excludes copies already delivered to callers under lawful earlier reads.
5. **Discharge.** Persist the covered replacement identity and per-object retirement evidence before settling the member.
   A repeat after roll/install/puncture checks the acknowledged checkpoint, outstanding leases and retirement journal, and finishes the same discharge without another resolution decision.
   Reopening authenticates the redirect before using it. Missing or inconsistent evidence after acknowledgement keeps affected serving closed until reconciliation.
   A Store success follows settlement for every linked member, including sealed custody and any retired owner still reachable through the family.

Test a small mixed open frame with source, direct H image and unrelated row at a pinned cut, and a second case mixing G1 and G2.
Inspect the acknowledged original and surviving exact read, restore, feed and archive after retirement, and verify that old frame, keys and prior engine leases cannot recover selected payload.
Interrupt after the roll, after replacement admission and after key puncture, with and without a still-open lease.
Use the shared operation for the local synchronous completion obligation. The hosted `Registration::Never` small encoding, plaintext and store-unit golden remain intact, including its existing completion policy. Ordinary hosted commands do not execute the additional inline custody barrier.
Any future change to that hosted oracle requires separate behavior approval, recapture and replay compatibility per the adopted N = 1 note:127–132,245–258.
No branch around canonical per-owner order, append, fold or replay is needed.

**Separate the completion points.**
Before acknowledging a claim, complete capture and stage all necessary hold and custody inputs, including the envelope, member plan, funded credit and any wide output of the judge (§4).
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
The local proof of settlement covers the live family's inventory. Hosted regional discharge retains its existing evidence obligations.

**Resume from the acknowledged fact.**
The folded receipt, family mask and resumable debt identity must be recoverable from the acknowledged prefix, independent of whether the caller received the reply, and must outlive the relevant history cuts.
Today the Store records its retry envelope after the native order call, and WriterCore can get an acknowledged prefix before installing its fold and finishing receipt work.
See Bijection `bijection/crates/store_embedded/src/append.rs:439–448,485–495` and `rust/crates/writer/src/pipeline/writer.rs:3031–3082,3095–3123`.
Stage the canonical Store envelope and its fingerprint, issuer/key and exact membership plan, held-output recipe or manifest, mask and reserved debt before claim.
The terminal acknowledged fact commits their identity with the original outcome and issuer cut. Its proof identifies the same immutable preparation on readback, including after history collection compacts the log into authenticated generation custody.
A synchronous claim has this authenticated reference even when its own judged append fits one conventional frame. A wide claim binds the same reference to its bounded decision manifest.
The envelope is normalized over the Store fields covered by retry identity, including basis and seal, with any payload-bearing copy protected and eligible for redaction under the original laws.
The generation ledger retains the identity and original outcome classification if that body must be retired.
Record member obligations in a stable order by family identity. For each member use a key derived from the issuer's acknowledged erase and that member, and distinguish planned work, an acknowledged resolution with its exact engine and Store boundaries, and a discharged retirement.
Store reconstructs its original envelope and boundaries from these facts before responding. No post-return map write provides the first copy.
Recover after parent or child ack by reading the same prefix before judging or admitting new work. A lost reply after full discharge asks for the original outcome again.
Before the claim, resource refusal has no row, mask or status effect.
After acknowledgement, preserve the original retry envelope, committed receipt, and member obligations. Report committed-but-unsettled or unknown outcome according to available evidence.
An exact retry under the current serving identity reads the receipt before fresh clock, guard or turn admission, reconciles any missing acknowledged fold and drains the same remaining members, with no new erase.
Claiming one member resolution is idempotent by erase/member identity, with separate records for its ordered cut and the proved retirement. Retry finishes incomplete retirement without another marker.
A replay after full settlement returns the original receipt and recorded Store boundaries.
On evidence of failed fold or partially reconciled custody, fail closed for affected reads and newer writes until the current mask and prefix are installed.
Use the existing signed R53 retirement/status projection for its own archived-evidence transition (`8b0bb56dcb`, `spec/erasure.allium:243–245`). An archived erase status and the internal per-frame coverage fact certify different transitions, and completion requires the corresponding member evidence.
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

Keep the existing small encoding and use §3's covered replacement when it mixes retirement units.
For a decision whose packed frame would exceed the log bound, add a shared append representation with a bounded authenticated decision manifest reference in the terminal frame.
Carry the prepared canonical sections by reference through the same judge and prepare/ack/fold operation.
Reuse the staged-publication unit-key and object publication discipline (`rust/crates/writer/src/pipeline/writer/publication.rs:69–88,115–161`), without exposing part commits to callers or writing a separate embedded log format.
Set a maximum canonical decoded size, part size/count and total work budget during admission.
Use immutable content-addressed protected parts, with ownership, ordered part hashes, exact decoded lengths, schema, decision footprint, scope/epoch, predecessor, assigned version/time and retry fingerprint bound to the single terminal manifest.
Parts are prepared and fetchable before claim, remain invisible to reads and history until terminal ack, and are collected on proved abandon or retained on unknown completion until reconciliation.
Copy, replay, fork/restore and collection must resolve the same authenticated manifest and account for each part's attachments and retirement before any covered trim.
Bad, missing, reordered or oversized parts prevent installation and preserve the mask already in force.
For synchronous erasure, the collector retires only selected custody. A mixed part uses the covered replacement in §3, and every retired part has an authenticated replay projection that proves what each missing attachment means.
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
| Automatic expiry nomination and apply | The same C7 planner and ordered recheck below serve solitary Home and placed owners. SHARD supplies captured placement, current authority and transfer of moved nominations through the owner port. |
| Local release and reclaim | Use common floor/restore/pin and collector machinery. Seal stops write admission while retained reads and family purge still work. Drop removes the member's readable and mutable custody under the family permit and preserves referenced data only through a surviving owner with the same erasure liabilities. Reclaim clamps to live feed/census/history/fork pins, raises the signed floor before trimming, and runs its required collection on the caller with the unchanged public head from §2. Receipt and erase-status survival follows the generation ledger budget. (`rust/crates/embedded/src/memory.rs:342–359`, `rust/crates/embedded/src/memory/retention.rs:165–224,285–325`, `rust/crates/writer/src/pipeline/floor_raise.rs:14–64,79–108`, `rust/crates/writer/src/pipeline/fork.rs:430–454`.) |

### LatestRows on the shared bounded feed

Place the typed page finalizer in Database serving below both Embedded and Adapter Server callers.
Keep `rtdb_typed::changes::retain_latest_rows` and `RowChange::coalescing_key` as the shared operators.
The present embedded entry validates the table, bounds the ordinary page, then coalesces it. Hosted does the equivalent with the event-page projection and an interest-qualified key.
See `rust/crates/embedded/src/memory.rs:658–684,3542–3569`, `rust/crates/typed/src/changes.rs:137–176` and `rust/crates/adapter-protocol/src/pages.rs:88–97,230–265`.

Admit the interest against captured table definitions and reject valid-time tables. Preserve the hosted event-pages requirement for this mode.
Resolve authorized, masked changes and choose the ordinary bounded prefix before compaction, including group, event and byte limits applicable to that caller.
Adapter-specific encoded sizing may supply the bounded prefix to that finalizer, with its exact original progress, without reimplementing selection of latest rows.
Keep the original `through`, partial-commit event/interest position and all event identities, even if compaction removes a group.
Within the bounded prefix, key `LatestRows` by interest and the canonical row key, including place. A raw single-interest call supplies one stable identity.
Clear before-images for those point changes, preserve schema and other non-coalescible events, and leave ordinary change interests intact.
Sign and release only after the common delivery check.
For A and B at cut 2, replace A at 3 and delete A at 4, a two-group page keeps B at 2 and the replacement at 3. Resume returns the delete at 4.
Also split a commit by event limit, put one row in two independent latest interests and an ordinary interest, include the same id at two places, and test valid-time refusal in both assemblies.
Land these cases before any raw `latest_rows` or hosted projection body is deleted.

### C7 expiry at a fixed owner cut

Admit a capture with the database, branch/incarnation, owner identity and tenure, placement epoch and retained cut, its exact index root and overlay, and one keeper-witnessed lower cutoff.
The cursor is an exclusive `(expiry, table, key)` bound to that capture and scope.
Resolve each candidate's table generation and cell with the captured locator and placement.
Nominate only a deadline that this owner held at the captured cut. Its nomination carries that cell, captured owner fence, row version and exact deadline/arming identity.
The solitary Home presents the one-owner placement to the same planner.
The continuation advances over the original captured index order, including examined non-owned candidates, with the original capture pinned until exhausted or invalidated. An earlier-sorting live insert or a handoff cannot change that index order.
See current owner filtering in `rust/crates/shard/src/owner/writer/row_expiry.rs:213–247,253–271`, the single-owner selection in `rust/crates/writer/src/pipeline/expiry/owner.rs:135–159,185–195`, and the adopted N = 1 C7 rule:185–196.

Apply under the current ordered owner/tenure fence, checking that the cell is still owned by the same seat and tenure, then current row version, exact expiry/arming identity, witnessed due status and mask.
A matching, still-due nomination can expire once. A changed or gone row at the same owner can retire only the superseded nomination.
If ownership moved or the tenure was lost, the giver cannot expire the row, retire the receiver's debt or report that due work completed.
The handoff binds the per-cell expiry index and outstanding arming/debt to the receiver's certified state, with the receiver arming or reconstructing it before serving that cell. Until the transfer proves custody, outstanding work remains pending and retryable.
The giver may continue enumerating its fixed capture and report transferred or pending work separately from applied or stale work.
A split place uses the cell locator and cell ownership throughout. Unresolved placement yields a typed retry or refusal.
Use the C7 port for both assemblies and exercise transfer between pages and between nomination and ordered recheck, including unchanged row identity/expiry, a same-owner replacement and a place shared by two owners.
Assert that the old owner never deletes or disarms transferred work and that the receiver can finish it.

## 5. Bijection repin and acceptance oracles

**Store boundary.**
Keep the Store-facing port, retry/envelope and lifecycle outcomes, suspension and admission policy, and scheduling entry points.
Replace the concrete embedded engine constructor and implementation behind the port at the repin.
Keep the Store directory/serving identity and any Store-specific signing policy at that boundary, sourcing the public head and its exact coordinates with current floor and mask from the admitted projection in §2.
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
Freeze the following wide and family workloads separately from point-write qualification.
Fix the seed, key order, labels, pin and fork order, provider limits, witness times and fault schedule before sampling. The following limits are proposed acceptance gates for that frozen setup.

| Caller-facing workload | Total completion work and largest single call | Owned bytes and residue |
| --- | --- | --- |
| Wide Store submit. Use 1 KiB incompressible row values in canonical key order with a fixed mixed label/attachment schedule. Calibrate canonical encoded totals to 64 KiB below and 64 KiB above the packed 4 MiB frame boundary, then to the 64 MiB supported canonical maximum. Use parts of at most 1 MiB. Fully drain the change/feed cursor in a separate read trace. | At most 900 million retired instructions through commit and required maintenance at each boundary, and 12 billion at maximum. Each limit applies to both an unfaulted complete call and the sum of attempted call plus one faulted retry through settlement in separate before-terminal, after-terminal and before-reply traces. For the 4 MiB workloads, any single submit, recovery or reclaim call is capped at 650 million instructions. The maximum-size counterpart is capped at 9 billion per call. A fully settled exact retry costs at most 100,000 instructions, with zero rejudged rows, payload-part fetches or appends. | Peak increment over pre-call ownership of at most 16 MiB at the two boundary sizes and 160 MiB at the maximum. At most one extra 1 MiB decoded part in the replay/retirement streaming window outside the staged and folded ownership already charged. After releasing data and pins and completing floor/trim/collection, at most 2 MiB growth over pre-case working custody plus at most 128 KiB of receipt/manifest metadata growth. |
| Sparse family erase. Parent and three descendants, one sealed descendant and one pinned retained cut per descendant. Use 32,768 deterministic 1 KiB row versions in aggregate, sharing inherited identities and leaving exactly one selected source identity present in all four members. Pack each mixed source extent with a direct lawful H image and unrelated rows, with at least one source in an open segment. | At most 1.5 billion retired instructions through issuer and linked settlement, and at most 1 billion in any one caller call, including an auto-drain call that performs the whole operation. Authenticate the indexed inventory and visit affected segments and reference edges once per retirement attempt, with no row-materialization scan of unaffected family segments. | Peak increment at most 32 MiB over the measured starting custody. After settlement and collection with pins still live, at most 2 MiB above a matched survivor-only control with the same cuts and references, excluding at most 256 KiB of new generation metadata. |
| Dense family erase. Use the same family shape and total input, with 8,192 independently sourced selected versions and at least 8 MiB of lawful hold output that must pass through the wide terminal representation. Include a filtered child and a selected dropped generation still admitted by a pin. | At most 12 billion retired instructions through issuer and linked settlement and 9 billion in any one caller call. Charge the held-image materialization, forced roll and covered replacement to that operation. No second full family inventory on acknowledged retry. | Peak increment at most 192 MiB. After settlement and collection with pins still live, at most 8 MiB above the matched survivor-only control, excluding at most 2 MiB of new generation metadata. |

Each family trace runs normally and with one injected interruption at parent acknowledgement, a linked child acknowledgement, admitted replacement and first key puncture, in separate repetitions.
For every interrupted repetition the initial call and all calls required to discharge the original obligations share the total cap, and every call is subject to the single-call cap.
Charge pending work when it runs and record which caller incurred it. A fully settled exact retry in either family case is capped at 200,000 instructions and zero scans of retained row payload or new appends.
Use the same pinned-view survivor control and after-reclaim measurement for paired runs, including lawful new held images in the reference custody.
Meter peak owned bytes once across the live engine and providers, including decrypted buffers, leases, replay indexes, temporary roots, staged bytes, receipt/debt and retained copies.
Measure peak during the longest call, across the trace, and at quiescence. Report allocation counts by call and assert zero filesystem, runtime, network or worker activity.
Measure absolute caller work independently of amortized throughput. A late drain must fit the applicable individual and total limits.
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

1. **Contracts, graph and composition.** Decide §2's Store projection and R79 boundary, ledger/manifest capacities, raw direct commands and admission rules. Land the named edges and Embedded's real inline `DomainReclaim` composition, including signed parked-floor, terminal retention and successor bindings. Capture the old Store and hosted baselines before shared extraction.
2. **Shared passive seams.** Extract common capture/delivery and shared prepare, append acknowledgement and fold behind both drivers, including entropy injection and the authenticated published-cut projection. Build the inline Logkeeper role provider and reach only RAM media. Verify first-poll readiness and real reclamation in a legal fixture. Solitary Home B6, inline sequencing B1b and C9's one book at reserve, admit/check, finish and restore fence are prerequisites to production opening. Keep the hosted oracle through B1a/B4/B6 and subsequent applicable C steps.
3. **Retained lifecycle and capture only.** Land exact version/LSN lookup and authenticated genesis, dirty shared and filtered birth/restore, C10 current-floor join, signed floors and trim/reclaim under the family authority. Land sealed retention/drop and fallible family inventory under the fence. The legacy public engine continues to serve. Shared fixtures can capture and preflight a claim, with activation deferred to phase 4. Probe joining, mutation and retention loss during capture.
4. **Install all acknowledgement and custody prerequisites, then enable settlement.** First land the shared generation-lifetime receipt, immutable Store envelope, pre-funded member/debt and replay contract, wide terminal manifest and protected part lifecycle, and synchronous covered retirement for small mixed frames. Establish that the acknowledged issuer and per-member claims can be recovered from those facts and admitted custody evidence, including wide held-image expansion, exact retries, re-open and failure between publication and puncture. Then enable fallible capture/claim, immediate masking, issuer settlement, ordered linked pumps and same-decision resumption under the replacement assembly. Store auto-draining uses that exact path. Activation covers the full admitted erase envelope. Complete common census, count/held answers, witnesses, reservations, bounded LatestRows and other feeds, deadline/reaction and C7 fixed-cut expiry before their old owners retire. These latter operations can land independently while the replacement entry stays dormant.
5. **Replace the entry and delete by ownership in one coherent cutover.** Repoint conformance's parent/child fixture and embedded/host/adapter integration consumers before or with removal of any old call. The replacement constructor is the sole embedded engine entry. Remove legacy submit, receipt and turn logic once the new ordered operation owns them. Remove private read, predecessor, census, answer and feed maps after the shared capture and LatestRows finalizer cover all projections. Remove deadline and expiry state after shared operations own the work. Remove family, retention, fork and restore purger and snapshots once shared custody owns all reachable content. Tidy removals require all consumers and every old binding resolved at deletion. Remove `MemoryDatabase` and old imports, with no aliases. The unrelated query/session fixture stays in its own role. Release the full RTDB replacement and pin Bijection to that exact revision.
6. **Repin acceptance.** Update Store assembly and retry/lifecycle evidence to use the admitted engine and reinstall. Re-establish cursors, tokens and witnesses. Qualify through real Store calls, seeded replay, hosted golden and numerical wide/family gates once verification is authorized. The repin waits for each prerequisite and applicable owner decision.

The in-tree concrete calls are `rust/crates/conformance/src/memory.rs:20–38,42–62,79–91,231–235`, `rust/crates/embedded/tests/typed_submit.rs:1–27`, `rust/crates/adapter-api/src/typed/purge.rs:198–209` and `rust/crates/host/tests/session_serving.rs:4095–4112`.
The unrelated query fixture is defined at `rust/crates/query/src/context.rs:1556–1565`.
Re-scan workspace imports and shell bindings immediately before the cutover.
Bijection pins RTDB by Git rev in `Cargo.toml:90–100` at its cited revision.
The reservation prose reference is also owned by SHARD (`rust/crates/shard/src/multi/home/reservations.rs:49`). Request that its owner update that reference.

## 7. Owning specs, proof obligations and future regression cases

Update each owning Allium spec and its architecture record with the behavioral landing that moves the implementation.
Keep the same laws and mutant strength as the bound sources disappear.
The regression designs below belong with the behavior they check. The note records their inputs and observable results. Executable test code lands with the implementation.
The owning spec for authenticated retirement and failed collection is also `reclamation.allium`.
This commit has no gate change or persisted-name vanish-diff.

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
| `spec/writer.allium:121–126`, `spec/history.allium:21`, `transaction.allium` reaction and sweep, `spec/shard.allium:333–346`. Bindings include `row-deadline-head`, `shard-sweep` | Move explicit fire and fixed-cut nomination to per-owner operations with separate ordered deletion. Keep existing arming and selected-append cursor mutants. Add mutants for an early/stale event, a later index root on page two, inclusive continuation, accepting a stale expiry after replacement, dropping the capture before paging ends, using today's placement at nomination, and retiring transferred work at the giver. |
| `read.allium` and `history.allium` published cuts and bounded change projections | Mutate a pure floor record into a public advance, omit an admitted restore marker, advance a cursor across a control-only tail, coalesce beyond the bounded prefix, or merge two LatestRows interests. Exercise the real Store after reclaim with an actual floor raise, and both assemblies under exact, partial and multi-interest feeds. |
| `history.allium` C10 birth admission and `erasure.allium` generation floors | Mutate the birth to sample only retained metadata or to omit the live join on reopen or filtered birth. The old-root fixture raises a protection that does not occur in the child's selected rows. |
| `reclamation.allium`, `storage.allium`, `log.allium` and `erasure.allium` covered mixed retirement | Add controls for retire-before-cover, missing projection at a pinned cut, treating missing bytes as a valid projection, or certifying with an old usable key lease. The two small-frame fixtures and interrupted wide settlement exercise the actual shared owner's recovery path. |

The old direct embedded bindings are enumerated by searching `verification/rtdb/shells/` for `embedded/src/memory`. Examples include `verification/rtdb/shells/cut-verifier.json:33`, `verification/rtdb/shells/embedded-reservation.json:8–35` and `verification/rtdb/shells/held-image-erasure.json`.
Record the exact original law and mutant for each MOVED row when the implementation changes that path.
Any actual GONE BY DESIGN row needs an approving spec or decision citation in that implementation commit, including a current literal structural premise if the owner elects to retire it.
No proof or shell is removed here.
Any future persisted-name vanish-diff uses the reasoned persisted snapshot update, with format authority and migration handled by the relevant implementation lane.

## 8. Owner decisions and lane handoffs

The SHARD handoff is confined to B6's real solitary Home, B1b's inline sequencer, C9's shared reservation book and restore fence, C7's certified cell/tenure and expiry-debt transfer, and C10's current floor/mask proof at birth.
SHARD also owns cross-owner Home family capture/claim, ordered linked owner resolution and placed collection evidence. It passes exact facts and receipts to the shared per-owner operations.
N = 1 keeps reservations in memory.
No new cross-owner single-log implementation is part of this design.
Logkeeper owns the supported inline R88 provider and coverage attestation surface, including opening the original evidence, enforcing retirement admission and preventing key reacquisition.
Bijection owns the Store repin, scoped identity, optional signing policy and the acceptance cases through real Store calls.

| Decision | Consequence |
| --- | --- |
| Adopt the named crate graph amendment and confirm the solitary Home milestone order. | Embedded composes its real inline retirement adapter in its current band. Database owns common serving. SHARD supplies the Home/owner authority ports above and the adopted C2 inputs needed for retained collection. |
| Confirm Logkeeper's supported local admitted configuration and trust root. | It must support real fenced acknowledgements, replay, exact local coordinate openings and covered trim on the caller. Decide how Bijection signs, translates or exposes local Store evidence. Keep R79 local provenance and wire trust distinct. |
| Confirm disposition of raw RTDB requested-time submit and forced-marker-at-head restore. | Bijection needs neither caller commit time nor a marker for Store's `Unchanged` case. Direct callers need the explicit monotone, witnessed admission and marker option in §2 if those contracts remain. Retirement or a narrower witness policy for existing direct callers requires explicit approval. |
| Approve the admission capacities and acceptance limits. | A fixed memory budget and generation-long retry identity imply a typed refusal when a live generation exhausts its ledger. Agree on the supported maximum wide envelope, proposed numerical gates, and budget for mandatory retention and settlement. Any intentional decrease in supported wide submissions or inability to meet the latency ceiling needs an explicit owner trade. |
| Confirm token eligibility wording and public determinism scope. | Preserve usability of all still-admitted artifacts in the generation, including through benign key rotation and retained history, with existing floor, erasure, undo and incarnation semantics. A stronger promise of redeeming through an actual closure or undo needs an independent semantics decision. Approve which ciphertext-dependent public fields must match byte-for-byte in seeded simulation. |

## 9. Review findings and their resolution

Design responses are specified below. Runtime correctness and cost remain to be verified with the implementation.

| REVIEW-2 finding | Resolution and distinguishing regression |
| --- | --- |
| A · HIGH · synchronous selective retirement of small frames | §3 forces roll, admits retained replacement coverage before whole-frame puncture, and drains leased keys/plaintext before success. Pin an open small frame containing source, H image and unrelated row, and separately G1 and G2. Erase, reopen, restore, read exact and resume feed. Assert the original evidence and survivors remain, with the selected bytes unreachable after every interrupted retirement retry. |
| B · HIGH · settlement scheduled ahead of its acknowledgement contract | §§3, 4 and 6 move activation after generation receipt, pre-funded envelope/debt, wide held-output manifest and small replacement. A one-mutation erase with over-frame held output must retain the exact envelope and original per-member receipts when interrupted after parent and child ack. An exact retry returns the original decision and uses its original funded work. |
| C · HIGH · signed floor raise advances Store head | §2 derives an authenticated public anchor and admits the true native predecessor separately. After a reclaim that actually raises the signed floor, the Store still observes its originating public cut for head, feed, expected-head, exact fork and head restore. Reopen after interrupted collection and exercise exact floor and just-below-floor reads. |
| D · HIGH · old retained root supplies stale generation floor | §2 requires a C10 fenced two-input birth and seals the joined floor, including protections absent in selected data. Fork shared and filtered from an old covering root while a standalone G7 raise lives only in the suffix. Reopen birth, refuse G6 and admit G7, with the lawful old cut still readable. |
| E · MEDIUM · no legal inline reclaim composition | §§1 and 6 add the narrow `embedded -> erasure` edge and the Embedded-side `DomainReclaim` binding to real executor services. Collect retired objects in the legal passive fixture, including an ended member with live references, and fail closed on unreadable retained-floor evidence. |
| F · MEDIUM · LatestRows falls out of the deletion sequence | §§4 and 6 give Database the shared bounded page finalizer before old methods are removed. A/B at 2, replace A at 3 and delete at 4 yields B/replacement on page one and the delete on resume, with original partial cursor and separate interests. Valid-time tables refuse. |
| G · MEDIUM · C7 captured ownership and moved work | §4 binds captured placement and cell to nomination and current owner tenure to application or retirement. A handoff between pages and between nomination and apply leaves the old cursor fixed and the moved work with the receiver. A same-owner replacement retires only its former nomination. |
| H · MEDIUM · wide and family cost has no acceptance limits | §5 sets total and single-call retired-instruction limits, peak owned bytes and after-reclaim residue for wide boundary/maximum and sparse/dense family fixtures. Charge forced roll, sealed/pinned members, fault recovery and exact retries. |

The full round-1 disposition is retained here. The four rows identified as partial in REVIEW-2 carry the additional closure from revision 3.

| REVIEW-1 finding | Status in this design | Design and regression |
| --- | --- | --- |
| 1 · HIGH · synchronous family settlement | Retained | §3 distinguishes immediate mask, raw issuer completion, raw member pump and Store family-wide success. Retry after issuer or child acknowledgement finishes the same recorded member cut. |
| 2 · HIGH · FINAL RULE physical selection | Completed by A | §3 binds the outer attachment to every copy and provides covered replacement for whole-key mixed frames. Exercise subject, H/lift, G1 and G2 and surviving exact evidence. |
| 3 · HIGH · retained-family prerequisites | Completed by B | §6 puts retained lifecycle and capture in phase 3 and activation after receipt/envelope/debt and both retirement representations in phase 4. Incomplete inventory refuses, and dense held expansion resumes its existing claim. |
| 4 · HIGH · first-poll reads | Retained | §1 makes common capture/delivery finish on first poll through real Store head/exact, census, held answer and indexed registration. |
| 5 · HIGH · exact lifecycle coordinates and time | Completed by C and D | §2 retains version versus LSN, exact restore and R55 time, adds authenticated public head projection and binds live fork admission independently of retained contents. |
| 6 · HIGH · graph and N = 1 order | Completed by E | §§1 and 6 name the legal executor adapter before the fixture and gate production on B6/B1b and C9 with existing hosted byte and operation-count oracles. |
| 7 · HIGH · retry lifetime | Retained | §§3–5 keep generation-long identities, exact retry before new clock/turn, pre-funding, undo/redaction and refusal on new admission exhaustion. |
| 8 · HIGH · atomic wide batches | Retained | §4 keeps staged protected parts behind one terminal decision and version, plus missing/reordered-part and partial-feed cases. B tests this path after hold expansion. |
| 9 · MEDIUM · salted commitments | Retained | §5 injects record, filter and compared commitment inputs and compares seeded runs of the replacement. |
| 10 · MEDIUM · fixed-cut expiry continuation | Retained and extended by G | §4 retains exact cut, cutoff and exclusive continuation, adds captured ownership and tests ordered recheck after handoff or replacement. |
| 11 · MEDIUM · moved and unbounded cost | Retained and extended by H | §5 keeps ordinary/cold/lifecycle/sustained limits, adds wide/family per-call and residue gates, and charges actual archive/trim/collection and retry work. |
| 12 · MEDIUM · local R79 verdict | Retained | §§2 and 7 keep typed local evidence and unchanged R79 verifier state. The transport downgrade mutant stays required. |

The repin waits for coverage of all the regression cases above.
The design uses the existing public protobuf surface. No new fields, enum numbers, RPCs or proto blob changes are proposed.
The internal admitted replacement, receipt and birth facts must be versioned and admitted by their implementation owners. They do not consume public wire numbers.
