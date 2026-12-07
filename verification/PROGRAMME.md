# RTDB verification programme

Nov 21, 2026 · Sacha Ichbiah

Nine workstreams remain before RTDB can claim its requirements end to end; each brief below is self-contained so it can be handed to one agent.
Source of truth: `dev/doc/rtdb-formal-verification-design.adoc`, `dev/doc/structural-redesign.adoc` and `verification/results/2026-11-21.adoc` on RTDB main.
This programme supersedes the earlier Claude Docs copy after the second structural review.

The [kernel design](kernel/README.md) and [applied decisions](kernel/DECISIONS.md) govern the current rollout.
The [kernel guarantees](../dev/doc/rtdb-kernel-guarantees.adoc) state the observable contracts for that rollout.
The workstreams below retain the original programme numbering and evidence.
Kernel wave ownership, proof ports and gate requirements use the numbering in the unified design.

Under J27 and J32 the RTDB funding, settlement and custody models retire as Bijection establishes their applicable obligations in `Laws/*`.
The guarantee text names Bijection's `Scope.g21` and `Scope.g22` for those composed laws.
J33 gates removal of the legacy Store server on Bijection W7 S10 at a pushed Bijection revision.
RTDB W11 owns the new protocol and W8 wires its serving endpoints.
Bijection's D4 removes the regional controller and selects the installed adapter for release and local startup.
The live S10 gate still has to exercise the provider selected by that change. [Bijection D4 source](https://github.com/bijectionhq/bijection/commit/69a1cf16f42ee826609d381c2fab96d17f0d56c0)
Bijection's draft-4 funded timing decision uses the original authenticated Store commit reference and its recorded time against the exclusive cutoff.
The authorization commit strictly follows the guarded read basis within the same Bijection installation generation.
Recovery checks that order before requesting custody and matches the act, cutoff and authenticated commit on the retained decision. [Bijection timing decision](https://github.com/bijectionhq/bijection/blob/5e7f275b6379f939a443d838811726cc1af1a047/verification/kernel/DECISIONS.md) · [Original authorization binding](https://github.com/bijectionhq/bijection/commit/8a25929b8be297e02eb92f469d5fdb9a226cbdc3)
The live adapter gate still needs to show that Apply, held Read and replay agree on the authorization position, its recorded time and the digest of the original RTDB frame.
The independent inclusion check must verify the sealed keeper record and establish its authenticated opening at that same cut.
A `Conflict` receipt additionally binds the definite guard refusal to the original Admit, act, effect MAC and guarded basis, with a later receipt commit for that act in the same database. [Bijection refusal decision](https://github.com/bijectionhq/bijection/commit/df3114644902a7f5dc18bb5cfad5a2b4663f2c61)
Funded recovery checks an authenticated loss against the original database and exact positions of the affected authorization or effect receipt. A restore affects positions strictly between the cap and marker, and declared loss affects positions above the surviving head. [Bijection loss scope](https://github.com/bijectionhq/bijection/commit/8f3b77b3b2f3d08a01c9fe2d2e31f6345612a9fd)
The funded recovery controls exercise the cap and the marker independently and preserve each boundary position when deciding whether a receipt was discarded. [Restore loss boundary controls](https://github.com/bijectionhq/bijection/commit/57e2d81cd185031d288e902b3ea838887bcbe57c)
The holder's new Submit frame encodes the principal, retry key, fingerprint and original decision together.
Its applied receipt pairs that decision with its original cut and the outer frame digest from authenticated read-back.
The Flight data route binds a journal and tenure epoch, then resolves the submission as one adapter operation in the ordered transaction pipeline.
The live route still needs to reproduce both an applied effect and a refusal after restart. [Durable Submit frame](https://github.com/bijectionhq/rtdb/commit/f6ccfc2035a409953437d10ade6465e3bb9168c5) · [Ordered resolution](https://github.com/bijectionhq/rtdb/commit/f544663ba4ff7ac109eed965a291aad549334959) · [Flight Submit](../rust/crates/adapter-server/src/adapter.rs)
Submit receipt expiry uses the folded keeper-witnessed lower bound and the configured database retention subject to the current history window.
The configured retention defaults to one day.
The retry gate needs to preserve an expired verdict across a history-window widening, with both a retained receipt and a receipt already outside readable history. [Receipt expiry](https://github.com/bijectionhq/rtdb/commit/c8da9200fc) · [Database retention option](https://github.com/bijectionhq/rtdb/commit/29d85957976b31ef6ad1b69bb6a0aaa2730c32d2)
Bijection CC-RV-16 restores the byte-exact takeover descriptor from RTDB `396a8616d8`.
That descriptor's refusal oneof ends at tag 36, and current RTDB emits the newer `HoldConflict` and `NameTaken` forms at tags 37 and 38.
The live release gate needs agreement on these refusals through Flight. [RTDB data descriptor](../rust/proto/rtdb.data.v1.proto) · [RTDB cell descriptor](../rust/proto/rtdb.cell.v1.proto) · [Bijection takeover pin](https://github.com/bijectionhq/bijection/commit/c48372b71e2b76b564bb0c8c562c41356189c446)
Bijection's lifecycle client uses the authenticated adapter exchanges for create, drop, fork and restore.
Its fork receipt names the child and exact parent cut, and a restore preserves the original database identifier. [Draft 4 lifecycle port](https://github.com/bijectionhq/bijection/commit/f00d916ad90ad9431b1ec351d477ea9c0a039ba3)

## Ground rules

Every agent works in RTDB (`github.com/bijectionhq/rtdb`), not Bijection, and follows the repo's own `AGENTS.md` and `dev/CODING.adoc`.

- **Worktree:** one private worktree per agent, created from a fresh `git fetch origin main`. Peers land several commits an hour, so refetch before every milestone and before pushing.
- **Authorization:** the owner authorized local proofs, tests and builds for this programme. Start every such command with `BIJECTION_LOCAL_EXECUTION=owner-authorized` as its first token; a leading `cd` makes the guard hook refuse.
- **Toolchain.** The kernel gate reads its pins from `verification/rtdb/tools.env`.
  Registered legacy studies use the separate release runner and its Lean 4.36.0 toolchain.
  Historical tool versions are recorded with their original evidence.
- **Runner:** `verification/run.py` with tool paths, `--rust-boundary` and a fresh `--evidence` directory.
  The invocation and the targeted kernel replay commands are in `verification/README.adoc`.
  A full pass takes about an hour.
  The runner automatically finds each Verus area under `verification/verus/` by its `area.json`, `proof.rs` and `laws.rs`.
- **Evidence standard.** Every claim needs a passing baseline and a negative control that fails at the declared function or invariant.
  Design models also need a reachability witness and stated bounds.
  Production proofs check the shipped source and the named functions and laws required by each Verus area.
- **Retirement.** Cite the landed replacements and map every TLA+ invariant and control to its replacement evidence before removing the model.
  Keep each model that has an unmapped obligation.
  Port the peripheral Lean studies to 4.35.0 and retain them while their verified code is live.
- **Ledger:** record each result in `verification/results/2026-11-21.adoc` and update the area's row in the design doc's *Reproduction and current evidence* table. Sentence per line in docs.
- **Tests.** In fast-iteration mode, run the focused crate checks for the change through the wave gate.
  Record verification that remains open and apply the structural shell checks from the kernel design.
- **Landing:** conventional commits, rebased onto the latest main, pushed straight to `main`. Review affected source after each rebase and follow the active owner authorization for execution. When a peer has already fixed the same thing, drop your commit (`git rebase --skip`) instead of merging both.
- **Before starting a workstream:** read the last day of `git log origin/main` for its area. Several peer sessions are active, and an obligation may already be closed.

## Owner decisions

The first review set the original choices on 2026-11-21.
The second review narrows the fork decision to shared custody and defines how erasure can commit.

| Decision | Outcome |
| --- | --- |
| Read basis and resumption | An await token is a causal lower bound. A time cap filters a captured prefix. SNAP-1 reopens only an authenticated exact applied cut with its original selectors and query clock, subject to current scope, retention and custody. Fresh admissions can include later corrections beneath the same cap. |
| Reader lifetime | Renewable sessions keep their reachable data and the one-hour default inactivity bound ends silent sessions. |
| Erasure versus admitted views | G11.2 records the pre-deadline entitlement and the immediate or deadline-based refusal rules for touching reads. |
| Forks | Same-tenant sharing forks follow their domain's erasures and independently keyed exports have their own erasure authority. |
| Future system time | An explicit time must advance the history and respect the configured lead bound and addressable range. |
| Retry identities | An exact transaction retry is scoped to its registered receiver, database and principal, with a body digest and a conflict outcome. An owned publication orders its separate slot witness with the guarded decision and effects. Business intent and application command comparison belong to the application boundary. |
| Acceptance-relative periods | The placed resolver instantiates explicit relative periods from the original receiver observation or the advertised prepared reading. A local receiver without that authority uses the original source append sample. The replica stores concrete effects and recovery carries those effects forward. The system-time harness checks the production selection and substitutes append time as a negative control. |
| Transaction metadata | Retained only for the receipt window, and erasable with its unit before then (R8). |
| Physical erasure and noninterference | G12 bounds physical erasure over the complete in-domain inventory. G11 and G19.4 govern visible results, including fresh metadata under G11.4. |
| Compatibility | RTDB and XTDB use separate on-disk store and log formats. The existing SQL and wire compatibility rules still apply. [Format decision and operating guidance](https://github.com/bijectionhq/rtdb/commit/e56786fb4e18ad8cee44fae273e116cdd779a13e) |

## Workstreams

W1, W2, W4 and W6 can start now and in parallel; W7 runs alongside all of them, and W9 closes the programme.

| ID | Workstream | Requirements | Depends on | Exit gate |
| --- | --- | --- | --- | --- |
| W1 | Reader entitlement on every read and delete path | SNAP-1, GC-1, GC-2, LIVE-2 | R4 supersedes the lease mechanism | Every read path holds a lease, hold or registry entry, and every deletion path waits for it; native replays and Verus laws for each |
| W2 | Recovery holds and root closure across authorities | DUR-2, GC-1 | — | Recovery keeps a usable root and log suffix under concurrent collection on every authority and deletion path |
| W3 | Certified commit decisions and protected applied fresh cuts | TX-1, TX-2, SNAP-1, DUR-1 | W1 for capture custody | Acknowledgement and successive fresh reads preserve quorum-installed cuts through recovery. Fair quorum service can answer while an uncertified tail is stalled. |
| W4 | Temporal composition end to end | TIME-1, TIME-2 | — | Production contracts for event order, visitor shells and range decomposition refine the Lean reference |
| W5 | Compaction refinement | COMPACT-1 | W4 for the history relation | Merged output refines the input history through every publication route, including retry and restart |
| W6 | Ranked search completeness | FTS-1, FTS-2 | — | Planner, visibility and index provably supply a complete frontier, and native postings refine the modelled summaries |
| W7 | Effect-path and bypass audit | All | Runs alongside W1–W6 | Every production decision's in-scope entry points establish its premises or carry a recorded proof obligation |
| W8 | Liveness and optional contracts | LIVE-1, LIVE-2, OPT-1–3 | R7, R8 for erasure | A progress witness and a fairness mutation for each adopted liveness claim |
| W9 | Combined evidence and readiness matrix | All | W1–W8, R3–R9 | One committed tree, one full run, and a per-requirement readiness matrix |

## W1 · Reader entitlement on every read and delete path

Goal: no entitled reader on any node, and no admitted in-flight request, ever loses a file it depends on, whichever path deletes it.

**Kernel target:** In both modes the installed writer grants deletion only for names outside the reach of every live root.
Readers, caches and compaction jobs hold session roots, and ending a root also ends the dependent process-local state.
The history floor bounds logical admission and the journal trim floor follows recovery coverage.
RL-1–RL-17 and the reclaim model carry GC-1, GC-2 and LIVE-2.
The [reader profile](tla/RTDBReclaim-reader.cfg) checks that a root stays live through the last in-flight operation.
The [turnover profile](tla/RTDBReclaim-turnover.cfg) checks eventual grant settlement across a writer change.
The [authority profile](tla/RTDBReclaim-authority.cfg) fences grants by both the writer epoch and the ledger revision, including a [same-epoch stale-revision control](tla/RTDBReclaim-stale-snapshot.cfg).
The [composition profile](tla/RTDBReclaim-composition.cfg) checks live-reader, recovery and fork coverage under a common ledger.
The former authenticated reclamation ledger bound the full 32-byte incarnation and exact revision (retired in Pass D).
Ledger admission rejects cuts owned by a different incarnation.
The former source interval encoding (retired in Pass D) preserved the source time and ordinal when reconstructing the shared coordinate.
The [first activation audit](rtdb/evidence/W3-first-activation-audit.md) records the requirement for a fresh v2 ledger and a separately commissioned file key vault.
The [deployment settlement law](rtdb/RTDB/System/Compose/Deployment.lean) requires confirmed absence of the exact provider object before a settlement advances its ledger.
The [settlement audit](rtdb/evidence/W0-W10-settlement-consumers.md) covers the composed storage, isolation and session consumers.
The turnover model keeps admitted I/O protected when a successor installs.
Under its fairness premises, an object that stays unreachable is eventually settled and removed. [RTDBReclaim turnover configuration](tla/RTDBReclaim-turnover.cfg)

The Multi head-register cutover removes root leases from its collector and serving paths.
Flight and Pgwire restart a missing-file attempt before delivery with a bounded retry count, and a missing file after delivery returns `rtdb/root-collected`.
Fixed-basis requests still need exact re-admission at their original cut and query clock after collection, including a resumed page or an explicit SQL transaction.
The G6 gate must account for an already admitted attempt that could previously finish under a root hold and now returns a retryable failure.
The timed erasure refusal remains a distinct outcome. [Root lease cutover](https://github.com/bijectionhq/rtdb/commit/253649cfbc689fff037690079dc23f52a8663e47) · [Flight retry](../rust/crates/flight-sql/src/v1/query.rs) · [Pgwire retry](https://github.com/bijectionhq/rtdb/commit/cc12f75a1d61c0e4f507825906211b31b633f1b0)

**Earlier evidence:** Provider leases (hosted journal, sealed delivery) used bounded deadlines on monotonic clocks, checked when each provider request was admitted.
Superseded tries and search runs were retained through the legacy garbage window.
The earlier standalone proof covered the strict provider deadline.
The strict serving cutoff is checked in the [activation proof](verus/activation/area.json) and linked to the [serving lease law](rtdb/RTDB/Serve/Lease.lean).
Query capture, delegated fragments and membership queries refuse unconfirmed or expired leases at admission with the retryable `rtdb.node/catalog-not-current` error.
The native query fixture also checks that offline admission needs no replica lease.
The legacy turnover fixture replaces the trie collector with another clock origin and observes reclamation after the fresh lease interval.
The local receipt fixture reopens the collector before the earlier filesystem hold drains and observes that the installed retirement remains pending until that hold ends.
A shared-journal replay elects a successor while the predecessor's query is open, installs retirement under the new term, and observes the idle leader finish after the query drops its hold.
The remote adapter replay retains the catalog owner until the response stream drains after cancellation.
The hosted replay sends an installed release from the directory floor to the exact reaper and checks recovery after a lost provider response.
Source and external transaction resolution request a store catalog hold before evaluation.
The local ledger fixture verifies that the transaction and its cursor retain the hold, then observes the floor advance after cursor drop and a subsequent stale capture refused.

**Start from:** `storage/src/io_region.rs` and `reclaim/src/ledger/authenticated.rs`, `node/src/{database,node}.rs`, `maintenance/src/gc.rs`, and `fold/src/partition.rs`.
The bounded configurations cover retained reader I/O; the segment head lease is in [scoped delivery](rtdb/RTDB/Serve/ScopedDelivery.lean). [RTDBReclaim reader](tla/RTDBReclaim-reader.cfg) · [RTDBReclaim reader sweep](tla/RTDBReclaim-reader-sweep-exact.cfg)

**Open obligations:**

1. Audit every other read path: leader transaction snapshots on stores without a catalog ledger, spill and materialization, export, administrative collection, compactor reset, and ordered-index reads.
2. Audit every other deletion path against the same contract: block GC, artefact removal and repair, ordered-index storage reaping, and Multi region release, deployment removal and forks.
3. Leadership turnover: extend the shared-journal handoff to hosted term placement and cover the provider-drain and reaper contracts across the same deployment.
4. Confirm a fresh read against a linearizable head observation and the acknowledged-prefix coverage law in [`RTDB.Read.Fresh`](rtdb/RTDB/Read/Fresh.lean).
5. Connect the generation cutoff and exact dependency sweep configurations to the Multi reaper's actual release records. [Reader sweep configurations](rtdb/evidence/W3-reader-sweep-landed.md)
6. LIVE-2: extend the idle-successor retry and deferred-settlement checks to renewed residence holds and providers under qualification.

**Done when:** each path above has either a native replay that fails under the matching mutation or a recorded reason it cannot strand a reader.

## W2 · Recovery holds and root closure across authorities

Goal: a recovery always finds a complete, readable root and the replica suffix it needs, while compaction, collection and trimming continue on any authority.

**Kernel target:** A certified recovery root covers its checkpoint image closure, the journal suffix above its cut and all associated key generations.
The recovery fold admits the checkpoint from its ordered announcement.
The writer trims only to the bound derived from the active roots and a covering announcement.
The former authenticated head comparison recorded ordered holds and releases with the applied head in one ledger revision (retired in Pass D).
The comparison uses the exact previous head and the edges from the new applied prefix.
A stale predecessor leaves the ledger unchanged.
LF L19 follows from RL-9 and ER-9.
The [Kafka replay header law](rtdb/RTDB/System/Default/ReplayHeader.lean) preserves the previous digest and last effective announcement position across an inert slot.
The next effective frame must carry the exact replay header at its physical position.
The [retained-page replay law](rtdb/RTDB/System/Default/PhysicalReplay.lean) starts at a certified cut and checks each effective frame against the journal prefix immediately before its slot.
When the headers match, replay installs the reference fold at the advertised page cut.
The overlap check refuses a changed header on a retained duplicate even when its digest is unchanged.
The overlap check returns no comparison at or below the trim floor.
The [System proof audit](rtdb/evidence/W0-W10-default-retained-page.md) records the scope and the landed proof inputs.
The [composed replay admission law](rtdb/RTDB/System/Compose/Database.lean) refuses cursor movement across an interval with a reported decoder failure.
The [replay controls](rtdb/RTDB/System/Compose/Controls.lean) admit a valid Kafka barrier and refuse a reported malformed record.
The [replay admission audit](rtdb/evidence/W0-W10-replay-rebase.md) covers the Default, storage, isolation and session consumers.
The [held-read evidence law](rtdb/RTDB/System/Default/HeldEvidence.lean) binds a nonzero admitted cut to the raw Kafka record digest in the admitted incarnation, including a barrier.
A changed retained digest reports regression. Missing evidence or a missing required predecessor reports frame unavailability.
The [held evidence audit](rtdb/evidence/W0-W10-held-kafka-evidence.md) covers the law and the inert-record and predecessor controls.

**Earlier evidence:** The prior recovery models checked listing-based discovery, replay cursor admission and protection of installed checkpoints using TLC, bounded symbolic exploration, mCRL2, AutoHyper and Lean.

Archive capture now acquires or inherits a source metadata hold and keeps it until the provider work drains.
A model compares exact physical and whole-residence source holds and records the extra reclamation possible with exact holds.
Archive and independent fork preparation now carry each planned provider version through the exact copy read, including for inherited packs and repairs.
Durable repair archive admission now covers serving, recapture and transfer. Local copies keep the existing maintenance witness through provider completion.
The S3 adapter now executes and settles a removal addressed to an exact immutable object version.

Multi checkpoint export records a named hold in the database's own history until release or until the folded keeper-witnessed lower bound reaches its expiry.
The holder uses the requested expiry, capped at 35 days after the pinned time, and uses that cap when the request omits an expiry.
While a pin holds, it bounds the history floor, the compaction horizon and the Store purge floor. [Pin fold](../rust/crates/fold-persisted/src/meta/fold_meta/pins.rs) · [Serving path](../rust/crates/session/src/serving/multi.rs)
The 35-day bound applies to history pins.
A fork edge retains the child's borrowed files until it registers its own root or is disposed, while the parent can advance its history floor. [Pin scope decision](kernel/6-erasure.md)
The CBOR manifest carries the read cap, the table definitions at that time, the current sealed file identities and key generations, and the observed erase position.
Opening the manifest checks the source, live pin and current file identities, and reports `rtdb/export-superseded` for a file replaced since export.
The production read path still needs to join those checks to the current scoped erase decision and the lease through provider drainage. [Export manifest and opening](../rust/crates/writer/src/multi/backup.rs)
G8.5 still needs offline restore through the exact cap into a fresh incarnation and a typed `rtdb/backup-erased` refusal when a required sealing generation has been erased. [Recovery contract](../dev/doc/rtdb-kernel-guarantees.adoc)

Multi exposes `set_history_window` and `restore_points` as writer acts and wakes a parked database to serve either request.
The route records a tier, and the control and node checks cap positive windows at one day for Free and 35 days for Standard.
Create and fork record the selected window in the birth root, which the first replay folds before applying any write.
A downgrade rewrites the route before narrowing the folded window.
The release gate needs a durable retry across a crash between those steps and a widening request that reaches the writer after its tier changes. [History administration](../dev/doc/control-plane-cutover.md#draft-4-phase-3-the-control-plane-on-the-head-register) · [Birth window](https://github.com/bijectionhq/rtdb/commit/ce7234dfb7c5fc3e80068908b8dcbc561e8eedd1)

A hot in-place Multi restore appends `Restored` in the same journal, applies the cap to files admitted before that record and preserves erases.
Native change batches carry the crossing marker, and a cursor in the interval the restore undid refuses with `rtdb/feed-restored`.
The registered adapter Changes route reads byte-table touches at the applied head, projects them through the feed selector and waits for an applied advance when a bounded request needs it.
It can send a typed `Restored` reply with the cap and the marker to resume after, with no row data.
It checks the requested database ID and returns the marker for `cap ≤ after < marker` even when the requested `through` is earlier than the marker. [Production Changes route](https://github.com/bijectionhq/rtdb/commit/c645c3621f635db519a75b32703550da4042fc3a)
The canonical RTDB proto uses `ChangesRestored` at field 3 and carries the cap, marker and cap time.
The feed selector pages through the intact prefix and gives the marker to a cursor at the cap or inside the undone interval.
A cursor at the cap can continue after the marker. A cursor that consumed undone changes inside the interval rebuilds from the cap.
The release gate needs the corresponding Bijection descriptor and a native exchange that derives the marker from the same admitted view as the page. [Published RTDB proto](https://github.com/bijectionhq/rtdb/commit/396a8616d8) · [Adapter takeover reply](https://github.com/bijectionhq/bijection/blob/cf007df22986525508194f2929712ed6501f08f1/llm-wiki/raw/2026-12-03-rtdb-logkeeper-endgame-ideal/ADAPTER-REPLY.md)
The change-feed gate needs to cover a cursor exactly at the restore boundary, a selection with no visible groups, and multiple restores in the requested interval.
The ordinary-page control needs an applied head beyond the requested end to distinguish the observed head from the inspected positions.
The cursor controls need distinct outcomes for a position past the head and a position below the retained floor. [Restore append](../rust/crates/writer/src/multi/restore.rs) · [Resume check](../rust/crates/fold-persisted/src/meta/fold_meta/restore.rs) · [Native projection](../rust/crates/cell/src/database_handle/retained_batches.rs) · [Adapter Changes](../rust/crates/session/src/feeds/adapter_changes.rs)
Bijection TK6-2 keeps the RTDB database identity, advances the Bijection installation incarnation on a fresh restore marker and fences dispatch until the sent inventory is reconciled.
Bijection's composition law binds that fence to rebuilding the change feed at the restore cap.
Bijection's pinned restore checks keep the original cursor when the acknowledgement is at a later position.
They require rebuilding a partially delivered group at the cap and refuse a marker the consumer has already reached. [Pinned restore controls](https://github.com/bijectionhq/bijection/commit/7b439cf539ae49a0c3ff8a3f0633003617b4a529)
The joint gate still needs the production Flight exchange and the client rebuild when the requested projection selects no rows. [Bijection restore decision](https://github.com/bijectionhq/bijection/blob/ba52ab120ef38c7d9cef003910b1ede5db60411a/verification/kernel/DECISIONS.md) · [Bijection feed composition](https://github.com/bijectionhq/bijection/blob/a9565884f85f6eb00361d1f3a02db7e452375a80/verification/lean/Bijection/Laws/Lifecycle/Command.lean)
A parked restore candidate folds `Restored` into a replacement root at the next position and installs it by a Cold-head compare-and-swap.
It hashes the folded restore locally and has no keeper record at that position.
Logkeeper's S6 revision specifies one positional advance for one folded restore and starts the next segment at the following position. [Cold seal rule](https://github.com/bijectionhq/logkeeper/commit/8c311e5b)
Logkeeper's later `RootBasis::Reroot` checks the prior root basis and the count and chained digests of the folded leaves.
RTDB's root-basis rollout pins that interface for checked heads, writer seats and Cold transitions.
Before exposing that cut, J35 and the held-read gate need a verified binding for the Cold-head transition, including a definite refusal when the caller requests an original keeper frame the transition cannot supply. [Parked restore](https://github.com/bijectionhq/rtdb/commit/bae5a911c35ae0d451e563324df36c337bdedb94) · [Logkeeper root bases](https://github.com/bijectionhq/logkeeper/commit/a8d54b0587afaf578fd33f26b66a8ccf0fb085da) · [Position agreement](kernel/DECISIONS.md)
The same candidate becomes visible in the root listing before the Cold head compare-and-swap decides.
A Hot failover currently selects the highest listed root that covers the segment base.
The G9 and G13 recovery gate needs a restore that loses its head update to a wake, then a committed write at the contested position followed by failover.
Selecting a listed root to shorten replay requires its exact committed-history binding, including when a candidate was written before an `Announce`. [Root publication order](https://github.com/bijectionhq/rtdb/commit/9b3da6e5b290109cb4a22605531caf2eefb61965) · [Failover selection](https://github.com/bijectionhq/rtdb/commit/f7f6db3f61e4c34b8a838ddae520b6c6b9b604ea)
Opening a flush root now skips its own announcement and catalog publications that the opened catalog has already applied.
That replay rule still needs a native check on the landed graph. [Flush-root replay](https://github.com/bijectionhq/rtdb/commit/e20fc67a403e1d12cf322a09ceb676feffa96234)

Same-lineage fork publication now advances a cell-local shared-reference revision atomically with the child and name, including forks of a fork.
Production database open now requires a durable lineage secret as its IID-key input.
Configured Multi uses the domain key home for lineage secrets, publication keyrings and segment keys.
Hosted startup requires AWS KMS.
Standalone initialization creates its original lineage key in the private state directory, and reopening requires the installed wrapping key.
The standalone process fixture covers a restart and refusal when that key is missing. [Standalone lineage key home](https://github.com/bijectionhq/rtdb/commit/2406fac4321e19c353b3730b993d7902be4354c6)
The hosted startup gate needs native provider coverage, stable lookup across restart, and same-family key reuse by a sharing child after the parent is disposed. [Keyed index and open contract](https://github.com/bijectionhq/rtdb/commit/455bd8de8cf638505013a1524d3c359bcb5887b1) · [Publication keyring cutover](https://github.com/bijectionhq/rtdb/commit/a2ee06b289cd9b53e9b704ca27cb711d577f6c54) · [Hosted key home](../dev/doc/rtdb-native-runtime.adoc)
Manifest withdrawals apply to the latest confirmed manifest and preserve other committed removals. The reaper withdraws shadowed fallbacks before removing local objects or pending-release records.
Multi serving-store fallback reads now register against the exact physical owner's residence and retain the registration through provider completion, including cancelled callers. Whole-residence disposal drains those registrations before copying the referrers and erasing the source.
Local reclamation reserves the same lineage used by fork preparation. Whole-residence disposal retains its own reservation across retries, advanced in the same directory transaction that checks the drained residence. It scans published referrers after closing the lineage and reopens publication atomically with the disposal receipt. A remote fork carries the generation observed before its first storage read, so it must reprepare after any intervening retirement.
Witnessed hosted trie releases retain their exact data and marker versions through effect authorization and settlement. The physical owner and lineage reopen together.
Multi records each cut's retired and added objects before its announcement.
The current collector takes one database's retirement records and uses the roots of its lineage to check reachability before deleting.
The periodic audit counts pending records, tags and disposals. [Per-database collection](https://github.com/bijectionhq/rtdb/commit/362cd1f7e9)
Once the pending edge closes, a child that has yet to flush keeps the exact parent root named in its birth root.
The collector walks that parent root until the child cuts its own root. [Fork birth-root retention](https://github.com/bijectionhq/rtdb/commit/71cca2fd436ce4312d2cef91044c489779df6353)
Superseded root objects become candidates for retirement below the restore window when no register, pin, fork edge or child uses them.
The policy retains the newest two objects and the newest one at or below the floor, along with roots above the floor.
Root-object retirement runs per database after a park timer, epoch trim or qualifying fork release.
Native qualification still needs to check that collection preserves the dependencies used by a fork or restore at the floor. [Root-object policy](https://github.com/bijectionhq/rtdb/commit/b7c95b2edb57d2ce871e4f7cd973e1cb6ab46b9d) · [Per-database retirement](https://github.com/bijectionhq/rtdb/commit/bfe8ab1ff681c44ca415478ad888f0a7e41a7a1f)
Uploads carry tenure tags, and the collector checks that the tagged tenures have ended before it rechecks the unrooted publications.
The ordinary object candidate ledger and its grace have been removed. [Tenure-tag cutover](https://github.com/bijectionhq/rtdb/commit/0ed9cba9c8fdb092baef3ece56d3ab1bbe978c9b)
The earlier domain-wide collector exposed a race when a root registered after the final reachability walk settled an unrooted entry in the subsequent registry read.
The per-database gate needs to preserve an equivalent publication when another pass advances retirement beyond the root this pass walked. [Earlier handoff](https://github.com/bijectionhq/rtdb/commit/509893ef86dfd2b86d95d904b27614147ff5924c) · [Collector implementation](../rust/crates/erasure/src/passes/collection.rs)
The exact walked-root refinement proves the handoff and provides a counterexample for replacing that root with an independently advanced cutoff. [Handoff refinement](rtdb/RTDB/Reclaim/Refines/Multi.lean) · [Clean Lean audit](rtdb/evidence/W3-publication-handoff-landed.md)
The concurrent-settlement refinement requires the deleting pass to have observed a walked root that covers any cutoff already settled by another collector.
Its counterexample has one pass settle position one while the deleting pass still sees the position-zero root. [Concurrent settlement refinement and clean audit](rtdb/evidence/W3-concurrent-publication-retirement-landed.md)
Hosted block packs that contain only checkpoint metadata now need complete, mature release coverage for one immutable provider version, a newer published pack in the same store, and no prohibiting recovery hold or reference.
Their remaining markers settle from exact absence of the retired version.
L0-bearing and spill packs remain outside this path. Old path-only pack releases and unversioned stores still need a retirement contract.
Administrative paths still need verification across old snapshots, overlapping provider effects and live hosted dependencies.

The bounded open reads the newest retained root publication, loads its named root and checks the installed catalog against the published cut. [Replication open](https://github.com/bijectionhq/rtdb/blob/bc14576ce4bc8992e6c7e9155681981c3758a47d/rust/crates/replication/src/open.rs)
The recovery proof binds the selected root publication to its committed frame and the exact installed suffix. [Root publication selection](rtdb/RTDB/Recovery/Select.lean) · [Recovery installation](rtdb/RTDB/System/Execution.lean)
The earlier typed replay cases checked exact recovery dependencies, exclusion of expired receipt tries from a checkpoint, and adoption of the first publication without an installed checkpoint. [Archived case manifest](https://github.com/bijectionhq/rtdb/blob/f24e2f64f826e3ff2779851684c585771eff11a6/verification/cases/lean-ReplayClosure.json)
The maintained coverage law identifies the first required physical position.
The receipt law makes an expired result unavailable to a retry.
The release controls still need to detect a skipped first retained slot and receipt-only storage retained by the recovery base beyond expiry, after other live dependencies have drained. [First covered position](rtdb/RTDB/Recovery/Cover.lean) · [Expired receipt law](rtdb/RTDB/Core/Resolve.lean)
The listing and retry studies remain available in `tla/{RecoveryReplay,Checkpoint}.tla` and `mcrl2/CheckpointDiscovery.mcrl2`.
The installed checkpoint and admitted readers stay reachable through a current-head advance and retirement. [Residence retirement](tla/RTDBReclaim-residence-retirement.cfg)

**Open obligations:**

1. Extend protection across checkpoint discovery, replacement, and several authorities at once.
2. Protect the required log suffix through the whole replay, not only at cursor admission.
3. Account for deletion entry points outside trie collection, such as block GC and log trimming.
4. Mixed-version deployments: every version allowed to authorize trims must honour the same hold contract.
5. Remote configurations: retry behaviour and eventual cleanup of abandoned staging.

**Done when:** DUR-2's acceptance observations (lost publication reply, omitted listing entry, pending copy) pass natively with controls, and the hold contract is verified at every trim and delete site.

## W3 · Commit and replica path from admission to applied state

Goal: every successful acknowledgement names an admitted, applied batch that recovers identically after failover and replay.

The [Kafka group outcome law](rtdb/RTDB/System/Default/Outcomes.lean) binds the applied read-back to the group's final position and exact durable frame.
The outcome fold emits one acknowledgement even when commit notifications repeat.
The [Default Kafka acknowledgement proof](rtdb/RTDB/System/Default/Deployment.lean) identifies the publication from the acknowledged broker slot, even when another group contains identical raw bytes.
It finds the earlier append and claim for the same database, boot, epoch and proposal.
The [proof audit](rtdb/evidence/W0-W10-kafka-ack-publication-fences.md) records the landed source and its build inputs.

**Already in place:** Verus checks replica admission, system-time assignment (including the bound by the log clock) and the first-required-offset rule; compiler controls reject forging the admission witness; TLC compares serialized, validated and blind resolution.

Enrolled Classic journals signed the candidate digest and acknowledged after quorum installation.
Their fresh probes could stabilize a decision across journals, and the Classic successor used portable coverage to check the predecessor cut, checkpoint and destination roster.
The historical active read index model records these observations. [Classic runtime retirement](https://github.com/bijectionhq/rtdb/commit/68aec27a3f3e86bb41d3630ebdf29a924d3c5ffa) · [Active read index study](tla/ActiveLogletReadIndex.tla)

| Retained active read-index property | Corresponding kernel law and remaining release observation |
|---|---|
| `StableCutCovered`, `ReadReadMonotone` | `fresh_read_covers` uses a head observation that covers earlier acknowledgements. The gate needs two successful reads across a takeover without regressing the earlier cut. [Fresh reads](rtdb/RTDB/Read/Fresh.lean) |
| `ExactDecision`, `ProtectedAppliedCapture`, `HoldAtExposure` | The exact read-back, equal applied-cut and live feed-hold laws constrain the selected state. Native qualification needs the same frame and protection through provider delivery. [Read-back](rtdb/RTDB/Read/Readback.lean) · [Applied state](rtdb/RTDB/System/Execution.lean) · [Feed holds](rtdb/RTDB/System/Execution/FeedHolds.lean) |
| `ActiveAuthority`, `ActivationContinuity`, `PortableActivation` | The activation laws require one published incarnation and an exact successor cut. The joined gate needs the predecessor certificate, durable root and destination roster in the same activation. [Activation](rtdb/RTDB/Multi/Activation.lean) |
| `ReadStabilized`, `StableWitnessRetained` | The release gate must preserve the admitted proof through trim and reach the stalled-publisher and reader-stabilization witnesses with the replacement read path. [Registered witnesses](cases/tla-ActiveLogletReadIndex.json) |
| `StrictOriginalAcceptance`, `PermanentExclusion`, `ClosedWhileUnknown` | The guarded tail still needs native replay of copied or cutoff-equal inputs, silence and an expired unresolved original, with the original append witness and terminal ordering. [Registered controls](cases/tla-ActiveLogletReadIndex.json) |

The revision 4 Logkeeper append reply includes its acknowledging keepers and the minimum and maximum of their recorded times.
RTDB's writer carries each raw interval in a subsequent journal entry, together with the last position of the append that produced it.
Replay uses the first folded witness covering a pending original's position to check its terminal record. [Keeper append witness](https://github.com/bijectionhq/logkeeper/commit/3453d034ae6314f868079b75888193bd1d965ce4) · [Positioned witness fold](https://github.com/bijectionhq/rtdb/commit/e44b997155a52601141214e82c2272027a8cafbd)
The Multi node builds the native Logkeeper transport from its keeper list and passes the configured application-journal identity, writer quiet bound and size limits to each pool's log.
Timed Store and funded admission refuse when those limits are absent.
The configured transport and keeper head-register compare-and-swap still need native release evidence. [Node log wiring](https://github.com/bijectionhq/rtdb/commit/7b79fe018654ebec6efbe98bb76fce287d0303ed)
An exclusive before-cutoff decision needs evidence bound to its own append or original committed authorization.
An earlier append's upper endpoint bounds that earlier append.
The recovery gate needs a replacement quorum with an upper endpoint below the previous lower endpoint, a refused carrying append and a crash between the original and its terminal.
The current format floor declares the earlier witness and receipt layouts unreadable.
The cutover gate still needs a prior-format root with a nonempty witness and a committed retry receipt, and a typed schema refusal before a new effect can be ordered. [Decision and replay obligation](../rust/crates/log/src/signed_time.rs) · [Log envelope](../rust/crates/log/src/segment_log.rs) · [Schema admission](../rust/crates/history/src/admission.rs)

**Start from:** `replication/src/{admission,admission_step,driver,appender}.rs`, `tx/src/{resolver,system_time}.rs`; Verus areas `replica_admission`, `system_time`.

**Open obligations:**

1. Check `ActiveLogletReadIndex` and its controls for payload-only acknowledgement, single-copy exposure, digest binding, exact apply, trim and disjoint activation. The models include write-back after loss of the publisher, a silent journal, ambiguous guarded settlement with an advancing clock, a quorum-signed exact successor activation, and protected ordered release after the issuing session closes. Refine probe and member authentication, checkpoint authority and successor installation to the implementation, including delayed durable replies, copied or cutoff-equal votes and exclusion inferred from silence.
2. Replay injected crashes at each transition natively.
3. Prove the partition publication transitions, scan coverage, and the composition from token to effect.
4. Trace replica decoding, deferred delivery, oversized payload resolution, leader and follower apply, and recovery imports.
5. Audit every resolver constructor for committed, staged and transaction-local views.
6. Durable-to-resolved handoff across providers. DUR-1 preserves the original positions, append observation, decision clock and outcome through replay, including an unresolved guarded tail. Controls drop the explicit zero-lead bound, resample the clock on replay and count copied or late votes.

**Done when:** stale-term and premature-acknowledgement mutations fail, and the evidence ties each acknowledgement to the same applied outcome after failover.

### Historical ordered Root Store tombstone readback

This study covers the BranchIndex implementation at the pinned source revision.
The Store resolver lowers a deleted value to a Root Store tombstone.
`TransactState::publish` applies the ordered effects to a private BranchIndex candidate.
For each eligible Store write, the candidate must contain the exact winning event at that effect's cut before it can pass the publication gate.
The readback checks the binary key, optional value, written incarnation and position, and system time.
The winner retains the raw event for this check, and ordinary reads mask it when its image is absent or expired.
[Resolver and publication](https://github.com/bijectionhq/rtdb/blob/7dd59b34f8b2aba61ae5d05ea8a6c36883461aeb/rust/crates/tx/src/transact.rs) ·
[BranchIndex apply](https://github.com/bijectionhq/rtdb/blob/7dd59b34f8b2aba61ae5d05ea8a6c36883461aeb/rust/crates/fold/src/branches.rs) ·
[Store readback](https://github.com/bijectionhq/rtdb/blob/7dd59b34f8b2aba61ae5d05ea8a6c36883461aeb/rust/crates/fold/src/branches/store.rs)

Verus 0.2026.11.05.31e44e6 checked 22 functions in the historical tombstone verifier at `7dd59b34f8`.
All 32 cases passed across this area and the replayed row, retained range, and publication areas.
The new witness places the exact tombstone ahead of an older live zero-byte row.
The six controls cover skipped deletion checks, loss of the selected raw event, inferred deletion from absence, wrong system time, empty values treated as deletions, and foreign branch admission.
The exact source capture SHA-256 is `4acca52bf6c4ceed4c02fc964e093e246c2a4e3c6aab1fa073eb8f6a133bf4fc`.
The 103 checked receipt hashes and raw case reports are retained under `target/root-store-tombstone/`.
[Verus harness](https://github.com/bijectionhq/rtdb/blob/7dd59b34f8b2aba61ae5d05ea8a6c36883461aeb/verification/verus/root_store_tombstone/proof.rs) ·
[Source controls](https://github.com/bijectionhq/rtdb/blob/7dd59b34f8b2aba61ae5d05ea8a6c36883461aeb/verification/verus/root_store_tombstone/area.json)

The proof uses the selected event supplied from the applied BranchIndex snapshot and the verified per-effect publication gate.
Iteration over the concrete BranchIndex tables, replica decoding and async application, checkpoint provenance and installed Logkeeper durability remain correspondence obligations.
A later effect in the same ordered group can replace the selected key again.
The native regression fixture exercises the old and new exact cuts and remains unrun.

The refreshed source tuple pins Bijection Store, Geo and Text at `c7aecef5b4a983228893ff908c13f3e91cb97bd1`, which includes the exact shared budget address with both original UTC endpoints.
RTDB proof source `b672a65cd683eebbc810096aa737dd4465d48ffe` retains Logkeeper `521ad12d20b3a9b8d550e3d43ffd5668bb0abad1`.
The local Verus baselines checked 88 functions across ordered replay, the Store append judge, Store append application and exact Root tombstone readback.
All 19 controls failed at their declared sites.
Raw evidence is retained under `target/root-store-tombstone/shared-budget-pin-checked/` and `target/root-store-tombstone/shared-budget-pin-tombstones/`.
The two acceptance logs have SHA-256 values `ae78aeedec8e9e8cd69f7adf6e2ecf8e3275f8ae7fe7273c2f7b26f259d97abf` and `905f992ece0c8b0a428a2496f97a929589e26c203c6c0141fcf9f00a10da0782`.
The pin fixes source identity for this tuple.
Compiler, release and installed journal correspondence remain open.

## W4 · Temporal composition end to end

Goal: every point and range read in production agrees with the bitemporal reference, including precedence, clipping, interval endpoints, DELETE and ERASE.

**Kernel target:** Within a database, recorded batch system times strictly increase with journal position.
An event's precedence is its batch system time followed by its operation ordinal.
A read selects a positional cut `c` and a separate system-time cap bounded by the last batch time at or below `c`.
TH1 and TR5 give the sub-cut rule, including the effect of ERASE at every cap.
TR18 and TF3 require canonical valid-time fragments for each origin, preserving the visible region and coalescing adjacent fragments with the same system interval.
The [temporal traceability table](kernel/3-temporal.md#35-traceability-old--new) maps the previous TIME properties and obligations to the kernel laws.
The [fold row law](rtdb/RTDB/Core/Temporal/FoldRows.lean) gives the canonical row list or the same erasure refusal for ordered input.
The [order checks](rtdb/RTDB/Core/Temporal/OrderedRead.lean) also give a witness when event order or erasure refuses the read.
Both proof modules passed the [temporal law audit](rtdb/evidence/W4-temporal-laws-audit.md).

The time-map proof covers the split between live batch-time rows above the flush cut and persisted `rtdb$batches` rows through that cut.
With rows in newest-first order, the split lookup returns the greatest batch position at or below the requested cut when one exists.
Keeping the newest row below the history floor preserves lookup at every admitted cut. [Time-map laws](rtdb/RTDB/Repr/Temporal/TimeMap.lean) · [Lean audit](rtdb/evidence/W4-time-map-lean-audit.md)

The [Lean temporal oracle](rtdb/RTDB/Trace/Temporal.lean) generates explicit-cut and cap fixtures, including reads that refuse after an erasure.
The Rust replay checks resolver and point-cell rows and visibility rectangle membership against 4,096 point and 1,024 range observations.
The [oracle gate](rtdb/evidence/W4-temporal-oracle-audit.md) confirms exact regeneration and audits the Lean trace.
Verus checks the temporal, interval and ceiling decisions and the fragment refinement.

The native decision sources are in `rust/crates/fold-core/src/temporal`, with Verus areas `temporal`, `temporal_admission` and `interval_intersection`.
The combined temporal area retains the ceiling operations and their controls. [Combined ceiling audit](rtdb/evidence/W4-ceiling-area-audit.md)

**Kernel obligations:**

1. Establish TH1 and TR5 for the installed production history.
2. Write end-to-end contracts for the resource and visitor shells around the verified decisions.
3. Prove canonical range decomposition and its refinement to the verified point decisions.
4. For TIME-2 and SNAP-1, prove preservation of the original winner or explicit erasure across suffix extension, compaction, recovery and nested forks.
5. Exercise the correction trace, same-batch operation ties and a post-cut ERASE at an earlier system-time cap.

**Earlier evidence:** The following records the pre-kernel resolver, placed history and funded paths.

The earlier exact-cut study and selection laws exercise the position and cap distinction. [Exact-cut model at the earlier revision](https://github.com/bijectionhq/rtdb/blob/4236f4093a655a25ff1ccf0571847b524aa0a304/verification/tla/ExactTemporalCut.tla) · [Earlier selection laws](https://github.com/bijectionhq/rtdb/blob/4236f4093a655a25ff1ccf0571847b524aa0a304/verification/lean/ExactTemporalCut.lean)
The model includes no-lead, position-tie, erased-winner and cap-plus-await controls, with reachability cases for late correction, ties and erasure.
The native resolver imports the [Verus proof sources](verus/system_time/proof.rs) for SQL history assignment and the prepared Proposal window. The controls substitute append for the receiver observation, include the window endpoint, remove the append ceiling and substitute the issuing clock domain. The production deadline and point comparison predicates also have exclusive-cutoff and tied-history controls. The paired prepared-window law assumes that both histories reach the captured cut and receive the same clock sample. A funded path must establish when those premises hold.

The frozen checkpoint reader exposes explicit Root control history endpoints in original transaction order. Distinct puts at one SQL time keep their separate positional intervals. The scan uses the same valid-time and erase resolution as the ordinary reader. Only the authenticated stage admits this projection. A source fixture controls for a collapsed equal-time replacement and for an erase resurrecting a retained put.
The former directory publisher used the verified freshness and monotone-frontier decisions for its receiver samples. [Archived receiver clock proof](https://github.com/bijectionhq/rtdb/commit/b6d5db9d704b60ec97b5652441a23f855595862f)
The hosted receiver stored the observation in its ordered result row.
Replica application installed the stored rows without taking a new decision reading.
The SQL token owner retains the admitted view in the issuing node. Placement-issued tokens can re-admit an identical installed cut after restart or rebuild from a sealed checkpoint and protected replica suffix in the original retained journal generation. The native replay acquires the retained catalog and suffix before opening the checkpoint. It uses the installed term and stale-record rules, checks the exact endpoint, and retains both dependencies through provider drain and answer delivery. The production replay predicates have controls for substituted checkpoint coordinates and digests, advanced cuts and missing suffix custody. Ordered replay admits an older published checkpoint and its original suffix together. The replay reader uses the sealed checkpoint member inventory and admits suffix addresses only from records selected by the installed term and staleness decisions. Ordered suffix files require an original provider publication reference or membership in the selected checkpoint manifest. Owned point preconditions carry the original event position through Flight and ordering. Held and Proposal clock selection probes transaction positions and checks the selected original publication before certifying the reading. The tied-history source fixture covers two logical readings at the same SQL time.
The stored Held ancestor separates the selected publication position from the archived extent, and destination replay checks both against original position-bearing receipts.
Owned journal entries bind transaction positions to their relation-local sequence and through-event count.
Range revalidation examines intervening publications by position, and a relation-local version opens the timeline at its original position.
Merged Flight change requests and replies carry held publication edges, allowing partial pages inside a tied SQL time band.
Hosted historical Root holds select the marker's original position and certify each journal floor against it.
Root point and ordered path touch reads use adjacent transaction prefixes at one history time.
The receiver reads the ordered funded seat and compares its window and booking commitment to the create-only terminal receipt, including the constraint-refusal path.
The system-time proofs call the production seat and slot predicates, compare two admitted physical histories at the same advertised grid reading, and include controls for a foreign booking and a retimed terminal.
The guarded append owns the authenticated original quorum and physical cutoff.
The payer and the app own service admission, exact recovery disclosure and the scheduled answer-or-cover boundary.
Provider-wide replay correspondence, the remaining owned history addresses and public version and continuation projections, and full cross-service timing correspondence remain open.

**Done when:** the production path from stored events to returned rows refines the Lean reference, and the half-open, future-ERASE and same-batch order mutations fail in the composed check.

## W5 · Compaction refinement

Goal: eligible compaction preserves every in-scope read at a fixed basis through every publication route.

**Kernel target:** CL-1–CL-11 describe the merge, its logical denotation, and conservative metadata used for pruning.
CL-12–CL-17 govern atomic catalog publication for one job with explicitly named inputs.
CL-18–CL-20 bind object lifetimes, checkpoint recovery and logical table retirement to that same catalog.
The [catalog retirement law](rtdb/RTDB/Repr/Catalog.lean) preserves the exact applied publication’s original cut when retirement closes its file lifetimes.
A new publication against the retired table is refused.
The [retained receipt law](rtdb/RTDB/System/Execution/CatalogReceipts.lean) checks a single-record publication in the retained suffix against the physical slots before its receipt.
CL-21 states compaction progress under fair scheduling.
Placement, scheduling and encoded output can vary while answers at admissible cuts agree.
The [range refinement](rtdb/RTDB/Repr/Range.lean) answers with the winners at the read cut after erasure admitted at the observed head.
The [catalog replay](rtdb/RTDB/Repr/Catalog/Representation.lean) preserves masked-winner agreement through clipping, publication, marker elision and recovery.
The [catalog range laws](rtdb/RTDB/Repr/Catalog/RangeRefinement.lean) use that agreement to preserve point observations and the selected version's canonical valid spans.
For ordered input spans, the [range system-time law](rtdb/RTDB/Repr/Range.lean) derives each successful projection’s start at the committed version coordinate and its end below the read cap or at the unbounded sentinel.
The [range version audit](rtdb/evidence/W5-range-answer-time-landed.md) includes the derived system bounds and the unified RTDB root.
The catalogue's previous COMPACT-1 obligation maps to these laws and to the composed compaction fragment.

Multi plans horizon compactions under the minimum of the read floor and the floors recorded with its live scoped and Store holds.
The checkpoint carries both kinds of holds in its fold metadata so a follower reopening from that image can recover the floor of a hold admitted before the checkpoint.
The publication records the job's horizon, and the holder and replay compare it to their folded horizon.
Horizon pruning keeps the version in force at the horizon, along with erase markers and their corresponding occurrences. [Hold and publication rules](../dev/doc/db.allium) · [Merge rules](../dev/doc/compaction.allium)
Verification remains open for horizon advancement after hold release, admitted historical answers after empty-output retirement, and replay checks across checkpoint installation. [Horizon fold](../rust/crates/tx/src/replay.rs) · [Merge path](../rust/crates/maintenance/src/merge.rs)

**Earlier evidence:** Verus checked the production merge heap and base-four bucketing.
Lean covered overlay routing, row occurrence coverage and same-time normalization.
Native replays covered mixed IID depths, recency branches, erasures and the exact-generation catalog guard.
The clean differential gate compares the checked-in merge streams with the native temporal polygon and merge predicates, including inherited erase bounds in the history position space. [Merge stream gate](rtdb/evidence/W5-merge-stream-differential-landed.md)

**Start from:** `maintenance/src/{merge,job,publication}.rs` and `merge/`; Verus areas `compaction_heap`, `iid_partition`, `tiered_publication`; `lean/` compaction files; the [publication configuration](tla/RTDBCompaction.cfg) and [coverage controls](rtdb/evidence/W5-group-landed.md).

**Open obligations:**

1. Prove each accepted output piece represents exactly its input coverage.
2. Prove the merged bitemporal events refine the original history; this needs W4's history relation.
3. Cover retry, restart, overlapping jobs, metadata depth and clipping, and every route to publication.
4. Prove the heap invariants at source level for arbitrary page counts, not only the replayed families.
5. Cohort formation, erase handling and final layout through catalog publication.
6. Equal query answers through concurrent storage operations, with full data and metadata closure.

**Done when:** The same basis returns the same answer across a job's atomic publication, including where the job emits multiple outputs or replaces several inputs.
The composed gate also checks refusal of stale plans after ERASE, lifetime updates, replay and the matching negative controls.

## W6 · Ranked search completeness

Goal: accelerated MATCH returns the reference scan's rows, and ranked early termination preserves SQL's top results.

**Already in place:** Lean proves the abstract frontier, conjunctive-match preservation and tie retention across pages. Z3 checks the binary64 rounding premises. Verus checks the production cutoff (strict dominance of both frontiers), posting assignment, scan range and impact accumulation. The native score witness passes, and its unpadded mutation fails.

Entity IIDs now use the database lineage key, table and typed entity ID.
The bytes of a UUID ID no longer supply a secondary ranking bound through its IID.
The surviving strict score cutoff must conservatively keep a tied frontier until the scan establishes a bound independently of IID order. [Keyed identity cutover](https://github.com/bijectionhq/rtdb/commit/455bd8de8cf638505013a1524d3c359bcb5887b1)

**Start from:** `rust/crates/search`; Verus areas `search_visibility`, `search_windows`, `rank_cutoff`; `smt/rank-bound.smt2`.

**Open obligations:**

1. Prove that the planner, visibility verification and index supply a complete frontier for every qualifying row.
2. Prove that each supplied maximum covers its whole source.
3. Relate the native postings iterator and persisted sidecar to the modelled complete term-window summaries.
4. Discharge the frontier proof's premise: a qualifying row's matching event is present in a pending entry or an unexpanded window.
5. Extend the cutoff to the full SQL rank key where a conservative secondary-key bound is available, and test dense ties with offset and limit.

**Done when:** FTS-1 and FTS-2's comparisons (shared files, erasures, history modes, missing files, budget fallback, exact ties, multiple MATCH predicates) run natively against the scan oracle, with a dropped-predicate and a pruned-tie mutation failing at the expected law.

## W7 · Effect-path and bypass audit

Goal: every production effect passes through its owning admission and decision.

For placed audit coverage, model provisional intake, durable scope-owned credit, exact receiver admission, terminal effect or fence, and authentic succession.
The source model [PlacedReceiverSlots](tla/PlacedReceiverSlots.tla) covers expiry with pending receiver debt and fair settlement after recovery.
Its configurations are unexecuted.
Fail controls for use of volatile admission, split terminal append, late copies after a fence, reclaim of pending credit on expiry, and reissue from a stale cut.
Trace native and hosted paths through intake, the resolver, replica decoding and apply, checkpoint installation, status and causal redemption.
A parent or exporter's offer supplies evidence only for its own boundary.

The design doc's *Production boundary and responsibilities* table names one owner per area: replica admission and apply, resolution and overlay, temporal resolution, compaction and catalog, read entitlement and GC, storage and recovery, cache, and search. For each area:

1. Enumerate every production entry point that reaches the effect, including failure, retry and ownership-change paths.
2. Record which verified decision it passes through, and what keeps that decision valid until the effect happens.
3. Where a call-path audit shows the effect can be reached without admission, add a compiler-enforced token and a compile-fail control. The replica admission witness is the existing pattern; R9 generalizes it.
4. Cache: prove generation-specific finalization, and replay paused old loads against real file leases.

Multi's disposal sweep reports `Gone` when the incarnation's registry and swept namespaces are clear.
The collector walks the lineage's retained roots and punctures pages of objects it retires.
It retires a publication's keyring once its covered objects are gone. [Disposal collection](../rust/crates/erasure/src/passes/collection.rs)
The Multi agent clears the due item on `Gone`.
The G12 completion path still needs to join the exact unit seals, surviving fork roots and confirmed key-home settlement before the terminal receipt can attest physical erasure. [Due item settlement](../rust/crates/cell/src/agent/disposal.rs) · [Terminal receipt law](rtdb/RTDB/System/Assumptions/ErasureSettlement.lean)

The Multi erase entry records the subjects and legal deadline before acknowledgement, and a successor writer can recover a pending entry from the folded erasure.
The pool's erase job writes replacement patches, registers scoped successors and punctures objects that its outside-scope reachability walk did not find.
It protects the newest root, the pending publication root and roots pinned by fork edges.
A late puncture raises a typed erasure incident and increments `rtdb_erasure_puncture_late_total`. [Writer's erase ledger](../rust/crates/writer/src/multi/erase_ledger.rs) · [Current roots](https://github.com/bijectionhq/rtdb/commit/34002a376e422ae20dd7f83770bf08c48278b157) · [Puncture incident](https://github.com/bijectionhq/rtdb/commit/c99e1a0395af319f68f6c3f11855e6a913a2c7a9)
The release receipt needs a cold held view's first provider open before the deadline and a late-disclosure refusal after the keyring lease, including a keyring change made on another node. [Historical cold held view and late disclosure preview](rtdb/evidence/W7-cold-hold-controls.md)
Unit opens can use a cached keyring for at most 30 seconds on the boot-time clock.
The local plaintext cache expires an entry at the end of the keyring lease that opened it.
The inventory needs timed evidence for remote cache reads, resident plaintext and process-key-readable spill while a node is idle. [Keyring leases](../rust/crates/keys/src/keyrings.rs) · [Plaintext cache](../rust/crates/unit-store/src/plaintext_cache.rs)
Work waiting on erasure returns `rtdb/erasure-pending` with SQLSTATE `40001` or a Flight SQL retry delay.
A punctured unit key surfaces as the `rtdb/unit-unreadable` storage fault, with SQLSTATE `XX000` or Flight SQL `Internal` when the read law cannot account for the lost rows. [Pgwire error mapping](../rust/crates/pgwire/src/error.rs) · [Flight SQL error mapping](../rust/crates/native-api/src/error.rs)
The scan omits versions covered by an erasure at the admitted cut.
The keyring opener reports `rtdb/unit-key-missing` when its keyring is absent and `rtdb/unit-unreadable` for a punctured page or retired keyring. [Keyring opener](../rust/crates/keys/src/keyrings.rs)
A Multi read at an older cut receives `rtdb/erasure-pending` when a scanned table has a later erase and a file that still needs its rewrite. [Read admission](../rust/crates/session/src/cut.rs)
The current Multi cases expect the erased row to be absent in a successful older-cut read after the rewrite, and when the erase needs no file rewrite.
An acknowledged erase hides its rows at every cut of the issuer, older cuts included, before any rewrite (ER-2), and a read its masks do not yet cover refuses `rtdb/erasure-pending` (ER-3).
The verification gate must distinguish that refusal from an empty successful answer while preserving unaffected answers. [Multi read cases](../rust/crates/session/src/serving/multi.rs) · [Erasure laws](kernel/6-erasure.md)
The Multi erase ledger carries lineage-keyed IIDs and the issuer's erasure time and deadline.
The read path checks the relevant ledger chain and the rewrite installs a replacement descriptor scoped to the issuer's subtree. [Erase ledger](../rust/crates/fold-persisted/src/ledger/erase_ledger.rs) · [Scoped replacements](../rust/crates/erasure/src/passes/erasure.rs)
An erase reaches every version at or below its `t_e` in the issuer and its descendants, a descendant's own versions written before it included, and nothing written after it (ER-12).
The Multi rewrite uses the issuer's admission time, so a child-only write after `t_e` survives and one before it does not. [Scoped rewrite](../rust/crates/erasure/src/passes/erasure.rs) · [Erasure laws](kernel/6-erasure.md)
The composed path still needs coverage for that boundary, lateness judged by a keeper witness (ER-11) and preservation of unaffected answers after rewrite. [Erasure laws](kernel/6-erasure.md)

Orphan and disposal sweeps walk current reachability and puncture an unreachable object before deleting it.
The release case needs an interrupted pass after puncture and before deletion, a successful retry, and another object that keeps the same keyring live. [Puncture then delete](https://github.com/bijectionhq/rtdb/commit/34002a376e422ae20dd7f83770bf08c48278b157)
A disposing database keeps a condemned file while a live database still reaches it.
The sweep schedules its next pass by the earliest relevant erase deadline.
Once a surviving reference passes that deadline, it names the reader in an erasure incident and increments `rtdb_erasure_reached_past_deadline_total`. [Disposal deadline and live reader](https://github.com/bijectionhq/rtdb/commit/13a16262c379b4753a393459e1863e702c35eb60)
The native cases also need a fresh outside-scope reference between the reachability scan and deletion, and a crash between removing the last child's manifest and unlinking it from its parent. [Collection implementation](../rust/crates/erasure/src/passes/collection.rs) · [Fresh successor walk](https://github.com/bijectionhq/rtdb/commit/7fd0c27590)
Post-M4 erasure completion adds the owner-decided targeted IID absence check before old-key destruction and completion reporting. [Erasure verification decision](kernel/6-erasure.md)
The ordered descendant sketch drop gives replicas a common replay event when they encounter the original or replacement statistics page.
Fresh metadata also needs to forget counts that include erased rows.
The Lean count control and fresh estimate laws distinguish invalidating sketches from rebuilding public statistics over retained rows.
The native case must compare two histories that differ by an erased row and check the same planning outputs after a sharing child reopens. [Count disclosure control](rtdb/evidence/W7-erased-catalog-counts.md) · [Fresh estimate laws](rtdb/evidence/W5-fresh-stats-landed.md)

The holder arms durable control-plane work for a pending erase and hands over its obligations on park.
The agent dispatches the erase job through domain storage. [Due items](../rust/crates/cell/src/due.rs) · [Due-item reconciler](../rust/crates/cell/src/agent/disposal.rs)
Holder residences install the commit-time sink, which attempts to arm the full outstanding set before replying.
Each set carries its journal position, and a stored item rejects writes and clears from an older fold.
The ordered erasure model preserves a confirmed pending deadline when it applies a later record before the receipt.
The forget-on-advance mutation exposes the lost deadline. [Pending deadline control](https://github.com/bijectionhq/rtdb/commit/5e9acb429ac05592f9a30b5f21dceb9959de3926)
At the same position, the exact deadline recorded during park takes priority over a serving holder's covering wake time.
An arming failure is logged and leaves the next reclaim pass or control-plane reconciliation to retry.
The composed deadline gate still needs a crash test between acknowledgement and the next pass, including failure to arm. [Commit-time sink](../rust/crates/writer/src/multi/obligation_sink.rs)

For `Exactly` and `AtLeast`, the mirror checks the last masking position in the same quorum probe as the head.
The fast path checks the captured root's own history floor and classifies later window changes and announcements as nonmasking.
It classifies a timed settlement using the effects it settles, and a missing effect classification faults the append.
RTDB pins the Logkeeper implementation of the §5a masking watermark and authenticated fork caps.
The adapter passes each record's masking bit to Logkeeper, reads the keeper watermark from the quorum view and includes a capped fork's bound in its genesis.
The later keeper pin authenticates the masking class in the record leaf, and inclusion verification checks the bytes and class together. [Masking proof pin](https://github.com/bijectionhq/rtdb/commit/7ed7bde01635cf0d9e69877875eb51ba28ea8fa6) · [Clean inclusion and scheduled tests](../dev/doc/logkeeper-evidence/masking-inclusion.md)
The pin re-enables the successor-writer mirror tests and still needs a clean native run with the capped-fork cases. [RTDB pin](https://github.com/bijectionhq/rtdb/commit/af67238d745691559fa1a2d3b2edd27d735d8210) · [Masking implementation](https://github.com/bijectionhq/logkeeper/commit/beebf19acba363c6c9552100e1754897796a0b6d) · [Fork cap implementation](https://github.com/bijectionhq/logkeeper/commit/e685143afad3b9a589731ca1e8f5a3e15a67f618)
The head-register probe refuses a terminal `End`, and a fresh writer query refuses once its segment is fenced.
The exact mirror fallback queries its seated segment and projects its position and masking watermark.
The native gate needs a same-position `End` through the mirror and confirmed paths, including a mirror with only the seated fallback.
The G5 gate also needs to check a new admission below a floor advanced in the log and the separate case of an already admitted continuation. [Exact quorum probe](../rust/crates/writer/src/multi.rs) · [Mirror selection](../rust/crates/session/src/serving/multi.rs) · [Mask classification](../rust/crates/tx/src/log_entry.rs) · [Logkeeper adapter](../rust/crates/log/src/keeper/mod.rs)
Fresh Multi reads share a keeper round only while it is still unsent.
The round must follow each participating invocation and return an unfenced quorum whose committed position covers the target.
A writer confirms the result only when its own segment and applied head cover the returned cut.
The release case needs two concurrent reads sharing an unsent round, a later read using a newer round, and a writer withdrawing when its round identifies another segment. [Shared fresh-read round](https://github.com/bijectionhq/rtdb/commit/9efb2e0a9964e4e217bae735c8f0749e28058617)
On one admitted keeper roster, the quorum laws connect durable prior acceptances to the later query target and place a confirming sample inside the read call before its keeper's fence.
The paired controls show that a single reply can miss an earlier quorum write and that a fenced reply can supply the only intersection.
The production gate needs the sample, accepted position and fence named under the same segment through a restart. [Fresh quorum laws and controls](rtdb/RTDB/System/Multi/Freshness.lean)
Upstream Logkeeper's live test refuses a mixed quorum and succeeds when another unfenced keeper restores an all-unfenced quorum.
On an unchanged fenced head, the client backs off within the fresh-read deadline while it waits for another observation. [Mixed-quorum control](https://github.com/bijectionhq/logkeeper/commit/c28ee87a61c5c7ea2da725342bd18de174c9d6a7)
The revision-4 inclusion proof starts with a strongly consistent head-register observation and verifies the segment seal and chain to that head.
The chain may end at a Cold, End or predecessor root recorded by the history.
The earlier RTDB pin `82749f98` supplied the checked root and keeper identity interfaces.
Its proof version 5 checks the position against the signed commit index, an authenticated end or a quorum fence certificate. [Root-basis rollout](https://github.com/bijectionhq/rtdb/commit/66a5e8af4a2b56e38bd07a405e96222a841ab569)
The checked-root pin passed 52 journal adapter tests in each of the base and simulated fault configurations.
The tests include typed refusal for an invalid root basis and a reachable-quorum loss request. [Landed checked-root tests](../dev/doc/logkeeper-evidence/root-basis-adapter.md)
The maintained Logkeeper refinement derives exact committed pages and acknowledged-prefix coverage from its IDEAL model.
It also derives a verified checkpoint covering committed positions of a dropped segment. [Log port refinement](rtdb/RTDB/Log/Logkeeper.lean) · [Landed root and log-port audit](rtdb/evidence/W1-1.9-logkeeper.md)
The composed held-read gate needs the admitted cut and original frame verified against the same r4 head through the committed-position proof. [RTDB transport](../Cargo.toml) · [Committed inclusion proof](https://github.com/bijectionhq/logkeeper/commit/acd92f6de641165d464288c404e9a9fee0dd3b21)
The fresh-read cutover removed the previous holder-side adapter cut helper.
The Flight Read route serves attached byte-table ranges from one admitted cut and uses the resulting plaintext view to fence delivery.
When requested, it sends the digest of the stored frame at the selected position, or a genesis anchor at zero.
The backend refuses a requested frame below the journal floor.
It sends row origins in Arrow order and includes the ancestor's database ID for a retained ancestor write stamp. [Read evidence and origins](https://github.com/bijectionhq/rtdb/commit/4592ba014764fac4e1c1bab8c35f7047b8f05f9d)
The Format 50 rollout began at Logkeeper `06678a90` and uses the inherited root's checked checkpoint and its covered position for the fork cut.
The child's log and fold use the same positions.
The earlier split-root position mapping remains in the historical result. [Format 50 source](https://github.com/bijectionhq/rtdb/commit/1bcb7de265a391b495d544d8f687b50c491df64c) · [Earlier position mapping](https://github.com/bijectionhq/rtdb/commit/829cb8554fa2b34bb50359bff05c6c18284a20f9)
The parent-root fetch helper remembers a verified root by database and digest when it is available during fork creation or child open.
On a cache miss the helper reads the parent's current Cold head.
A release test needs to fetch an inherited frame after a parent advance with an empty verification cache. [Parent-root fetch](../rust/crates/fold-persisted/src/placed_roots/fetch.rs)
The version 13 inclusion verifier takes the caller's minimum position and checks the sealed ciphertext and its masking class.
RTDB's held Read must use the same captured cut to authenticate the opened RTDB frame and its row origins. [Version 13 proof source](https://github.com/bijectionhq/logkeeper/blob/06678a901957e2f762e3f56547fe21ac05350863/history/src/proof.rs)
The release case needs a valid frame proof below the captured floor that refuses `HistoryWindow`, and a retained frame exactly at that floor that verifies. [Caller read floor](../dev/doc/rtdb-kernel-guarantees.adoc)
The live authenticated path must bind that same cut through the segment or Cold-head observation, check a fork's exact inherited origins, and exercise the grouped fallback in the Bijection release gate. [Read route](https://github.com/bijectionhq/rtdb/commit/5d547a86730f3ecd2aa47af2ab3c3a01fc82932e) · [Flight read evidence](../rust/crates/adapter-server/src/adapter.rs)

**Done when:** every in-scope entry point either establishes the decision's premises or carries a recorded proof obligation. A bypass with unknown behaviour keeps its system claim open.

## W8 · Liveness and optional contracts

Goal: state and witness the progress guarantees RTDB adopts, and verify the optional contracts the owner adopted.

The composed kernel checks eventual seating of its minimal append-only writer under its fairness assumptions; the Kafka log and its sequenced claim left with Classic mode (Pass P M.3).
The [replay bindings](rtdb/RTDB/Recovery/MultiBindings.lean) check that serving follows the won head and the applied prefix, and the [seat roll](rtdb/RTDB/Writer/SeatRoll.lean) that a fencer's end covers every acknowledged append.
The Multi release gate must substantiate those obligations with the current keeper fence, head-version comparison and applied writer transition.
It must also exercise an old acknowledgement or submission racing a version-pinned handoff, with a retry after the successor becomes writable. [Current Multi writer path](../dev/doc/rtdb-multi-writer-driven.md#kernel-rollout)
The in-process Multi suite uses real keeper state machines and the public lifecycle, `rtdb.v1.Transact` and pgwire read paths.
The enabled cases exercise a fresh session after an acknowledged write and retain an acknowledged write through killed-writer failover.
The park path withdraws its writer after sealing the Cold head.
The park case still reaches `rtdb/writer-fenced` during its own park transition. [Park ordering and remaining refusal](https://github.com/bijectionhq/rtdb/commit/ce95709a1e4316944686573ae0944f8905a3b644)
The historical fork, restore, declared-loss and erase cases await a writer-published application root.
Format 50 installs the production segment-key path.
The scenario still has to exercise the drop through that path and check unreadability of the original keeper bytes. [Multi scenario suite](https://github.com/bijectionhq/rtdb/commit/0c4e8c289ae43e61e4c1f2b4a94f739c330746b9) · [Format 50 runtime pin](https://github.com/bijectionhq/rtdb/commit/1bcb7de265a391b495d544d8f687b50c491df64c)

| Earlier obligation | Current coverage |
| --- | --- |
| Provider deadline and clock margin before collection | [Rooted I/O](rtdb/RTDB/Reclaim/Process.lean) keeps dependencies through drain. The [serving lease](rtdb/RTDB/Serve/Lease.lean) supplies the strict cutoff and rate margin for bounded stale service. |
| Writer startup independent of the last recorded stamp | `rtdb_tx::time::assign` steps past the predecessor instead of waiting: the `system_time` laws and [`shells/witnessed-assignment.json`](rtdb/shells/witnessed-assignment.json). |
| Holder admission during an activation outage | Gone by design: a seat is an expected-version head seal and the activation directory is gone (Pass C I05-05). Late service is bounded by the [segment head lease](rtdb/RTDB/Serve/ScopedDelivery.lean). |
| Clock-anchor prefix and concurrent confirmation | [Fresh basis](rtdb/RTDB/Read/Fresh.lean) proves acknowledged-prefix coverage from one linearizable observation. The current currency study still checks monotone anchors, pending observations and confirmation with a competing observer. |

1. LIVE-1: give an eligible request in stable service a progress witness, plus a mutation that disables the needed progress step or fairness assumption.
2. LIVE-2: show that a retired generation becomes reclaimable after its last obligation ends; this shares a witness with W1 item 6.
3. OPT-1: exercise reply loss, repair, and same- and changed-body retries against engine-owned receipts.
   For owned publications, establish that the decision, slot witness and consequences share one original position, repair applies current custody masks, and successors require authenticated exclusion and transfer before accepting inherited work.
   Controls remove the fence at restore or use SQL metadata expiry as evidence of exclusion.
   Application equality and schedule coverage refine their own owners over this transaction order.
4. OPT-2 and OPT-3: verify the eraser (R7) against the storage inventory: logs, checkpoints, object versions, caches, replicas, exports, backups and keys.

**Done when:** each adopted claim has its witness and its mutation.

## W9 · Combined evidence and readiness matrix

Goal: one reproducible claim per requirement, on one committed tree.

1. Re-run all proof areas, controls, model configurations and native traces together on one exact commit with `verification/run.py`, retaining tool identities, commands, input hashes and logs.
2. Publish a readiness matrix by requirement, with separate verdicts for model validity, acceptance expressiveness, minimality, production decisions, bypass coverage and composed behaviour.
3. State each trusted premise beside the claim that uses it, for example bounded clock drift and request duration.
4. Give each minimality claim a witness for its chosen weakening.
5. Link later changes to an accepted law, proof boundary or provider contract back to the affected requirement.

**Done when:** the matrix covers every requirement ID in the design doc, and each verdict cites evidence from that one run.

## Structural redesign (R3–R9)

Increments R1 (system time bounded by the log, `d85286ba2`), R2 (engine-owned retry receipts, `85a868c07`) and R3 (epoch-qualified physical names, `ae7b66e10`) are on main; the remaining six replace mechanisms rather than patch them, and supersede the matching obligations in W1, W2 and W8.
Each has a design and handoff note in [`verification/redesign/`](redesign/README.md).
The target contract and status are in `dev/doc/structural-redesign.adoc`.
The later serving review adds typed placed receipts, on-demand freshness checks, and a recoverability boundary for CDC.
See [Authority boundaries](redesign/authority-boundaries.md).

Logkeeper quorum admission binds physical journals from placement through recovery, read confirmation and retirement.
The [physical journal quorum model](tla/PhysicalJournalQuorum.tla) checks 4,500 states and distinguishes endpoint counting, trusting an opening route and confirming with the surviving members after a route change.
This evidence covers vote identity and intersection for one configured ensemble.

| ID | Increment | Depends on | Exit test |
| --- | --- | --- | --- |
| [R4](redesign/R4-residence-ledger.md) | Residence ledger (Multi directory record; classic conditional-write object) with renewable holds and a collection floor; delete `garbage_lifetime`, the fixed lease and collector wait, the reaper grace, wall-clock release stamps and the unbounded in-process registry | [Residence retirement configuration](tla/RTDBReclaim-residence-retirement.cfg) | A follower behind the log tip serves a held generation; the collector never deletes below a live hold |
| [R5](redesign/R5-recovery-roots.md) | Recovery roots as holds; L0 becomes collectable; compactor reset starts a new epoch from a root | R4 | Crash during compaction and reset recovers from a root plus the log suffix |
| [R6](redesign/R6-sealing.md) | Seal every durable unit under a publication-bound key slot in its custody domain | — | No recoverable source key survives revocation; independent copies use independent key slots |
| [R7](redesign/R7-eraser.md) | Separate horizon collection from privacy erasure; publish readable successors and arm revocation before committing | R5, R6 | A held view survives ordinary collection; privacy revocation meets its committed deadline while clean roots and independent exports remain readable |
| [R8](redesign/R8-metadata-retention.md) | Transaction metadata and retry receipts retained only for the receipt window, removed physically | R7 | Expired receipts and metadata are absent from every storage class |
| [R9](redesign/R9-capabilities-and-composition.md) | Capabilities for storage reads, provider deletes and cached pages; one composed residence model checked against emitted traces | Grows with R3–R8 | Every mutation named in the redesign fails under both TLC and the trace checker |

## Blocked: live provider qualification

Real-provider qualification needs cloud resources the owner must authorize, and the earlier AWS infrastructure has been torn down, so no agent should start it unprompted.
A mocked provider run and a real provider qualification establish different observations; the ledger keeps them separate.

- **Azure:** behaviour under load, remediation of a terminally failed copy destination, and eventual cleanup of abandoned staging. Only offline diagnostics against the production adapter exist today.
- **S3, GCS, Kafka:** partition and failover limits for each provider combination a release claims.
- **What it needs:** an owner request naming the providers and accounts, with each run recording exact source and provider identities, isolating its resources and cleaning them up.
