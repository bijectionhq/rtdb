# Reclamation subsystem

Erasure reports deadline and custody incidents through the generic `IncidentSink`.
The storage domain requires that sink at construction.
The host registers the stable incident metric names and anomaly codes before opening the domain.

Spec: [reclamation.allium](../../spec/reclamation.allium) · Lean namespace: `RTDB.Reclamation` · Crates: `rtdb-reclaim`, `rtdb-erasure`.

## Scope and invariants

`rtdb-reclaim` is a pure decision kernel computing reachability, orphan/retired-artefact collection verdicts, two-phase disposed fork-leaf birth release (`BirthReleaseCheck`), and disposal verdicts (only its `Gone` verdict authorizes key-series destruction); `rtdb-erasure` executes physical erasure, page patching, collection, and generation-series destruction through `KeyRetirement<CondemnedSeries>`.
Custody groups and per-group keys are application concerns outside RTDB (cross-pass X13).

[`rank_root_objects`](../../rust/crates/reclaim/src/removal.rs) orders a listing by physical position, epoch and key.
The [production scan](../../rust/crates/reclaim/src/kernel_step.rs) finds the failover window and the latest usable restore anchor under the logical frontier and all time bounds.
The [Verus laws](../../verification/verus/reclaim_kernel_step/laws.rs) compose the production ranking loop with the collector filter that returns the key paired with a deletion verdict.
The ranking returns every listed key once per input occurrence in the same order, applying one policy to the whole listing.
The restore scan and independent protections read the same claim evidence.
The collector computes the greatest time covered by the annex, reader lease and unpinned read floor.
A missing annex time contributes the minimum timestamp.
The time proof compares window age in mathematical integers, including underflow at the minimum timestamp.
An independent hold survives a checked ending or replacement.
A replacement supplies only the publication coordinate the caller checked.
The scan honours it only when that coordinate is its own selected newest, and supersedes below that root's physical position, so a stale or tied basis releases nothing.
Projection to a set of deletion keys is exact if and only if equal keys agree on permission.
The proof gives a three-entry counterexample where the same physical predecessor appears twice before a sole publication.
Only the second occurrence is the adjacent fallback, so the first would allow its deletion.
[`RootInventory::reconcile`](../../rust/crates/erasure/src/passes/collection.rs) reads the union of listed and admitted keys once per name.
The proof assumes this uniqueness, stable lookup for each ordered identity, history point and hold, and the set semantics of the standard library.
Listing completeness, ordering by the caller, the replacement certificate and the collector’s revalidation before physical retirement remain separate obligations.

The [shared history-floor rule](../../rust/crates/reclaim/src/history.rs) compares version and time both for read admission and for a replacement checkpoint’s writer frontier and reader lease.
The [replacement and collection proofs](../../verification/verus/reclaim_kernel/laws.rs) check the common prefix of the raised and committed versions, local placement, the actual committed time and all live pins and holds.
The pruned image and archived seal use that same prefix.
A collection receipt advances only when the settled physical frontier reaches the authenticated archive bound.
A later physical frontier preserves that decision, and a retry at the recorded version makes no further advance.
The register reread, archive authentication and provider settlement are caller obligations.

The [two-publication model](../../verification/rtdb/RTDB/System/Multi/LawfulReclamation.lean) reads both selected slots after the second edit and uses the [reader succession](../../verification/rtdb/RTDB/Reclaim/ReaderDuty.lean) graph.
The journal and the versioned [ledger image](../../verification/rtdb/RTDB/System/Compose/Resources.lean) record their heads separately.
The [single-reader projection](../../verification/rtdb/RTDB/System/Multi/LiveProtection.lean) pairs a session registered at zero with replay root one.
The [native CAS history](../../verification/rtdb/RTDB/Reclaim/Native.lean) advances to six, installs epoch two and advances to fifteen.
Compose ledger operations preserve the head.
At fifteen the graph retains the decoded checkpoint at eleven and its replay suffix before cancelling the reader at version six.
Cancellation discharges that reservation alone and does not expire its native session.
A native replica trim checks floor and head but can leave that same session active, so its record cannot establish local I/O drain or permission to retire.
Replacing registration with an unrelated retain preserves revision, head, replica floor, epoch and issued grants while losing the session.
External correspondence still requires complete observations for the same database and version, including every reader, other live root, in-flight allocation and transitive dependency.
The native retain tag alone supplies no checkpoint identity.
For a general ledger at the same head, the release uses its actual version and tests every remaining dependency.
A journal at fifteen cannot supply the ledger head or its roots.
In its single-image projection a reader starting at one blocks the sealed segment ending at six.
After its release, a second such hold still blocks six.
The [enrollment model](../../verification/rtdb/RTDB/System/Multi/ReaderEnrollment.lean) reads the published log page from one through fifteen under the session reservation acquired at zero.
With a second session pin at ID three and reader one released, the exact upper bound in this graph is the smaller of eleven and the second pin's predecessor.
Changing only that predecessor from zero to eleven preserves the owner at every ID and reverses the decision at eleven.
This models replay protection, leaving provider census completeness, release authentication, physical access and disclosure authority external.
The predecessor read uses the retained page at the fence and compares its six rows with the later journal.
Releasing the replay root records no native session end or local slot cessation.
A second hold starting at seven instead allows six, then permits eleven when it too leaves.
With only the recovery root left, completion advances the inclusive floor to eleven and preserves controls twelve through fifteen.
The [archive gate](../../verification/rtdb/RTDB/System/Multi/RetirementA.lean) additionally needs the recorded suspension reading and issued pack coverage.
Neither a logical floor nor a journal decision establishes physical cleanup.

[Ordinary rewrite drainage](../../verification/rtdb/RTDB/System/Multi/RewriteDrain.lean) pairs the replay cut at eleven with a version-53 reader of the two-file clock catalog.
The replacement at eighteen retains file three and replays nineteen through twenty-two.
`RewriteDrain.readerPath` follows the same root table across the head observation at 24.
The retry of release 1 is inert, while release 2 changes the bound from 18 to 20 after recovery root 0 retires.
`attributed` compares the live session and predecessor with the replica hold and the independently checked slot trace.
`secondPath` retains publication 27 at cut 24 and retires recovery root 3 at observed head 28.
These are decoded leaves with no supplied edges.
The observations of applied heads and the correspondence of this census to a complete deployed ledger remain external.
The physical floor remains 18 and no object receives a deletion grant.
The [sealed archive gate](../../verification/rtdb/RTDB/System/Multi/RewriteArchive.lean) uses the pre-drop state after one member trims, with the original packet spans through six.
The sealed basis still names file one.
An exact deletion can preserve this basis and the replacement only for file two, and only after every other dependency on it has ended.
A usable image at eleven keeps both inputs even if its reader has left.
The archive projection assumes authenticated vectors, faithful pre-drop storage and the actual suspension limit.
Bijection’s Worlds rulings RG-168 and RG-212 govern retained reads and pins, while Erasure rulings RG-124 and RG-129 distinguish removal and read masking.

[Retirement authority](../../verification/rtdb/RTDB/System/Multi/RetirementAuthority.lean) binds the selected replay census to the writer database at the final edit.
For a matched release at fifteen, the floor-eleven invariant tests the dependencies remaining after removing only that reader.
A second session admitted before cancellation survives a writer change, while the same request after completion falls below the floor.
The unchanged native registration still covers zero.
With two local operations in flight, closing and draining once leaves the slot occupied.
A second drain permits dropping it, and its index remains unavailable for reuse.
The [ordinary L0 tree](../../verification/rtdb/RTDB/System/Multi/MultiCatalog.lean) still requires the predecessor file for a direct read.
The separate packed example uses Logkeeper `docs/endgame/CONTRACT.md` §§1 and 4 (rulings 2, 4 and 5) and a received checkpoint.
Voter two can still serve seven through eleven after voter one trims and the sealed predecessor drops.
This model assumes faithful census and database correspondence and makes no progress or all-copy deletion claim.

### From release to storage

The [physical retirement model](../../verification/rtdb/RTDB/System/Multi/PhysicalRetirement.lean) separates a legal keeper step from a dispatch by the Logkeeper client.
The source anchors below are relative to RTDB `rust/crates/` or the Logkeeper repository.

The [interrupted removal model](../../verification/rtdb/RTDB/Reclaim/PhysicalRemoval.lean) carries the certified object version from `RetirementCertificate` into deletion at the provider and at each member store.
Lost replies, lost requests and a writer rotation leave the record owing every unconfirmed holder, and only a complete fresh listing of one holder settles it.
Every other identity on every holder survives, so pages that certified holds read stay present throughout.
It assumes no later admission re-creates the identity, and it shows that `BlobRetirement::erase`, which deletes every version at one key, is exact only when no other version shares that key.
For root objects (`KeyFamily::RootOfPositions`) the admission register supplies that premise, because `RetirementProbe::close_after` closes only an open register with no outstanding send and nothing is admitted after close.
The [admission transition](../../rust/crates/unit-store/src/retirement/admission.rs) selects each attempted replacement and the [store](../../rust/crates/unit-store/src/retirement.rs) submits it against the sampled tag.
An open register at revision r with n outstanding sends has used r + n positions of its 64-bit revision space.
A send uses one revision immediately and reserves one for a definite answer.
Admissions and recovery transfers use one immediately.
A definite answer increases the revision and removes one reservation, so it leaves r + n unchanged.
A claim, admission or send that observes a validated closed or settled register returns `rtdb.storage/admission-closed`.
Conflicting immutable bytes, malformed records and exhausted open counters cannot authorize a writer to select another name.
At r = 2^64 − 2 with no outstanding sends, accepting another create would leave no revision for its answer.
The store refuses it before contacting the provider.
An unanswered send of a unit of the erase ledger or of an erase's progress still blocks its retirement for ever while its database lives.

The name of a root object closes over an unanswered send, although a late root opens without a key.
Every reader that finds a root in a list goes through `durable_roots::read_open_root`: it reads the object and then asks the register of the name (`UnitStore::name_is_closed`).
A late object arrives after the close, so it is always read after the close and never taken (`RTDB.Reclaim.Admission.late_untaken`).
The register of the name is not the root register of the database. Where the root register is lost, it still says which listed roots are late. Where both are lost, a listed root counts as open.
A late root is no birth (`lineage::has_root`), takes part in no ranking (`RootInventory`) and never reaches the recovery region, whose copy of a closed name is withdrawn for good.
`delete_late_roots` deletes it at the start of the next collection. The files that it names wait for that and no longer.
A slow writer is refused at its answer, so it publishes no such root. The log still holds every record that it acknowledged.
A root that arrives after the receipt of its database's disposal stays, because no pass lists that database again. No reader takes it. It shows ids, log positions, times, chain digests and, in a root born with them, the salted digest of the audience and the digests of owed erases. It shows no row, table name, range or statistic.

The name of a data object, a catalog page, an erasure patch or adapter evidence closes over an unanswered send.
Each upload of these families has a claim that names its keyring before it is sent.
The claim leaves only once that keyring opens the object no more: it is retired, the object is punctured under it, or every ordinal without a name is punctured and no other claim names the keyring.
A process that is slow and not dead is refused at one of two steps. Its answer finds the name closed (`rtdb.storage/admission-closed`), or its publication finds the keyring retired or the ordinal punctured (`PublicationKeys::publish`). A root is written only after both.
What shows that no root names the object is the reach of every current root and the claims, read after the observed revision. The count of sends shows nothing.
Bytes that arrive later open nowhere. In a live database they stay as litter until a later retirement of the name or the disposal.
The [finite register model](../../verification/rtdb/RTDB/Reclaim/Admission.lean) derives exactly the valid open and closed states and projects their transitions into the existing physical retirement proof.
Even a probe that reports only whether k replies or k admissions could succeed distinguishes every local open pair.
The reply threshold is n and the admission threshold is 2^64 − 1 − r − n.
Thus the 2^63 × (2^63 + 1) reachable pairs require at least 127 bits in a fixed-width code, and reflecting the upper half of the revision range gives a code meeting the bound.
This counts the counter state alone, without the recovery target or the lifecycle tag.
The [physical codec](../../rust/crates/unit-store/src/retirement/codec.rs) starts each open or closed record with its tag and a length-delimited UTF-8 destination.
Zero length denotes a local target.
An open record also stores the revision and debt as minimal unsigned base-128 integers.
Local open records occupy 4 to 21 bytes, a closed local record occupies two and a paid record occupies one.
The revision can occupy ten bytes and the debt at most nine, since n ≤ r and r + n ≤ 2^64 − 1.
The pair r = 2^63, n = 2^56 attains both maxima, even after a transfer.
Every bucket must leave this much space in a byte vector so that an already reserved reply can grow the representation.
A truncated object, a trailing byte or a substituted leading tag fails to authorize any operation.
An arbitrary substitution inside the record can still yield another legal record.
The provider must retain and return the exact bytes selected by its comparison tag.
An ordinary edit selects create-only on absence and replacement against the observed tag on presence.
Closing uses the tag captured before reachability checks, with the original recovery target already encoded in the replacement.
The store never refreshes that comparison tag between the probe and the write.
In the [comparison history](../../verification/verus/physical_admission/transitions.rs), the ranks of absence, open revision r, closed and paid are 0, r + 1, 2^64 + 1 and 2^64 + 2.
Installation strictly increases the rank, even if its acknowledgment is lost.
A matching comparison therefore rules out every intervening installation on that key.
The bound of 2^64 + 2 installations is sharp.
The store can reserve the initial record, admit up to the last revision, then close and pay.
Requests and failures have no such bound.
If two different byte strings could share one comparison tag, a delayed close could discard a newly admitted send.
Root collection grants keys through the ranking of the [root retention model](../../verification/rtdb/RTDB/Reclaim/RootRetention.lean), and the retirement probe fixes the version, so the released campaign ranking, the probe, the certificate and the removal form one chain there.

* **Authority.** Logkeeper `src/log/heads/seal.rs` (`seal_steps`, `seal_attempt`) checks scope and predecessor, relinquishes the old writer for fencing and reads back a lost comparison without retrying over a new version.
  `src/log/maintenance/fence.rs` (`FenceRound::recover`) needs a fenced quorum, and `src/log/genesis.rs` (`install`) can still halt a locally fenced writer.
  RTDB `log/src/seat.rs` (`mark_unknown_claim`, `observed_reply`) keeps an uncertain packet even if an old reply arrives.
  Mapping an opening to the authenticated caller, installed head and delivered packet requires independent evidence.
* **Protection.** RTDB `fold-persisted/src/history/pins.rs` (`apply_pin`, `release_pin`, `expire_pins`) folds named pins using witnessed time.
  An SQL read takes no pin. The readable window keeps a root for every instant inside it, counted in commit times.
  A read whose files were replaced can lose them earlier where the database was idle, because the time since the replacement does not count.
  A read that finds a file gone starts again on the newest root or ends with an error. It never answers with rows missing.
  A pin does not identify a replay root or prove that the last local user has stopped.
  In [Native](../../verification/rtdb/RTDB/Reclaim/Native.lean), fencing preserves session coverage, expiry compares the renewal and a replica trim record checks bounds independently of local coverage.
  A replay cancellation therefore needs separate evidence of session replacement or expiry and local cessation before forgetting that protection.
* **Dispatch.** A keeper gives up records only with their whole segment (Logkeeper `src/log/maintenance/release.rs`, `Maintenance::release`).
  The Lean model keeps the per-member trim step, so it allows more runs than production has, and the trim results below are results about that model.
  Any pool of the domain can retire the key under Logkeeper's coverage rules.
  The segment's own pool requests every physical release, starting with the first, through Logkeeper (`cell/src/keeper_releases.rs`).
  Logkeeper admits that pool only once both key buckets show retirement.
  A keeper releases them only after it reads in both key buckets that the segment's key is retired.
  Logkeeper runs one exchange per requested member and reports the entire attempt.
  RTDB writes the genesis stores and their answers to `keeper-journal`, then indexes unpaid rows by database in `keeper-release` and by pool in `keeper-work`.
  A tagged journal write records final settlement before the pending name is deleted.
  A stale handover can restore a pending name, which a later pass removes without asking for the same answers.
  After indexing, the ledger reads the journal and registration again. Only an exact paid or unpaid roster can earn a handover receipt.
  A permanent seal ends registration, including a delayed repair that sees the seal while removing paid indexes.
  Once every obligation settles, disposal seals the per-log `keeper-registration` register before sweeping the journal.
  Ended nodes' served and probe logs close registration the same way before the node is forgotten.
  Any pool can remove late writes after the seal and stale indexes after settlement without contacting a keeper.
  Each of the two indexes and the journal gets an independent cleanup job visiting up to 16 names per pass.
  The database scan also repairs a missing pool entry and rechecks the journal after the create.
  Invalid pending names remain visible to the strict disposal and pool hold paths while the retry scan skips them.
  Each pool worker requests one provider page under its own pool name, at most 256 entries with up to 16 attempts in flight.
  It follows the opaque continuation even on pages with no valid names and starts again after the last page.
  Each listing job remembers its traversal across passes. A repeated continuation or three successive failures to resume cause an incident and restart that job at the first page.
  After the old pool retires, disposal can remove a restored index for a settled journal entry without a keeper call.
  The log keeps the raw maintenance port private and exposes fencing for a consistent segment of the same cell, domain and database.
  This covers segments left in an earlier pool after a move. A private restore checks its exact location.
  A covered or terminal segment drop and each physical release consume evidence of the exact journal roster.
  Terminal listing requires the ending whose inventory the journal accepted.
  Pre-barrier retirement requires a receipt covering the listed key, database, barrier base and drop limit after lease and roster registration.
  A departing pool looks up its own count in the directory's pool tree and advances its revision under one tag.
  Each installation reads the register tag before checking the head, so a delayed write must lose the comparison or appear in that inventory.
  Up to seven departures keep their progress and original hold tags across passes. The worker fills free slots in listing order.
  A separate cursor lets an eighth departure keep its progress for two passes and promotes it with its original hold tag if space opens.
  If a visit exhausts that allowance the next lookahead traversal doubles it.
  Otherwise it returns to two passes, as it does when ordinary admission resumes.
  Expiry gives another hold a turn and leaves the ordinary admission position intact.
  A failed listing leaves ongoing departures eligible to advance.
  Each database examines up to 32 installation names per pass, counting foreign entries and refusals.
  The old pool journals each candidate before requesting retirement. Each page hands over its confirmed rosters in one tagged update against the current register.
  The first traversal attempts every candidate without reading the retirement prefix. Already retired keys and cancelled private attempts can finish even if the prefix cannot be read.
  For ordinary orphans Logkeeper checks the public Cold or Hot head and walks the retained chain. If the checkpoint key is gone and ordinary work remains, RTDB can supply the exact settled prefix on another traversal.
  Logkeeper checks the checkpoint and its regional retirement independently. An incomplete walk cannot justify retirement.
  The route worker scans Cold and Hot databases independently of pool holds, up to eight databases and 32 names each per pass.
  Every live node also scans its own served log and probe log. Neither has a route. Each runs independently with one cursor and up to 32 names per pass.
  The node takes both addresses from the register bound to its client. A missing or terminal head stops that scan without creating or ending a log.
  Only the ended-node worker follows the durable node inventory to settle a departed peer.
  Each ended served or probe log persists its own regional key cursor and whether the traversal saw work.
  A page of tombstones can advance the cursor without returning a key.
  An attempted deletion that fails leaves a fresh full sweep due before the journal can close.
  A changed head tag or a retry interval schedules preparations and outstanding public swaps. Time grants no retirement authority.
  After journaling, a worker can withdraw an unadmitted reservation or fence a delayed public swap by advancing the physical head revision.
  Current Hot winners stay named until protected. Before exposing a private Park, RTDB protects the selected chain back to its Cold base.
  A public observation beyond that turn's physical base permits exclusion of an unprotected private attempt, even after wake or a move.
  RTDB records exclusion by comparing the exact installation. Logkeeper independently reopens it and checks public references and the live key envelope.
  Only a withdrawal can authorize tombstoning an absent key. Handover requires regional confirmation.
  Terminal collection fences the directory and processes all pools in pages of 32 receipts. It closes outstanding reservations even if their keys never appeared in a listing.
  The release cursor advances independently of hold cleanup. The worker reports unsettled attempts per traversal and their equivalent in full pages.
  Even an answering keeper can still have a checkpoint in flight, so the count gives no deadline for physical deletion.
  Logkeeper reports whether that store signed a final release, answered without settling, or stayed silent throughout the attempt.
  RTDB accepts an operator's destruction record only for that exact store when it stayed silent or only an authenticated replacement answered.
  A failed lookup leaves signed answers available and authorizes no substitution.
  An ended database keeps the same obligations until every store settles.
  The members come from the segment's genesis, or from the paged `installed-keepers` directory that the head register updates before each head swap that installs a segment (`log/src/scoped_head/installed_keepers.rs`).
  The second source covers a segment that is found only by listing its key, because no keeper described a newer one.
  When the old Hot segment is empty, the register also retains its full genesis before replacing the head.
  After a move, every entry naming the old pool keeps that pool open.
  A failed head swap can leave such an entry for a segment that never joined the public chain.
  RTDB retains the installation until the journal accepts the exact roster and both regions confirm retirement.
  Hold cleanup checks the live chain, then `installed-keepers`, then `keeper-release`.
  The [prefix proof](../../rust/crates/reclaim-ledger/src/collection/keeper_release/parked_prefix.rs) follows up to 256 settled predecessor links per pass from the exact checkpoint, then inspects all copies in pages of 256.
  Every overlapping copy must be settled, including an empty segment at the same extent.
  Settled links remain in the journal until disposal. If the listing has more rows than the chain, additional scans check uniqueness in windows of at most 512 segment and successor names.
  The worker keeps continuation history for cycle detection. It discards each page of rows and receipts before the next pass.
  The final pending scan reads at most 256 names per database per pass.
  Only a fresh fenced inventory without local installations and a complete pending scan allow deletion against the original hold tag.
  This order catches a duty handed over during cleanup.
  A read error at any step keeps the hold.
  Logkeeper `TrimRound.query_reaches` characterizes the final round's minimum for a nonempty membership, after the finite position check and before the genesis base check.
  `keeper/src/core/read.rs` (`read_durable_with_overlay`) refuses an absent slot.
  In `dispatch_gap` the two voters at fifteen suffice for deferred success, but the missing third reply prevents any send.
  In `caught_up` the new slot starts at six and accepts seven through eleven without changing history.
  With complete replies, delivering the request to voter one alone now leaves eleven open on voter three after voter two is lost, reversing the observation in `one_loss`.
  [RetirementRead](../../verification/rtdb/RTDB/System/Multi/RetirementRead.lean) compares both paths in `authorized_round` under the same authorization and checkpoint transfer.
  At the ordinary tip of twenty-two, `repair_steps` uses the actual writer log for accepts seven through eighteen.
  `ordinary_queries` distinguishes a retry that reaches eighteen from an incomplete retry that defers even after a full sample.
  These are ideal continuations and a query projection, with no evidence of an RTDB hot trim sender, simultaneous observations, a successful repair RPC or complete deletion.
* **Capacity.** [ReclamationBudget](../../verification/rtdb/RTDB/System/Multi/ReclamationBudget.lean) counts the interval removed at one keeper member under current checkpoint verification and reader clearance.
  The existing generation and its written prefix persist along every ideal continuation.
  At the deployment boundary a grant leaves an occupied key intact, deletion empties just that key, and settlement changes neither the journal nor proposal supply.
  Every later successful creation needs a different key.
  Neither projection measures provider space returned.
* **Durability.** In Logkeeper `keeper/src/store/drive.rs`, `sync_batch` binds completion to the WAL open, ticket and encoded end before `SyncedBatch::publish` applies the group.
  A crash can separate sync, publication and reply.
  [TrimCompletion](../../verification/rtdb/RTDB/System/Multi/TrimCompletion.lean) links the projected WAL base to the one-member advance in `silent_sync`.
  In `ordinary_round` the same full query allows a delayed advance on three after two is lost and one restarts.
  The last direct source for eighteen disappears, while one retains nineteen through twenty-two.
  [RegisteredTrim](../../verification/rtdb/RTDB/System/Multi/RegisteredTrim.lean) uses the generation-six winner, its exact receiver key, and the fresh session at revision nine.
  The repaired pair supports the next opening before any wipe.
  At head 22, `advance_iff` requires the selected key, delivery of file three and absence of position 18 from the full dependency closure under the stated register and policy conditions.
  The catalog pages are fixed in this comparison.
  In `protected_restart` the unrepaired query defers and member three still holds eighteen after the first trim.
  The log chain propagates every earlier dependency to the applied cut, so one endpoint test suffices once the closure is complete.
  At head 24, `twenty` uses that test at 20 given a complete recovery basis there.
  Either the prior recovery root or the new reader can still reach 20.
  `Replica.next_floor` schedules release and completion in the admission model alone.
  Physical correspondence requires a new durable opening, a complete census and evidence that the reader's IO has drained.
  [ReaderCensus](../../verification/rtdb/RTDB/System/Multi/ReaderCensus.lean) states the multi-reader census over any handoff, and `ReaderRelease.Released.census` instantiates it on a published winner's own image, so no position is fixed in the census itself.
  The incarnation-to-numeric database mapping, sampled authority, scope authentication and actual storage outcomes remain external.
  Native recovery still needs faithful WAL replay and separate evidence for the sealed predecessor and its archive gates.
  Restart through `keeper/src/store.rs` and `keeper/src/store/wal.rs` (`Wal::recover`) depends on durable storage and faithful replay.
* **Disposal and reopen.** RTDB `writer/src/pipeline/flush.rs` (`drop_prepared_segments`) rechecks the seat, root and protected predecessor boundary for rolled segments.
  `suspension.rs` (`release_read_segments`, `drop_limit`) reads the segments that a suspended writer rolled past before they may drop, and keeps that read frontier separately from reader release.
  Where it keeps a segment, it asks the domain's reclaim port (`WriterReclaim::page_kept_suspension`) to raise an incident near the earliest deadline of an open erase.
  `CollectionRecords::drop_journalled_segment` checks predecessor coverage and keeper admission and awaits the writer's preparation callback before registering a sender.
  Only the collection ledger can construct the prepared send or switch to retry under an existing registration.
  Logkeeper `src/log/maintenance.rs` (`drop_segment`) retires the key without sending a physical drop.
  RTDB `log/src/database_scope.rs` (`confirm_tombstoned_segment_drop`) requires positive regional evidence on reconciliation.
  `acknowledge_segment_drop` in the collection ledger retires recovery and obtains a lease deadline before settlement.
  RTDB `log/src/segment_log/retained.rs` (`read_retained_prefix`) discards a trimmed attempt and restarts only for a serviceable target.
  The chosen root, files, keys, masks and suffix still need authentic surviving reads.
  No progress bound follows without delivery, scheduling and storage assumptions.

### What a deletion on a live database must leave

Every object that a live database deletes goes through one of these decisions.
The table names who may still need the object and what keeps it for them.
A disposed database is under [Whole-log disposal](#whole-log-disposal).

| Object | Who may still need it | What keeps it | Decision, contract and Lean statement |
| --- | --- | --- | --- |
| Log records and the key of a segment | A recovery, and a writer that takes over with a held batch | A covered root at or beyond the segment's end. Every later register keeps one. A held batch that a quorum took lies at or before the sealed end. | `CollectionRecords::trim_basis` (`TrimCut`, area `segment_collection`), `System.PublishedPoint.published_point` |
| The same records | A receipt, a retry, a certificate or an export that reads the frame itself | A pack in the seal archive. The drop takes a `KeptRecords` that covers the whole segment. | `KeptRecords::of` and `covers` (area `segment_collection`), `System.DroppedRecord.nothing_lost` |
| A pack of the archive | A read at or above the restorable floor, a retry within 24 hours of its decision, and the drop of its segment, which only a pack describes once the keepers are lost | The floor, then the keepers' lower bound on now, then the settled row of the drop journal | `Archive::evidence_bound`, `Serve.RestorableFloor.{a_retired_pack_is_strictly_below_its_own_committed_floor,a_pack_let_go_answers_no_live_retry}` |
| A root object | A recovery and its fallback | The newest published root and the one before it | `rank_roots` (`root_may_retire`, area `reclaim_kernel_step`), `Reclaim.RootRetention.{newest_kept,previous_kept}` |
| The same root | A restore point, a pin or backup pin, a scoped hold, a reader's lease | The newest root at or below the floor of all of them, and every root above that floor | The same function, `anchor_kept`, `uncovered_kept` |
| The same root, for a pin or a cursor taken after the newest root was written | The holder of that pin, which the ranking does not see | A new hold starts at or above the restorable floor and the read floor, and the kept anchor serves both. The floor never passes a hold. | `history::admits_hold` (area `reclaim_kernel`), `the_anchor_serves_a_hold_it_never_saw` (area `reclaim_kernel_step`), `Reclaim.HoldAdmission.held_history_stands` |
| The checkpoint of a head | A recovery that opens the head | A checkpoint has no object of its own. It names a root object by position and digest, so the rows of a root object decide it. | `rank_roots` |
| The same root | A fork, a fork's birth, a registered root, a pending upload | Four holds, any one of which is enough | The same function, `independent_kept`, `fork_kept` |
| A page, a file or a catalog object | Any reader that opens a kept root, a fork that shares the object, a pending upload | Reach from every kept root of every sharing database, and the claim of the upload. Unknown generations keep everything. | `removal_step` and `reach_step` (area `reclaim_kernel_step`), `Reclaim.Safety.reach_disjoint_granted`, `Reclaim.SharedReach` |
| A checkpoint of the reactions in the deadline index | A restore, a continuing fork, an exported image, the successor of a declared loss. A missing checkpoint reads as a database without reactions, so no reader sees the loss. | A trim keeps the newest checkpoint at or below its bar and all later ones. The bar is the lower of the floor and the newest registered root, or the oldest kept root. A birth below the floor is refused. | `trim_reaction_cuts_below`, `RowDeadlineIndex::inherited`, `Reclaim.CheckpointTrim.every_reader_finds_its_checkpoint` |
| A page of the deadline index | The head's roots, the slots that a dropped head keeps, every checkpoint they hold, a publication in progress | A listing before the head is read, reach from all of them, and a move of the head after the listing. The owner of the writer sweeps while the database works, in bounded rounds, and an erase review sweeps the whole index, also in bounded rounds. A reader of a head superseded more than five minutes ago can find a page missing, which is an error that it retries over the current head and never an empty answer. A page missing under a head that has not moved is lost, which is a damaged object with an alert. | `PageSweep`, `delete_unreached`, `Erase.DeadlineSweep` |
| A row version that a rewrite leaves out | A read, a pin, a scoped hold or a restore at or above the read floor | The horizon of the rewrite is the lowest of the read floor, the holds, the pins and the pinned reads. It is judged at the publication and again at the replay. The read floor never falls, and a restore below it is refused. | `compaction_horizon`, `Erase.{DroppedRows,UndoneRows}` |

What each row rests on, in the order of the table. A contract is Verus on the function that decides. In every row, that the caller hands that function the true lists is read in the source.

* **Contract, five rows:** the records and the key of a segment, a root object for a recovery, a pin or cursor taken later, the checkpoint of a head, and a root for a fork, a birth or an upload.
* **Contract with one part read, three rows.**
  * Records that a receipt reads: the pack at a position comes from the segment that was installed there.
  * A restore point, a pin or a hold: the floor never passes a hold.
  * A page, a file or a catalog object: a whole walk returned every name of its root, and both `reach` and `reader_of`, the paged walk of a lineage too large for it, settle only by `reading_order::onward`. That a walk names every birth whose catalog shares the file is read.
* **Read, one row:** a pack of the archive. `whole_prefix` and `answering` have contracts. `evidence_bound`, which joins them to the packs and their last times, has none.
* **Lean on a model, three rows:** the checkpoint, the page of the deadline index and the row version. That the code has the steps of the model is read, with the shells `deletion-sites` and `deadline-copies`.
* **Nothing:** no row.

`System.KeptImage.a_presented_image_stays` joins the rows for roots and files over a whole run: if each deletion carries what this section says, a published root with all its files answers for a presented image at every later instant.

An explicit floor raise is the one case in which the fallback root and the anchor go: the pruned root must then be the checked recovery basis, and the floor's seal must be archived.
That the floor never passes a hold rests on `project_floor`, `floor_clamp` and the comparison of the head in `compare_hot_retention`. Shell gates `floor-raise` and `pin-floor` check their source, and no contract states it.
A root alone does not let a log record go, because it holds rows and no frame.
Before the archive check, only the order of the callers kept the packs ahead of the drop.
The archive reads its index for the account and opens no pack, so the account says that a pack was stored and not that it can still be read.
If the archive lacks a record, the segment stays, the drop pass of the writer reports it with `rtdb/park-tail-retained`, and a writer that takes over still opens. A restore over a parked segment is refused, because it must drop that segment first.
A writer that opens over a parked segment reads the index, so an outage of the data bucket refuses that opening. It read the same bucket for the root before.

A deletion of an object rests on lists that do not name it: no root, no birth, no claim.
`rtdb_blob::Listing` is such a list, and only a reader that took the last page makes one. A refused, cut or repeated page makes none, and a directory of no known family is refused.
Each reading carries its place in one order of the process, drawn before its first request. `RetirementProbe` draws its place once it saw the admission of the candidate.
`decide_object_removal` takes the roots and the claims as such values, and a member without its list of births is missing evidence. `Delete` carries `rtdb_reclaim::Unneeded`, which names the database, the object and the earliest place of all that the decision read. It cannot be copied.
`RetirementProbe::close_after` takes it, refuses evidence about another object, and closes the name only if that place follows the probe. `close_ended` does the same for a name of a database whose tombstone was read after the probe, and it closes every name over an unanswered send. So "read after the probe" is a comparison of two values, and a caller that reads in the wrong order deletes nothing.
A protection can pass from one list to another without a new admission: a root takes over from a claim, and a birth from a root. The list that gives is therefore read first. The decision keeps an object whose roots were read before its claims, and the walk refuses births that were read before the roots (`RTDB.Reclaim.ProbedReading.handed_is_seen`).

A database's pins and scoped holds are read from the newest root and not listed. The deletion of a root object reads the register again after its probe and stops if it changed.
The ranking alone gives `Superseded`, which permits nothing. `Superseded::unneeded` forms the evidence from the claims, the register and the lineage as they are after the probe.
The units of a retired erase rest on its stored retirement record, which never goes. `decide_retired_erase` forms the evidence from that record, read after the probe of each unit. `decide_late_birth` does the same for a root object that was stored after the disposal of its database, from the completed disposal. No call in production closes a name without such evidence.
Families that close no admission, such as registers and leases, have no probe and make no comparison, so nothing stops a later creation. `ObjectRetirement::retire_ungated` therefore takes `rtdb_reclaim::Abandoned`, which `decide_abandoned` forms only where the tombstone of the database was found. No reader opens an ended database, so what is written there late serves nobody, and its next inventory finds it. `retire` refuses such a name. A claimed name of this kind stays while its database lives.
One reading of a family serves many names. `settle_retired_objects` and `sweep_disposed` probe up to 1,024 names first, a larger record alone, then read the claims, the family and the withdrawn roots once, and then decide over each name. An older reading fails `close_after`, so a batch cannot delete by an old answer. What changes after the reading either moves the admission of the name, which refuses the close, or lets go of a protection, which only keeps the name for one more pass.
Two retirement records that name one object are settled apart, because the close for the first refuses the probe of the second.
The disposal of a successor of a declared loss asks for the readers of each of its patches again after the probe, because a fork beside the loss is not in the walk from the successor.

Collection of packs stops at a gap in the index (`whole_prefix`, `whole` of `DroppedRecord.Filed`), because its mark answers for every record below it. A pack that never arrives keeps all later packs of its database.

The key sweep before a barrier (`authorize_pre_barrier_retirement`) runs where the drop journal does not show that every older segment settled.
It deletes keys whose segments it cannot place, so one of them can belong to an installed segment that no decision dropped. The order of the earlier drops was all that kept its records.
The sweep now also takes an `AccountedHistory`: packs hold every record from the start of the log through the barrier, or collection let them go. If the archive misses one, the sweep and all later drops of that log wait, and the writer reports it.

One thing is still read from the source and not proved: the pack at a position comes from the segment that was installed there.

### A delete marker of a row stays

A deleted row leaves its newest version, which says that the row is gone. No merge drops it, so each deleted key costs one marker until the key is written again.
A marker may go only if all three hold:

1. Its system time lies before every cut that can still be read and before every version that a restore can reach.
2. The rewrite reads every file that can hold an older version of the row: the lower levels, aged runs, cold archives, and the files that a fork reads under its cap.
3. The older versions go in the same rewrite.

If the second fails, an older version stands up again as current. With a history window of 100 years the first is not met in practice.

### Every place that deletes

The shell `deletion-sites` holds this list as text. A module outside it that deletes an object, a key, a record or a log segment, or trims the deadline index, fails the gate. Whoever adds a place adds it here with what keeps the thing for its readers.
Paths are relative to `rust/crates/`.

| Place | What it deletes | Why nobody needs it |
| --- | --- | --- |
| `erasure/src/passes/collection.rs` and `collection/root_objects.rs` | Objects of a live, dropped or lost database, and their keys | The table above, with an `Unneeded` for each name |
| `erasure/src/passes/erasure/swap.rs` | Uploads of an erase that no swap installed, by their key | A claim of the same pass that no publication took |
| `reclaim-ledger/src/collection/staged_payload.rs` | The payload of a commit that was not sent, or of a disposed database | The record has no accepted frame, or the tombstone stands |
| `reclaim-ledger/src/held_answers.rs` | Kept answers | The held-answer floor passed their cut, a purge matched them, or the database ended. No time ends them |
| `reclaim-ledger/src/collection.rs`, `keeper_release.rs` | Claims, journals, hints, tombstones, the root register, keeper releases, a birth root stored after the disposal | Its disposal was completed, a root or the deletion settled the claim, the stored ending precedes the register, every keeper answered |
| `unit-store/src/publication.rs` | Claims of one pass | The log-tail claim of the landed publication holds the object |
| `log/src/segment_log.rs`, `writer/src/pipeline/cut_evidence.rs` | Keys of single records and of a staged fork filter | A registered root covers the record and a pack holds it, or the filter was refused |
| `writer/src/pipeline/{flush,fork,park,seat,writer}.rs`, `writer/ports.rs`, `cell/src/lifecycle/seats/parking.rs`, `log/src/database_scope.rs`, `database_scope/dead_keys.rs` | Log segments and their keys | `TrimBasis` and `KeptRecords`, or the end of the log |
| `keys/src/database_keys.rs`, `family_head/recovery/buckets.rs`, `lineage/src/lineage_secrets.rs`, `lineage/fork_fence.rs` | The key series of a database, an expired recovery bucket, the secret and the fence of a family | The ended database gave up its last object, the bucket's time passed, the last member of the family is gone |
| `lineage/src/lineage.rs` | Edges, birth references and index entries | The child ended, or a disposal receipt stands |
| `writer/src/pipeline/{flush,writer/row_deadlines}.rs`, `cell-due/src/due_runner/row_deadlines.rs`, `row-deadlines/src/{ended_copies,page_sweep,stored}.rs` | Checkpoints and pages of the deadline index | The two rows above, or an `UnreadHead` |
| `cell-due/src/{due_queue,fired_dues}.rs` | Timers and fired entries | The delete names the write that was listed before the head was read, or the database is disposed |
| `cell/src/disposal.rs`, `log/src/terminal_register.rs`, `cell-records/src/{records,fences}.rs` and `records/*.rs` | Control records of a database, a pool or a node | The drop is proven, or the delete names the write that was judged (`Erase.JudgedDelete`) |
| `cell-records/src/records.rs` `retire_membership`, `records/routes.rs` `trim_route_journal` | Old membership changes and route pages | A published summary or floor names what stays, and a reader starts there |

`blob`, `store`, `unit-store`, `keys` and `host/src/logkeeper_logs.rs` hold the primitives. They decide nothing.

#### What a stale or a repeated deletion finds

Each row names one act that deletes, the proof that covers what it deletes, and what happens if the proof got old or the act runs twice.

| Act | Function | Proof | If it is stale, or runs again |
| --- | --- | --- | --- |
| Retired files | `settle_records`, `settle_final_retirement` through `settle_retired_objects` | Claims, reach of the family and withdrawn roots, read once after the probes of all names of the batch, then `close_after` | A stale reading fails the close. A close is for ever, and the record keeps the seals. |
| Ended uploads | `collect_orphans` | Keeper time read before the claims, and the claims read again after the probes | The claim stays until each keyring is retired. |
| Catalog pages | `sweep_retired_catalog_pages` | The keyring is retired in both regions, and no claim or root accounts for the page | The same close decides. |
| Root objects | `retire_root_objects` | The ranking, with the register and the claims read again, birth roots and fork edges | A changed register stops the pass. Owed closes resume. |
| A dropped database | `sweep_disposed`, `forget_ended`, `destroy_series` | `DisposalVerdict::Gone`, and the mark of the disposal before each deletion | Each step can be repeated. |
| Keyrings | `puncture_retired`, `retire_discarded`, `destroy_late_ring`, each through `RingInventory::condemn` | No other claim, and every name of the keyring read as missing or given up, both regions settled | The claims are released last. |
| Pages and keys of an erase | `EraseSwap::erase` | The punctures lie in the `PunctureScope`, the successor is published, and the intent is stored first | After a lost reply the claims stay. A successor that moved is built again. |
| Recorded answers | `HeldAnswers::{collect_retired, purge_matching}` | The durable floor or fence stands before the first page | It can be repeated. |
| Ledger entries of an erase | `retire_erases` through `retirement::{publish, remove}` | A settled archived receipt whose sources are current, windows that elapsed, fenced forks, and images read again | The head is compared and swapped, and the removal can be repeated. |
| Log segments | `reconcile_segment_drops`, `disposed_log::retire` | The drop journal and the checked ending | The journal resumes. |
| Deadline copies | `clear_ended_deadlines`, `RowDeadlineIndex::{delete_unreached, delete_all}` | A listing from before the head moved, or an `UnreadHead` | It can be repeated. A root that does not open stays alone and is reported. |
| Payloads of a lost region | `retire_unheld_lost_payloads` | The lineage names no other reader | It can be repeated. |

`MaskingMarkRegisters::close_database` closes a mark and deletes none, and `UnitPurge::scan` deletes nothing.

#### What an erase removes

Each row names a kind of copy of an erased row, what removes it, and what checks that before a receipt.

| Copy | Removed by | Checked by |
| --- | --- | --- |
| Row images, undone versions and attachments | `EraseSwap::erase` over `Patcher::patch_file` | `ContentAudit::data_file` |
| Index sections, backfills and router sections | The same patch, and `retired_router_sections` | `ContentAudit::index_sections` by name, `ContentAudit::named_without_image`, which asks the stored rows and no ledger entry, and `ContentAudit::named_unseen`, which asks for entries that no retained root shows, also because their valid slice starts after the valid time of a fork, and needs no row |
| Statistics, Bloom filters and zone maps | A replaced metadata object, whose old one is punctured | The audit, with `value_bearing` for a catalog record |
| Sketches | `erase_sketch_pages` | The audit |
| Recorded answers | `close_scope` through `purge_matching` | `ScopeClosed` |
| Receipts of writes | `ReceiptDependencies` with `SourceCut::precedes_erase` | The audit |
| Images in a feed | Nothing: no copy is stored | |
| Cold runs | The same swap, because `BoundedCatalog::erasure_tries` puts them in the plan | The audit, and then `build_cold_erasure` settles the manifest |
| Files of forks | `ErasePlan::scope`, `Joins`, and an armed rewrite of each reader | The walk of each member |
| Copies in the other region | `settle_recovery`, `review_lost_regions` | The lines of the receipt |
| Staging files | `collect_orphans` once the claim ended | `StagingHeld` and `images_through` refuse before that |
| Log frames | `review_frames` and the drops of the segments | `frames_destroyed` |
| Timers and deadlines | `clear_ended_deadlines` in `review_member_images` | `ImagesHeld::Deadlines` |

What an audit proved counts only while each audit that failed has an answer from a later one that passed. `Audits` in `erasure/src/audits.rs` holds both, so no reader sees the one without the other. Verus area `erase_audits` proves it.
`erasure/src/overlooked.rs` decides which file an erase passes over and which declared loss raises an alert. Verus area `overlooked_erase` proves both.
`erase-ledger/src/finished.rs` decides by which answers of the ledger an erase counts as finished. Verus area `finished_erase` proves that nothing unsettled lies below the position that a node remembers as settled.
`erasure/src/passes/collection/coverage/gaps.rs` names the generations of an ended database that nothing certifies. Verus area `generation_gaps` proves that each position up to the end is certified or named.
`coverage/certified.rs` beside it states what Known coverage means over the manifest of the archive and the newest root, and the same area proves that each answer is Known exactly then.
`erase-ledger/src/closed_units/` decides which runs of closed units answer for a ledger and what their pages say. Verus area `closed_units` proves that a unit which a settled erase closed is always found, and that a page which was not read never says otherwise.
`erase-ledger/src/retirement/window.rs` decides when the entry of an erase may be retired. Verus area `retirement_window` proves that no witness, lease or captured answer from before the erase is left then, and that no entry is skipped.
`erasure/src/settlement/member_log.rs` joins what several erase jobs show of one log. Verus area `member_log` proves that the log is settled only once every job shows it settled.
`erasure/src/passes/erasure/upload_claim.rs` decides what the claim on an upload that no root names proves about an erase. Verus area `upload_claim` proves that a claim without a version of the erase's history clears nothing.
`erasure/src/progress/reader_lease.rs` decides when the punctured keys of an erase open nothing any more. Verus area `reader_lease` proves that no reader lease counts as over before both regions agree.
`erasure/src/pending_retirements/late.rs` decides when a waiting ledger entry is told as late. Verus area `late_retirement` proves that a node tells each entry once.
`erasure/src/passes/erasure/swap/floor.rs` holds the lowest generation at which an erase job may swap. Verus area `swap_floor` proves that no later swap of the job falls at a generation that a ring closed.
`erasure/src/passes/erasure/member_due.rs` decides when a member's share of an erase starts, is driven and raises an incident. Verus area `member_due` proves that no review of owed work is armed past the next of these times.
`erasure/src/passes/erasure/pass_state.rs` holds how far a pass came with each erase. Verus area `pass_state` proves that a pass that fails names every erase that it did not finish.
`erasure/src/progress/work.rs` adds up the work of several passes. Verus area `rewrite_work` proves that no sum hides a write or a loss.
`erase-ledger/src/erase_ledger/limits.rs` decides when a ledger is full and by when the units of an erase are removed. Verus area `erase_limits` proves that the removal is never due before the legal deadline.
`erasure/src/passes/erasure/audit/verdict.rs` says whether the audit of an erase passed. Verus area `audit_verdict` proves that an audit that left an object unread never passes.
`erasure/src/passes/erasure/drops.rs` judges what the drop journal says of the frames an erase covers. Verus area `covered_drops` proves that such a frame counts as destroyed only where linked drops lead past it, each settled and past its leases.

#### Where the destruction of a key can stop

Each row names a crash between two durable steps of an act that destroys a key, and what a retry finds.
A key that goes too early is a lost database, and one that nobody destroys is an erase that did not happen.
The table is read from the code, and no test was run for it.
Where the log removes something, see "Where a removal can stop" in [writer.md](writer.md).

| Act | What it checks first | It stops after | What stands | What the retry does |
| --- | --- | --- | --- | --- |
| Key series of a database, `DatabaseKeys::destroy_series` | The disposal verdict is `Gone`, no owner references the database, the edge to its parent is closed and its id is spent. The grant names the space of this database. | one of the two copies of a generation became a tombstone | The generation reads as `Destroying` and opens nothing. | It destroys the generation again, and goes on to the first one that was never minted. |
| The same | The same | the series, before the log, the lineage record or the tombstones of the database | The tombstones, which go last, still lead to the database. | It repeats the disposal and finds the keys destroyed. |
| Keyring of ended objects, `CondemnedRing::retire` | `RingInventory::condemn`: no other claim names the ring, by a list that answered before the names were read, and every object is absent or given up. The tombstone replaces exactly the revision that was judged. A ring that nobody created gets an empty copy without seeds first, and the tombstone replaces that. | the tombstone in the primary, before the recovery copy | The ring holds no seed in the primary, and no object can register in it. | The next retirement finds the tombstone and follows it to the recovery copy. Claims go only once the ring answers retired. |
| One object or page, `puncture_object`, `puncture_then_delete` | Nobody else reads the object, the leases of readers lapsed, both regions are settled. | the puncture in the primary, before the recovery copy | The act answers `Unsettled` and the object stays. | It punctures the recovery copy, and deletes the object only then. |
| Swaps of an erase, `close_swaps`, `confirm_swaps` | The generation that is closed is the one of the pass. | some rings are closed | The closure stays owed, because no answer counts as closed. | It closes the other rings, and confirms that both regions hold the floor of each. |
| Family secret, `destroy_last_member`, which takes a `CondemnedFamily` | The database has spent its own id, and so has every other member that was born or imported here. A member with a root and no birth record lost the record and keeps the key, and one that cannot be judged stops the act (`OtherMember::judge`). No other can still be imported: the images of the lost region have ended by a keeper round, and the members are listed again after it (`condemn_family`). `fork_fence::retire_slot` refuses while an instance, a waiter or a lease of a stream whose id is not spent stands, and removes a lease that a stale writer opened after its database was disposed. | the lineage record is removed, before the secret | The birth record of the last member, which goes last. The register of the family is permanent and still lists it. | It finds the step by the birth record, and destroys the secret and then the slot. |
| Recovery bucket, `ExpiredBucket::of` | A round of the keepers lies wholly past the expiry. | some of its three generations are destroyed | The bucket is registered as live and its keys are gone. Its expiry refused every use already. | It destroys the others, and then the witness closes the bucket. |
| Family head, `FamilyHead::commit` | Both regions are prepared and the witness compares the head. | the preparation, or the witness | The witness alone says which head stands. An epoch that is still open stays pending. | It reads the outcome and settles both regions by it. |

The last two run only behind `RecoveryActivation` and `EraseActivation`, which refuse in production.
What blocks `RecoveryActivation` is in [storage.md](storage.md#what-a-region-recovery-promises), and the comment at `EraseActivation` says what blocks the other.
A disposal without a `KeyRetirement` refuses with `rtdb.erasure/disposal-without-retirement` before it spends the id of the database, so the tombstone stays and leads a later pass to the keys.
`erase-ledger/src/masking_mark.rs` and `fold-persisted/src/persisted/page_reader.rs` delete in tests only.
Caches and in-memory indexes are not listed: a miss reads the store again.

### Collection and custody

Collection groups recorded seals, settled punctures and upload claims by keyring in a passive `RetirementBatch`.
Its `RetirementLeases` remembers only successful witnessed writes for this database and this pass.
The durable CAS ledger merges overlapping deadlines by maximum and collapses excess scopes to the unbounded maximum.
A pre-write covers interruption during mutation.
The collector samples again after regional settlement because a reader may open during a long pass.
Only successful refresh permits destructive claim release.
A release names its database and refuses every claim, before any deletion, where one belongs to another database.
A staged custody record or a sealed header can itself be the last durable retry marker.
Those paths refresh immediately after regional settlement while that marker is still present.
The writer, disposal and loss collectors all use the ledger's staged custody operation.
A failed refresh leaves the marker available for another attempt even after the initial deadline expires.
A missing upload waits for every tagged ring, even if a different ring already retired.
A rooted upload instead transfers custody to the sealing keyring's recorded names before releasing the claim.
Reading claims before names observes at least one side of that transfer under the listing and freshness premises below.
A blocked ring with no destructive work does not advance the deadline.
Once work and retries cease, a witnessed floor reaching the final deadline ends lease protection.

A raised history floor moves the annex's restorable floor, the catalog's read floor and the next root's reader lease and writer history floors together.
Compaction prunes the complete catalogs and covered log segments drop.
Once a pruned root is the checked recovery basis and the floor's original seal is archived, collection can release the prior recovery and restore bases.
The floor anchor opens a catalog at or below the logical floor, using the catalog's published version frontier.
Seal archive collection retires packs strictly below the floor's physical boundary carried by its head annex, each once the keepers' witnessed lower bound is 24 hours past its last frame, because a retry answers from it until then (`Archive::evidence_bound`), and only once the drop of its segment is settled.
The packs that wait are charged to a limit of their own, and at that limit the writer refuses new client writes and keeps the packs (`dev/architecture/writer.md`, "Limiting kept retry evidence").
The floor's certification does not wait for those packs: the pass reports when the next one may go (`Collected::revisit`), and the collection due fires again then.
The history receipt joins a settled physical log prefix with the floor's version and any separately certified owner versions.
Registered roots, claims, open fork edges and birth references continue to protect their roots.
The warning "Keeping a catalog for a born child that lost its lineage register and its birth record" names a child whose reference no pass can release. The parent's last pages stay until that child publishes a root of its own.
Every root-register edit goes through one passive command, `CollectionRecords::edit_roots`, which reads the register once, computes the edit and schedules fresh bytes carrying a fresh `WriteId` under the observed tag and write identity.
An equal register written by another edit therefore never shares stored bytes or a content-derived tag, so a delayed send scheduled against an earlier revision (for example a first-split release against a hold that was released and taken again) is refused.
A lost reply is settled by one read-back of the same key through Logkeeper's `settle_tagged_mutation`: the edit's own stored bytes return its answer, another write or absence recomputes the edit, and a still-standing predecessor surfaces `OUTCOME_UNKNOWN`.
The command never credits an edit from an equal decoded register.
`RootRegister::edited` decides each edit, and only the register it returns can be written.
It keeps a covered root at or beyond every cut covered before: `RootRegister::keeps_newest` compares the two newest cuts, and `edit_roots` answers a refusal with `rtdb/root-regressed` before any send.
A takeover carries every sealed entry itself and every logged one through its replay, and a park's seal ends at or past every applied record, so neither meets the refusal while the log keeps what it acknowledged.
A refused takeover fails to open and withdraws its writer. Only disposal removes a register.
A park and a restore register their root after their seal, so each first asks `CollectionRecords::admit_park` and carries the `ParkAdmission` it returns to `park_checkpoint`.
A park asks before it fences its segment: a refusal leaves the head Hot, the log in place and the writer admitting again.
A restore asks before it drops the parked segment or takes its claim: a refusal leaves the parked head and its segment as they were.
A resumed restore asks again before it commits its record, and a refusal there gives the claim back.
The admission names the writer epoch that asked, and a park compares it before its seal, so the next writer of the database cannot use it.
It is one read of the register, so it can go stale when a writer of a later epoch covers a later cut.
`RootRegister::edited` decides again on the register it changes and then refuses the edit.
`CollectionRecords::store_parked` writes the root object under the writer's own claim and returns the `ParkedObject` that `park_checkpoint` also takes, so an entry never precedes its object and a collection cannot take the object in between.
A caller names its writer epoch with `rtdb_log::AppendAuthority`, which other crates obtain only from an observed head or from the head a seal replaces.
A fenced writer still holds the lower epoch it installed, so the register compares the epoch on every pass.
`WriterRoots` carries the history, newest root, proposed upload and required positions of one opened writer, so an edit cannot combine two openings.
Collection and disposal refuse `rtdb.erasure/owner-reference` when a stored entry remains in the retired owner-reference directory.
Collection checks the observed head against its log and takes the target database from that same log.
An ordinary retirement can be recorded before the writer registers a pending root and before it appends the publication.
An older owner root stalls the record.
For example, a failed rewrite at position 7 can leave another catalog at 7 that still names the input.
Collection checks even equal and newer owner catalogs before retiring the input, including catalog-owned index sections.
An unreadable catalog interrupts settlement.
While fork staging has writers the collector reports pending work.
The node samples keeper time before closing expired admission and reserves one of at most 64 handles per visit before the five-second provider wait.
Only the identified reread after a visit determines whether to defer physical work or conditionally delete a finished attempt.
An unreadable row leaves the invitation pending and a replacement write defeats stale deletion.
A continuously owed handle reaches selection within 64 successful reservations under closed admission.
Settlement additionally needs a returning, conclusive visit and a landed update, and visible completion needs a returning reread and deletion settlement.
The child announces Writing before checking final retirement, disposal tombstones and permanent readiness, in that order.
The disposer reads its fence before listing attempts, then samples lineage, generations and owned inventory after that scan.
This order catches an upload that finished during pagination and left a claim or object to sweep.
The parent writer releasing a fork pin also requires readiness before removing the child's tombstone.
Deleting a routing disposition cannot reopen storage.
Each negative scan needs all pages of that child's domain register prefix and fresh reads of their entries.
The listing must include continuously present keys despite concurrent deletion or insertion of other keys.
Pages request 128 entries, with a retained set of continuation tokens for cycle refusal.
The total work depends on all returned attempts, including finished rows awaiting cleanup.
The due worker settles one operation independently of the scan, with at most 64 slots per attempt and a five-second provider wait per reservation.
Closed-attempt diagnostics carry the full register key with every upload, as does each provider receipt.
The key fixes domain, child and attempt while the slot fixes operation, native allocation generation, authority, target and bytes.
A retimed invitation or a sibling's payment can change the queue generation or register revision without creating a new upload.
A successful provider call alone leaves its slot owed until conditional removal lands.
A lost removal reply requires observing the current register again.
Only the full writer scan covers attempts still able to acquire more slots.
An interrupted scan discards its cursor, and an oversized attempt page fails the observation.
For a stable finite family with D residual slots, a winning exact removal of a still-unpaid slot in every W units of service while debt remains suffices to drain within D times W.
The bound assumes response and durable replacement in the same visit, including contention, renewal and scheduling.
The independent final scan still needs an uninterrupted window covering all pages and a fresh lineage, coverage, root and inventory observation.
Expired time, completed inherited erases and a drained sibling cannot pay another handle.
Collection reads the positioned publication fold through its checkpoint before following lineage pins and birth references.
The same cut supplies the physical walk for erase planning, image review and deletion, and its covered subset supplies replay coverage and the loss successor witness.
A pending upload keeps its claim until a covered catalog or independent admitted reader takes custody, or orphan collection removes the upload.
A physical certification can prove a generation range without proving publication.

`RootHistory::projection` seeks in a vector ordered by physical cut.
The certified checkpoint keeps the last publication and the newest visible winner plus the bases computed by `WriterRoots::opened` from both floors and the surviving predecessor ends.
A sparse selection seeks each required earlier position, excluding controls beyond the frozen cut.
Dense requests use the full filter.
For H winners, P publications, K requested cuts and S skipped later controls, sparse selection takes O(log(P+1) + (K+1) log(H+1) + S) work.
An old cut can skip the entire history.
An out-of-order insertion or trimming a vector can move H winners.
A replacement decodes the retained checkpoint and folds the suffix, or needs a complete earlier valid opening if the basis is unavailable.
A lost reply alone cannot select that opening.
Only positions still required at every clean survive arbitrary prefix drops.
Changing the physical position changes the publication even with identical catalog bytes.
Hot register projection repeats first-winner selection after adding eligible installed observations.
The register still needs a complete read and tagged comparison, and protecting many pending roots can take quadratic work.

A root upload writes its writer claim, admits the physical key and charges its strict create before dispatch.
The claim carries the epoch or lease until a covered observation takes custody or orphan collection can close the name.
An interrupted dispatch can leave a positive send count indefinitely, even when a later create finds equal bytes.
A lost publication comparison leaves the object discoverable under its admission and claim.
The registered catalog and any installed seal select recovery independently of publisher order.
Collection and the durable loss point require that seal's root digest even when a later publisher certified the same catalog.
Recovery shipping copies dependencies before rechecking the register and sending the selected descriptor.
A concurrent change after that read still races the transfer admission on the physical key.

RootInventory reads the permanent admission directory and the descriptor directory, then freshly opens their outstanding names once each.
The position reader uses the same two directories restricted to one cut and probes additional names before returning them.
Before head lookup, `collect_db` lists the permanent root admissions and pays for each closed name, sixteen at once, without creating a row.
An admission is never deleted, so a pass reads only the names that the listing does not show as settled.
A settled register is shorter than every other state (`Admission::settled_length`), and no edit leaves that state, so the listed size is enough and no mark is stored.
A name that was opened late, or closed by a pass that stopped, has another size at any place of the order, and the next pass reads it.
The listing itself still walks every name, one request for each 1,000.
This costs one additional directory traversal and one tagged read per historical root name, with linear temporary name storage.
Only an irreversible unpaid close can resume even when the head, root register or descriptor has gone.
A listed miss with an open row refuses inventory. An unlisted open reservation with no body remains pending.
A stale descriptor listing after settlement contributes neither a recovery body nor new work.
An interrupted erase can still surface through the descriptor listing after the first traversal.
Only a closed unpaid row authorizes resuming deletion with its original recovery target.
ObjectRetirement::resume_if_owed takes the recovery destination and payment tag from the selecting read itself.
A concurrent payment can still make that attempt redundant, so providers must tolerate the repeated erase and the stale tag must lose.
The scan skips open and settled rows without certifying absence.
Direct retirement still checks fresh absence on settled replay.
A returned failure does not stop independent missing names from settling.
The pass reports the first error before ranking any further roots.
A stalled call or interruption can still prevent a complete traversal.
An unresolved name delays history certification.
Losing bodies retain ordinary claim, pin, fork, lease, restore and revision protections.
Their discovery needs a completed pass over at least one source containing the name, and safe removal still requires complete protection reads.
If both sources hide the same key, that observer cannot distinguish an abandoned upload from no upload.
A repeatedly failing scan, a permanent send debt or a continuously held reader gives no cleanup deadline.
For A historical admission rows and N distinct listed or outstanding names in scope, a pass reads A rows and uses O(A + N log(N+1)) work plus object bytes and provider pagination.
It retains O(A + N) transient names including listing buffers, plus decoded images.
The permanent fence remains one row per physical name after settlement.
Only the final tagged replacement forgets the bucket, after its permanent tombstone, primary erase and fresh absence.
A retry observing that fence evicts local cached bytes and needs fresh absence to acknowledge, even if discovery saw an unpaid name.
A contradictory body stays untouched.
A concurrent attempt already carrying the old tag still needs idempotent providers and cannot overwrite the fence.
A lost replacement reply requires rereading the row.

Consider the erase closure `data/d/erase-ledger/a/0000000000000001` at issuer a, position 1 in domain d, shipped to `history`.
`RecoveryArchive` delegates to `RecoveryHistory::retire` on a never-versioned bucket.
Each of at most 16 rounds needs an empty payload read or a confirmed conditional empty write to finish.
Missing keys require a conditional create, and an ambiguous last write leaves the name owed until another call.
A late fork acquiring the same name changes its admission revision or encounters the closed fence.
Claims and registered reach must still cover every earlier acquisition.
The transfer registration survives lost publication and a replacement mount cannot pay it.
Settlement discharges only this physical name in this storage root.
Bijection’s `generation_purge` still needs the issuer, erase position and signed member settlement.
Its Copy ledger retains separate incarnation and disclosure obligations under the kernel erasure contract (RG-123 through RG-125, RG-673 and RG-951).
Logkeeper independently preserves detached readers before filename reuse (AdvanceSnapshot.preserve_readers).
WalCheckpoint.publish rereads the manifest and checks the named successor against the pinned file and predecessor seal before unlinking.
A repaired branch with the same numeric cut supplies neither identity nor authority over this object.
Each inventory requires independent evidence.

A retirement delta can be recorded before publication or disappear before coverage, so collection starts from writer claims and tests membership in the covered catalogs.
Claim transfer names the stored unit on its sealing ring before releasing the claim.
Retirement reads remaining claims before names to observe either side of that transfer.
Ordinary retirement stores puncture seals in the candidate revision before deletion.
Republishing that identity joins the new inputs without erasing the retry evidence.
A stale collector cannot acknowledge a changed revision because completion uses the observed object tag.

A parked segment, or an older segment that a later one replaced, can lose every keeper.
For a nonempty segment, `SegmentDescriptions` reads the whole genesis from the archive pack at its base.
An empty roll has no pack. The scoped head register retains its genesis in `installed-keepers` under the exact segment id, so consecutive rolls at one position remain distinguishable.
The journal records the duty to release keeper bytes before deletion. It keeps the empty genesis available across uncertain outcomes until key retirement is confirmed.
This needs the proof that no keeper stores the segment (`DatabaseLog::probe_stored_nowhere`): each keeper signs that it stores nothing of it, or an operator recorded its store with `rtdb destroyed-keeper-store`. A keeper that is only silent keeps the segment, its key and every later segment.
During a pass, RTDB shares complete `UnheldSegment` proofs across checkpoint confirmation, drop admission, key deletion and pre-barrier retirement.
Logkeeper asks for the missing segment by id and range, checks its place in the chain, and rechecks admission at deletion.
For example, retiring S1 under S3 can require the archived genesis of S2 even when S1 itself is readable.
The pass keeps neither failed lookups nor key observations in the proof cache.
A missing pack or an incomplete set of statements leaves the original keeper refusal in force.
A failed archive or operator-record read reports its own error. The journal retries temporary outages and surfaces access denials and damaged evidence.
The drop destroys the segment's own key. The keys of its records stay in their keyrings, because a puncture needs the ciphertext that only the keepers held.
No erase relies on those keys, because each stored copy of a record's ciphertext is either sealed under the segment's key too or loses its record key here:

| Copy | Why it does not open after the drop |
| --- | --- |
| a keeper that returns, and a chunk in the recovery history (`SegmentShipper`) | the bytes are the ones that the keepers hold, sealed under the segment's key |
| an archive pack | it keeps the opening and the commitments of a record and no ciphertext (`SealedFrame`) |
| the birth root of a filtered fork, which keeps the selection sealed under the key of the birth record | the drop destroys that key with the copy in the birth root (`puncture_staged_filter`) |
| the birth root of a loss successor | it keeps no selection (`ForkRoot::after_loss`) |

The segments of an ended database are retired without a puncture of any record. The selection in its own birth root then still opens, so the review of an erase destroys its key before it settles the frames (`Collector::selection_held`).

The pack stays until that drop is settled, however far the restorable floor has moved: `Archive::evidence_bound` stops at the first pack of a segment in `CollectionRecords::segments_owed_a_drop`. Those are the segments that a head installed or names, and the unsettled rows of the drop journal.
A segment that still keeps its pack a day after no retry can need it raises `rtdb_erasure_segment_undropped_total`, and each pass names it again until the drop is settled. The segment that a writer appends to is left out.

The log can lose its tail while its head still names a writer, long before somebody declares the loss. Until then an upload whose lease or writer epoch ended can be the only copy of commits that a legal hold covers. So orphan collection frees it only under a published root that covers everything it can hold (`unrooted_uploads`, `upload_covered_step`). A quorum of keepers that still answers is no such evidence, because it can be lost before the deletion. Any one of these is enough:

- the claim names a version, and the root covers that version on the version line that the database was born with;
- the object is a root, and the position in its name is not above the newest root;
- the claim names no version, and the root's image carries a keeper time at or past the end of the lease, so a record at or below the root was made after the content was taken;
- the writer epoch is below the one that the head records, and the root reaches the end of the predecessor of the segment that the head names. A parked head covers its own epoch too. A later epoch alone proves nothing: a successor first publishes the cut that the former writer left, which can lie below that writer's last records.

An upload without a lease holds no row and keeps the former rule. Where the root or the head cannot be read, the upload stays and the rest of the pass goes on.

| The database | What ends the wait |
| --- | --- |
| is written to | the next flush, which publishes a root |
| is parked or suspended | the root that it parked on, which covers its log, or the first root after it opens again |
| lost its writer | the next opening, which replays the log and publishes a root |
| is dropped, or its loss is declared | its end, which releases every claim. After a loss the decision about legal holds comes first |
| is never opened again, and no erase is owed | nothing. The file stays and is told |
| is never opened again, and an erase is owed | the erase itself. Its follow-up for this member (`DestroyFrames`) opens the database and parks it again, which publishes a root over its whole log. It starts within 13 hours after the erase, or at the latest 8 days before the legal deadline where the database is in another pool. A suspended database is opened for the erase alone and stays suspended |

A log that cannot be opened is told from 7 days before the deadline (`rtdb_erasure_images_held_late_total`), and an operator declares the loss.

A day after the lease ended, each pass that still meets such an upload counts in `rtdb_erasure_upload_unrooted_total` and names the database and one file. It asks for another pass a day later.

A pass finds the other databases of a family by the records of each birth. The lineage register of the child is the last word. The reference under the owner of the birth catalog and the entry in the parent's list of children only lead to the child, and one of them is enough. The pass reads both lists to their end before it judges anything, and a page or a register that cannot be read stops it. A child whose register is gone is asked about every file, and a pass over that child itself fails with `rtdb/lineage-register-lost`, because nobody can tell whose files it shares. Each lost record counts in `rtdb_erasure_birth_record_lost_total`. After two losses for one birth a file can go that a database still reads. The head of the crate `rtdb-lineage` lists those pairs.

An object that a pass has to delete can be damaged, or gone without a removal. Its header names the keyring entry to puncture, and that keyring names its replacements, so neither can be done for it. The pass sets the object aside with everything that leads to it, does its other work, keeps the record or the claim open, and raises `rtdb_erasure_object_unsettled_total`. A damaged file that a live root reaches still stops every deletion that depends on the walk, because its replacements are live and nothing else names them.

A pending leaf retry keeps the original ordinary and final records while it settles independent work.
The review intersects up to 8,192 requested keys with one birth index walk and sends the remainder through one historical walk, including erasure successors.
Each hit moves a name out of the requested set, so early termination requires all requested names to have witnesses.
A stream error aborts the review.
A walk over successors is `Whole` or `Gapped` (`rtdb_blob::Walked`). It is gapped when an object is gone or cannot be opened, because only the keyring of an original names its replacement.
What a gapped walk names counts as present, and what it does not name is unknown. A current root with a gap refuses. A birth with a gap may share every object, so the reach asks the neighbour, and it certifies no object as covered.
A retirement record stays open over a gap. The pass closes neither the object that is gone nor an original that leads to it, unless the permanent record of its removal or the claim of an upload that never arrived accounts for it.
A final retirement stores no seals. It deletes each replacement before its original and keeps the original while a replacement waits, so a crash between the two loses no name.
The projected evidence is local to the batch and never enters a subsequent reach decision.
For K kept names each stream starts at most ceil(K/8192) times, with logarithmic lookup in the batch.
The inventory, expanded successors and both record observations still cost linear space in their sizes.
A fresh local miss after a lost erase reply can coexist with an unpaid recovery target.
Only settled permanent admission discharges such a miss.
A family without permanent admission has only the local observation and no corresponding regional payment.
A pending retry rereads the records, exact incoming edge, disposal, holds, registry and generation coverage before proceeding.
A changed record, including progress by this attempt, can require one more pass.
These reads do not constitute a lock or fence a later arrival.
The subsequent sweep still takes fresh admission probes and uses the tagged retirement protocol.
Cancellation discards the batch, while landed reservations, captured seals and paid names survive independently.
A nonreturning read, incomplete enumeration or continued admission churn precludes a completion bound.
Ordinary and final retirement visit sealed successors before their recorded objects.
An overlapping addition keeps the object's custody with the acquiring publication and excludes it from both deletion and puncture by that record.
The parked audit counts physical bytes under the union of upload claims and ordinary retirement keys after excluding same-record additions.
Each distinct key gets one fresh size probe, with absence counting zero.
Above 256 keys it skips the probes, and overload, unreadable sizes or overflow leave the metric unknown.
This observation spans reads and excludes unlisted successors, replica copies and lease-held caches.
It establishes neither reclaimable space nor custody destruction.
A collection due that finds outstanding retirement records stays armed for another pass.
A registered Live key can also require a writer pass after a crash between registration and deletion.
The node restores the invitation from the lease directory as described in [control-plane.md](control-plane.md).
Maintenance flushes under current tenure even without a new transaction.
With no rolled tail, pending identities still lead to a seated pass that can use a verified parked predecessor whose exact sealed object the root register selects.
An incompatible sweep scope loses its saved offset.
One decision, `CollectionRecords::trim_basis`, admits every writer puncture, segment drop and residual key sweep, parks and resumed drops included.
Its result is the only value those steps accept.
It requires the root register to select the checkpoint, by published catalog or by a park's exact seal, and its object to open as this database's root.
Then `DatabaseLog::name_checkpoint` asks Logkeeper to verify the evidence and the stored root and to find the cut on the chain of the public head.
The `TrimBasis` holds the `NamedCheckpoint` that this returns, so one value carries both decisions into every puncture, drop and key sweep.
A drop and its punctures also need the archive's account of the whole segment (`KeptRecords`), as [the table](#what-a-deletion-on-a-live-database-must-leave) says.
Lean `System.PublishedPoint` carries the register's decision into the log's execution: when the key of an installed segment goes, a covered root that was never released still answers for every record the segment had acknowledged.
It lives in the log crate, whose `puncture_frame`, `drop_covered_segment` and `authorize_pre_barrier_retirement` take it and refuse a segment or position it does not cover.
`puncture_frame` turns the covered position into a `ReleasedRecord`, which `RecordProtection::puncture` takes by value.
Only `ReleasedRecord::of` makes one, it is not `Clone`, and no other crate can call that function, so the compiler keeps every other caller from a record's key.
A crate boundary keeps both to the ledger: `held` is a function of `rtdb-log-release`, which only the log and the ledger may depend on, and `DatabaseLog::confirm_trim` takes the `TrimCut` that it makes.
After a crash, a segment between the head and the checkpoint can be gone, and the head then cannot name the checkpoint again.
Its records stay, and the writer owes one new root (`WriterCore::unnamed_root`), which lies in the head's own segment and so is always nameable.
A parked probe that meets this, or whose root a newer one replaced, reports the segment undropped, and the segment goes under the newer root.
A successor does the same when it opens over a deferred parked segment whose seal the register no longer selects: it records the outstanding drop and serves.
Nothing above that root's cut goes, so a replacement writer always finds what it recovers from.
The residual key sweep stops at the lower of the log's drop limit and that cut (`TrimBasis::limit`).
A drop can land after later writers have replaced the entry it was decided on, since every edit keeps a covered root at or beyond that cut.
Absent a covering checkpoint, eligible listing, purged barrier, fresh ownership or collection reporter, the live key remains held.
A delayed primary landing instead permits regional follow and independent confirmation by name.
An explicit raise keeps its collection due through a park and through suspension.
When the due still owes a pruning publication or a covered log drop, it takes an erasure-purpose writer hold and dispatches the complete-table rewrites.
The timer returns an idle writer it woke to its parked state and continues waiting for storage and lease settlement.
The collection catalog records each attempted log drop by database, segment identity and fenced extent.
Pending survives restart as exact retry bookkeeping, and settlement includes a witnessed deadline for segment key leases.
Logkeeper accepts only `K_S` envelope v5, which authenticates the wrapping pool and its key generation together with the database, segment and expected head version.
Listing keys is database-wide within the storage domain, and reading a listed key requires its recorded pool's KEK.
Coverage follows a recorded move to a checkpoint of the same database and domain, and an unreadable successor prevents collection.
Orphan collection retains the parked predecessor's key, and a Hot split retains the parent while any successor still needs it.
Logkeeper's drop call admits the fenced segment under verified coverage and sends its live key deletion.
A retry asks Logkeeper to drop the exact segment again under a trim basis decided for that attempt, so it never waits for the root it was first sent under.
Without a basis that covers the segment or after a definite refusal, RTDB can only reconcile an existing key tombstone.
The host uses `KeyHome::follow_retirement` on the original `db/<db>/seg/<segment>` object.
Only the authoritative terminal envelope can drive a conditional secondary copy.
A new split refusal leaves the earlier regional settlement intact.
Residual recovery attempts at most 16 follows per call and retains each pending identity until a fresh two-region answer and a witnessed lease deadline are recorded together.
If the process crashes after copying, even an empty listing cannot remove that identity.
The pending UUID array carries queue order across restarts without a second cursor or a per-key counter.
The same 17 debts before and after 16 failed calls need different next choices, which sorting by UUID loses.
Registration appends once, duplicate registration keeps position and settlement filters in place.
Poll each eligible follow inline before spending its slot.
Probe the bounded row concurrently on the caller's task, with one operation per name and at most 16 follows.
Dispatch follows from the contiguous scanned prefix in row order.
On the sixteenth first poll with a remaining suffix, rotate the scanned prefix behind the current suffix after subtracting names already published by this pass.
If the first follow hangs, a restart after that write can reach name 17 while a restart before it can repeat the same prefix.
The ledger gives each observation, follow with readback and residual keeper handover its own 30-second wait on the log's monotonic clock.
The same budget applies to a journal follow or direct tombstone confirmation.
A failed residual pass still gives the journal its independent reconciliation window, preserving the first permanent error across both passes.
At equality a ready reply wins.
Expiry reports `Unreachable` and retains the hold, since a copy or handover may already have landed.
A timed-out probe completes its slot in the prefix and spends no follow capacity.
A timed-out follow already spent its slot, so a full window can rotate past it.
This bounds waits for cooperative futures when the clock and caller advance.
Exhausted I/O capacity, an unavailable row store or cancellation before rotation can still prevent the write.
Each confirmed name proceeds independently through keeper handover, including names beyond a stalled probe.
Drain ready answers in batches until all names finish or the caller cancels.
The row decoder rejects duplicates and oversize inputs, and a probe contributes either its own tombstone or a follow result, never both.
Each nonempty chunk requests a fresh upper bound and publishes its own tagged merge before waiting again.
Thus a stalled first follow can leave 1 pending while 18 already has a deadline, even if cancellation prevents the caller from seeing success.
A missing rotation reply or an unavailable clock can still prevent that merge.
At most 64 batches plus one rotation each use at most eight comparison attempts.
Save the first permanent refusal in preference to a transient outage and report it after processing siblings.
A failed deadline or publication stops the pass with all earlier writes intact.
No extra durable cursor, completion bit or scheduler task is needed.
Each CAS retry compares that entire prefix again, so a delayed pass cannot apply its offset to a different queue.
A matching prefix after a complete circuit still represents those same calls by immutable identity.
Concurrent arrivals join the tail and rotation never resurrects a removed name.
A crash before rotation can repeat service indefinitely, even after a copy lands.
A landed rotation survives a lost reply and leaves every debt due until independent confirmation and deadline publication.

Split the current pending array around the target at each successful replacement.
A stale or inaccessible observation can carry the target in a rotated prefix without a new call.
In that case only the untouched suffix moves ahead of it.
Charge that length each time, including a delayed matching rotation that lands after healing.
Tail insertions and repeated registrations add zero, and settlement can only shorten the prefix.
Thus remaining predecessors plus 16 per landed bypass cannot exceed initial predecessors plus those charges.
No rank or counter needs storage beyond the ordered row.

Count from fresh scans after earlier observations of the target have drained.
Assume the target stays registered, every probe of it returns Unsettled, earlier probes return, and the configured host port yields control at each first poll.
Every committed rotation that bypasses it moves at least 16 distinct predecessors behind it.
With at most 63 predecessors, at most three such rotations can precede its call on the next serviced scan.
This bound excludes stale duplicates, missed CAS updates and cancellations, and requires continued fresh scans and successful publication when bypassed.
An absent port can consume slots without touching storage.
A conditional write still needs bucket service, a positive regional reread, a keeper witness and a winning settlement CAS.
A later reader needs the persisted maximum deadline and a keeper lower bound reaching it.
A recovery call scans at most 64 names plus up to 16 confirmation rereads and uses at most two eight-try lease updates, one for rotation and one for settlement.
Queue work and space are linear apart from ordered duplicate and confirmation sets, which cost O(n log n) time.
The locator is stable across a pool move and independent of the wrapping key's availability.
Both regions must acknowledge the key tombstone before the pass retires recovery slots or records settlement.
The passive database log consumes that acknowledgement and retires the named segment's recovery slots for the journalled extent before collection records settlement.
Keeper byte removal is best effort.
When the drop's second admission refuses the sole new sender as still needed, RTDB retains the fenced extent as withdrawn.
The same tagged journal row orders the sender, withdrawal, terminal deletion and settlement with the extent.
RTDB deletes a segment key itself only with one evidence value, never with a segment identity alone.
For an ended log that value holds the stored disposal or loss release and the checked final `End` at its position.
For a residual key of a live log it holds the released cut, the verified published checkpoint that covers the cut and the checked live chain, and the key was created before every key on that chain.
Both values rest on the public head register.
A log bound to a restore's private view authorizes no deletion, because that view can be cancelled back to its base version.
A fresh admission can reopen a withdrawn extent while another generation is available.
Competing live sends first record shared authority, which rules out withdrawal.
The checked dropped ending initiates a terminal delete for each local segment its predecessor walk opens or names.
When the walk does not account for the whole ended log, the pass lists every segment key under the database that is not tombstoned in both regions, deletes those keys and lists again.
An empty second listing is recorded at `log-keys-retired/<db>` with the lease deadline read after it, and it settles the log up to its end.
A live log is never deleted by listing.
Only settled segment identities enter the writer's forget callback.
Collection advances through contiguous settled segment extents and stops at the first gap, pending or withdrawn extent, or outstanding lease.
An overlapping settled extent cannot establish collection of a withdrawn extent's copy.
An admitted genesis identifies the first local log position even when a fork's parent publication and the child's birth cut differ.
`WriteView::birth_segment` finds the birth by that position, because a creator that stopped before its first append leaves an empty segment below it.
`Archive::keep` adopts the pack an interrupted attempt stored for the same range when only its batch seals were signed at another commit.
A parked restore adopts its kept receipt by the same rule (`RecordedRestore::witnesses_record_of`).
The bound also requires complete-table pruning, retired-object settlement and durable disposal evidence through the floor.

A failover or re-seating takes the same database over, so one head covers every writer seat.




A clean pass proposes a candidate on the head.
The [release step](../../rust/crates/log/src/restorable_floor/release.rs) requires the candidate to exceed `collected_before` without crossing the committed floor.
It uses a fresh keeper round after checking the journal and rereading the root register.
The first pass starts a wait from that round’s upper bound, covering the slowest allowed key reader and timer precision.
A later clean pass must reach the same position or a higher one, with a new lower bound at least the stored deadline.
Only the stored position advances `collected_before`.
An exact retry clears the claim even when there is no room for a new deadline.
A stronger pass stages a new deadline for the surplus before modifying either field.
Overflow keeps the previous pair intact.
The [joint proof](../../verification/rtdb/dependencies/segment_collection/proof.rs) computes this proposed edit with independent journal and head observations.
Publication still depends on the comparison against the observed head.

The [delivery proof](../../verification/rtdb/dependencies/segment_collection/deliveries.rs) follows one register from creation.
It orders writes by their effect, even when the caller was canceled, crashed or lost the reply.
A duplicate can name any earlier read.
Every successful collection comparison advances the version by one.
Other changes advance it strictly, even when exposing a private restore publishes several versions at once.
Equality of versions recovers the complete earlier state.
In the absence of a provider veto the proof characterizes exactly when a valid comparison changes the register.
A pass that was too weak or too early at its own observation stays ineffective under any delay.
Every nonzero collected position then has two distinct successful comparisons.
The first installed that claim with its exact deadline.
The second read a state after that installation, reached the position again and used a lower bound at least the deadline.
The same second comparison may arm the next claim.
The [register checks](../../rust/crates/log/src/scoped_head/annex_step.rs) enforce preservation of both fields across seals and floor raises.
The proof still requires each change of the pair to come from an authorized collection pass.
Authentic clock and journal inputs, complete enumeration and the provider comparison remain separate obligations.

For collection replay, two prefixes can differ in their initial log position, every writer nonce and the detailed shape of each open head.
The observer sees the head version, terminal status, protected history and whether the last delivery changed the register.
An unusable journal, a zero demand or a negative read index has the same effect as an idle slot.
A remaining pass contributes its source index, requested position, lower time bound and the result of computing its replacement deadline.
A change outside collection contributes its version, terminal status and proposed history fields.
The proof derives equal answers from equal projected inputs up to the observation, independently of both continuations.
This projection applies only to authentic requests to the same register.
Checking the original identity and disclosing the journal require separate evidence.

A loss release records final retirement before collection can proceed.
The first release requires the named successor's registered root, checked ending or admitted disposal.
While that successor remains linked, retirement takes the lost database's roots without installing its tombstone.
A later pass still waits for staging and lineage holds to clear before requesting the deferred tombstone.
Discharging the last provider handle alone cannot authorize series destruction.
A loss whose roots, retirement and lineage have been collected cannot start release again.

## Records without a write identity

A register whose every write carries a `WriteId`, and that is never deleted, does not return to bytes it held (`RTDB.System.Multi.DurableRegister.a_register_never_returns`).
The records below carry none, or are deleted.
For each the question is what a write does that lands late: a replacement over bytes that came back, or a create after the delete.
The answers come from reading the source.

| Record | Can its bytes come back? | What a late write does |
| --- | --- | --- |
| Segment drop journal, `DisposalReady`, seal archive index, head of the erase ledger, fork-fence slot, keeper journal, `LossHolds` | Each write moves a state, a mark or a counter forward while the row exists. | A late replacement finds other bytes and changes nothing. A sealed database rejects new keeper debt and the journal scan removes late creates. |
| Fork list page (`custody.rs`, only its head was read) | Not while it exists: a floor and the children only grow. | The same. |
| `KeySweepCursor`, `SegmentDropCursor` | Yes, a sweep starts over. | A sweep looks again, or looks in another order. |
| Hold lease under one `seq` | Yes, after two recoveries. | It lowers `sent_through`, but only below frames that were gated under the same fence, so no frame escapes the fence. |
| Flags of unread relatives and owed erases | Yes, by a pass that writes its own statement again. | The next pass writes its statement again. |
| `Retirement` | Yes, a root can be published again after its record was collected. | It adds candidates, and each is decided again by reachability. A publisher checks every object it adds after the join, so nothing rests on the absence of the record. |
| Child, loss, disposing and birth-root entries, late birth record, staged payload custody, keeper release index | Yes, by a create after the delete. | A later pass finds the entry and removes it. The keeper journal or permanent seal settles a stale index. A create attempt that comes after the disposal removes its own birth record. |
| Hold lease of a disposed fork | Yes, by a stale writer. | `retire_slot` removes it, because the id of its stream is spent. |
| Segment journal, `LogKeysRetired`, cursors and tombstone of a settled database | Yes, by a create after the delete. | It stays as litter. The receipt decides, and no pass reads the litter against it. |

Not read for this question: births of root objects by `Passthrough` beyond the rows above, and `custody.rs` beyond the head of its page.

## Exact census and first moments

Each database keeps a versioned `CensusRegister` of at most 64 groups and `BoundedAdd` counters plus an exact ungrouped remainder; writer quarantine is the sole unknown census state.
A group is a table and a place selector (`rtdb_value::place::Selector`): explicit places, or a place family matching place bytes up to the zero separator.
A row counts in the group of its table whose selector admits the place its storage key names; groups of one table are disjoint, and there are no raw key-prefix groups.
Clients declare groups and counters with the shared `rtdb_value::census::CensusRegister`.
The adapter encodes that validated register and the server applies the same validation on receipt.
The register digest binds the canonical typed form under the domain `rtdb/census-register/v2`.
For every exact census quantity `S`, RTDB maintains its first moment `M = sum(delta_S * census_moment) mod 2^128` using the keeper-witnessed `census_moment`, continuous across erase, restore, mask, park, move, and suspend.

`LogicalCensus` answers the totals at a cut and a moment `as_of`, and no batch after the cut is timed below `as_of`, neither by its census moment nor by its commit time.
For an awake database the order of the log proves it: `RecordOrder::check` refuses a record whose census moment lies below its predecessor's, in the writer and in every replay.
A restore marker, a register edit and an inherited erase are held to the same order.
The census reads a copy of the database at the durable end of its log, and `as_of` is the moment of the last batch in it.
A busy writer pays nothing for it: the node that answers replays the records since the newest root, and the writer neither waits nor holds a commit back.
A quiet database is asked for one Beacon, and only where the caller names a moment (`final_at_micros`) that its last batch does not reach.
The Beacon is ordered with nothing in flight, and `DbHead::census_floor` starts every later grant at its time.
If no writer can be reached, or if it wrote less than a second ago, the answer is `NotFinal` without totals, and the caller asks again.
For a parked or suspended database `as_of` is the keeper time of the read.
Nothing in its log carries that time, so the census writes it as a durable fence that the next writer reads.
The census first makes the fence durable and then looks at the head again, and it answers only if the head is still parked at the same version.
The next writer first moves the head and then reads the fence, once for its whole tenure, so it finds the fence of every census that answered (`RTDB.Read.CensusFence`).
A batch in a log whose commit time lies before its census moment would break the promise. Every replay looks for one and logs an incident with its position, but does not refuse it.
The retained size of the files is not read at the same cut: a cut of an awake database lies above its newest root, and only a root names files.


## Wrapping generation floors

An owner's fold keeps a durable admission floor per wrapping protection (Bijection R80).
Each update joins by the maximum for that protection, including an exhausted floor after the last representable generation.
A checkpoint records every non-initial floor, and a fork inherits the floor at its birth root even if it reads an older cut of that root.
Restoring rows to an earlier cut and compacting their history preserve this register.
The shared typed judge uses the ordered owner's floor and the exact purges of the selected arm for every unit of a new wrapped put or add.
No writer raises a floor directly: only an exact generation purge raises one.
A floor is never removed. The register holds one entry of about 40 bytes for each protection of which a generation was purged, and stays small: Bijection purges a generation only when an operator orders it for a leaked key, while the erase of a person closes ordinary units and adds no floor.
Each purge also closes its generation as a unit in the family ledger, so `domainStorage.eraseLedgerBytes` refuses further purges by default at 350,000 purges of one unit each at the latest, and earlier where erases also named rows, unless `domainStorage.eraseRetirement` is on. A producer that purged one generation for each erased person would need a rule by which floors end first.
A new wrapped unit also needs the trusted adapter's live generation publication naming its exact generation at the ordered time.
An exact generation purge orders the successor of that generation in the same decision, even if it finds no matching row.
The committed family erase ledger names the largest purged generation by protection digest.
An existing descendant or loss successor uses that ledger at its ordered predecessor, so it cannot admit a lower generation merely because its own root predates the purge.
The transaction stages its floor metadata with its other effects.
A legal-hold put or capture keeps its original image.
Its hold unit, held units and exact generation attachments select the applicable purges, and its image generations do not enter new-wrapping admission.

## Purge exactness across regions

Physical erasure is exact only across every region: the erase job settles every keyring it punctures through the key home (`Keyrings::settle`), which answers only once the recovery region's copy holds the serving region's revision, and records the set it confirmed; the erase status stays pending until it has (spec/erasure.allium, `PunctureReachesEveryRegion`).
The hosted EraseStatus adapter reads the erase ledger at the decoded batch position under the admitted writer scope and carries the original identifier into the purge receipt.
The hosted erase pass reads the issuer's live masking mark before selecting ledger entries.
The pass processes the committed prefix and keeps its due while any listed preparation still awaits publication.
Home's R56 publication book takes the installed scoped grants and the committed masking mark at recovery.
It accepts an outcome from the coordinator's installed end or a durable participant report.
The commit must match the scope home installed, including its plan and inherited origin.
Each committed grant waits for exact version and kept-total evidence from every participant, including empty reports.
Every R28 confirmation names the reporting participant's database at the granted cut.
Home seals those confirmations with the entry for the receipt, so the scoped erase owes no follow-up carry confirmations.

It writes the entry, arms its purge and publishes the entry's keys before raising the mark.
An uncertain grant or an incomplete commit stops the mark, so a later successful transaction's acknowledgement waits even if its own evidence is ready.
A definite refusal or void passes without an entry.
The shared frozen flush image turns each closed-unit match in its live rows into a tombstone and removes that version's signed entries before publishing the segment.
During one erase attempt, retained roots that read the same physical segment with the same overlay share its exact data-page lookup.
Inherited roots share each rewritten page leaf, and each metadata view receives the evidence its own sections and derived objects require.
A section retraction can name an erased version held in an earlier segment, so the data filter never stands in for signed section inspection.

The erase pass reads the newest durable root of the issuer and every family member.
Before its first rewrite each pass records its family window in its rewrite claim: the member and owner databases whose live files may hold one of the erase's units (Bloom filter, then exact unit set), those it found clear, and those with no live root, whose settled disposal it records once judged past its key leases.
The hosted purge receipt (`rtdb_erasure::receipt::settle`, read by the database adapter) settles from those durable records alone: every holding or clear database named by a completed claim attributed to the erase, at its position or at a later one whose erase closes every unit it closes, or disposed; every retired one disposed; and every punctured keyring of those positions shredded in both regions. One rewrite discharges several erases and counts once in each receipt.
The signed `PurgeReceipt.durable_settlement` binds the issuer's erase position for each settled database and the evidence that discharged it.
A rewrite or clear claim is positioned in the issuer's log, while disposal and audited coverage positions are in the member's log.
The receipt also binds the issuer positions whose punctured keyrings settled in both regions.
An attributed staging claim with no discharge makes hosted EraseStatus refuse `erase_staging_held`, so the caller retries status for the same erase.
The physical-removal throttle refuses new writes as `erasure_behind`, so the caller can back off before retrying.
A file that no build of the node can rewrite holds the removal, and at the deadline the throttle, for as long as it is live.
The operator sees the file from its first refusal in `rtdb_rewrite_unaccounted_total`, once a minute, and the incidents `rtdb_erasure_behind_total` and `rtdb_erasure_throttle_total` name it.
Both counters rise when a database falls behind or starts to refuse writes, and once a minute while that lasts.
While no worker takes a job, no file is rewritten, and `rtdb_job_untaken_total` with the kind `compaction` tells of that at once.
The projection that refuses writes assumes the configured `eraseRewriteThroughput`.
A planning node also measures the rate, as the bytes of the files that no longer owe a rewrite over the time in which any did, and warns by `rtdb_erasure_behind_total` when a deadline does not hold at that rate.
A sample needs 64 MiB removed or a whole day, and a restart forgets it.
The remedy is a build that reads the file whole: a restart tries the file at once, and a running node tries it each hour.
No operator command gives up the rows of such a file.
Their ErrorKinds are `ERROR_KIND_BUSY_ERASE_STAGING_HELD` and `ERROR_KIND_BUSY_ERASURE_BEHIND`, with pgwire SQLSTATEs `55000` and `53000` respectively.
A claim also names the databases whose staging still holds one of the erase's units (a staged part carrying one, or a protected payload no staging root of its key group holds whose `collection/staged-payload/…` key custody is not yet retired in both regions); it discharges none of them, and the pass fails retryably until a later pass finds them discarded and retired.
When a rewrite claim finds no matching content and no lost pages, the pass records zero work under the claim.
The pass publishes the counts for a landed swap before auditing or checking recovery-region settlement.
A pass with both a landed swap and a lost page records its counts with `lost` set and leaves its claim unfinished.
Coverage and regional settlement still require their own evidence.
Parent retries can publish a prepared child receipt once the tombstones, final retirement, roots and pending segment obligations are gone.
They retain the marker until they observe that receipt and continue past earlier blocked children.
While the Log line is pending, the receipt names for each database what holds it, from the newest finding of the hourly frame review.
A finding is a report and settles nothing.
The erase pass records the retired log's terminal position once keeper time establishes that the receipt's key lease deadline has elapsed.
The receipt uses durable coverage and does not wake members to apply a local resolution.
A member resolves locally only when it writes or flushes (ordered apply at N = 1, a scoped derived erase once switched).
The erasure register records the receiving log version that reflects each advancing ancestor ledger prefix.
An erase outside the shared fork prefix uses that first reflection for local ordering.
An exact fork inherits the reflections at or below its selected version, and a raised version floor keeps the last reflection below it as the baseline.
The `resolve_family` due kind and the `ResolveFamily` due purpose stay reserved names: an item or report recorded before the cutover still decodes, and is dropped.
Generation-series destruction treats a generation destroyed only in the serving region as still to destroy, and collection treats a keyring retired only in the serving region as destroying until it settles retired.
Collection also settles the puncture revision for a keyring still protecting other objects, including a retry after the primary puncture landed and the recovery follow failed.
For an expired archive or another orphan without a retirement record, this settlement precedes deletion of the object and release of its claim.
The stored header gives a restarted pass the same seal to settle.
An absent keyring satisfies only an unsealed upload claim.
The regional layout itself is the storage record's ([storage.md](storage.md), "Recovery region").

## Whole-log disposal

The final retirement and the disposal tombstone record the checked terminal position before collection.
Empty prefixes before either record still require retirement.
A loss first checks its successor and includes its roots, even if a live edge delays naming the parent.
After a crash with only the retirement durable, the same kernel waits for staging writers, lineage and stored coverage before returning a parent plan without taking the roots again.
Only the tombstoned branch can issue a series grant.
The driver checks all admissions for agreement before projecting the ending, then passes root presence and joint inventory emptiness across the reclaim boundary.
A failed inventory read aborts the decision.
The observer needs no tombstone key or list of names, but `sweep_disposed` rereads the names and keeps progress while a patch still has a reader.
The driver still enumerates unsettled admissions even when a primary prefix is empty.
The sweep lists only `ScopedObjectPath` directories, and refuses a listed key that lies outside its directory.
Every key family names the directories the sweep takes from it, or says why it takes none (`swept_directories`), and a family without an answer does not compile.
Every kind of `collection/` record is declared once in [`collection_kinds!`](../../rust/crates/unit-store/src/collection_kind.rs) with its name and its disposition: swept, deleted by a step with a condition of its own, or kept for a stated reason.
The sweep takes exactly the swept kinds, so a new kind can neither be forgotten by the disposal nor deleted while it is still owed.
A bare string or key does not compile there, so no edit can hand the sweep the directory of a whole family.
The constructor takes a family and a database and writes the database's component itself, so there is no finished path to compare.
The records of a database are named relative to its directory, and `ScopedObjectPath::object` alone joins the two.
The [one-owner law](../../verification/verus/page_reach/owned.rs) proves that no key lies under two different directories of equal length, and that a name joined to one of them lies in no other.
The projection saves retained decision state, with no bound on listing time or retries.
Once no retained object or lineage reference needs the database, the terminal segment and its discoverable fenced predecessors enter the durable segment retirement catalog.
Even without an answer from a predecessor, its checked successor identifies both ends of the predecessor’s range.
The terminal pass presents that range to the tagged decision and retains any previously authenticated link.
It checks all local candidates before deleting their keys.
This requires no preparatory journal listing or copy of the complete extent map.
The [terminal check](../../rust/crates/reclaim-ledger/src/collection/frontier.rs) starts at an admitted local genesis and walks as many links as there are journal rows.
The journal rejects repeated segment identities.
The [coverage proof](../../verification/verus/reclaim_kernel/laws.rs) shows that the resulting order contains each observed row exactly once.
The last link must name the exact segment and position from the ending, including the control record for a declared loss.
An empty lost segment can share the previous position while its key covers frames after that position.
The check takes the maximum settlement deadline across the original journal and refuses any unsettled row.
The [joint lease proof](../../verification/rtdb/dependencies/segment_collection/proof.rs) shows this maximum is attained by a real row.
For every future keeper interval its expiry is equivalent to expiry of every row in the journal.
Only the witnessed lower bound can release the tile, including equality at the deadline.
If every signed point interval is observable, unequal terminal deadlines are distinguishable.
At the earlier deadline one has expired and the other still holds.
This necessity statement depends on the permitted observations, which can be narrower after a particular checkpoint.
A complete regional key sweep at the same end can settle the log independently of the link walk.
A checked empty terminal head or unborn fence supplies the empty case.
A declared loss can release its objects without certifying an unrecorded volatile log tail.
What only that tail can name waits for a decision about legal holds, which RTDB does not know. The record is `collection/loss-holds/<lost database>`, and it opens when the loss is released.
It stays `waiting` while nobody has decided, whatever the reason. Meanwhile the last segment, its key, the staged payload keys and every object that can hold a commit above the start of the successor stay (`LossRemains::keeps`), and the disposal sweeps nothing. Its claims say which: a `LogTail` claim above that position, a `WriterEpoch` claim unless it names a version at or below `end_version`, and every `Rewrite` claim. The files of a flush name the version of its cut. A census and the pages of the staging directory come from the head, also while a cut is open, so they name the head's version, or none while a record past the head is under way (`publications_at_head`). A flush stores its files under its writer's claim alone and claims them for the log after the last one, so a writer that stops in between leaves files that no record and no root names. A root object is judged by the position in its name. An `EraseJob` claim keeps nothing, because a job patches only files that a root reaches. After the decision no claim keeps anything: the orphan collection destroys such a file and releases its claim, or releases the claim alone where another database reads the file. Where the segment before the last one was lost too, it stays as well, because the End then stands above that start (`LossNamed::of`). Older segments of the lost log go, because the successor continues from their end.
A root is stored before it is registered, so a loss can leave one past its end. It blocks no release (`Certified::through_loss` names it as a leftover). While nobody has decided, a root past the start of the successor holds every object of the lost database (`holds_leftover_root`), because it can be the only copy of a lost commit and reads files that no log record claims. After the decision it goes with the rest, and the disposal ends only when no root object is left.
The wait is about the place where the successor starts, which the lost log's own End says, also after the successor is gone.
The End's control record keeps that place in both numbers, its log position and its version, and the version comes from the birth root of the successor (`DatabaseLog::loss_line`). An imported database counts them apart. RTDB compares the position with records of the lost log. The custodian is told the version (`end_version`), and the version at which it read the successor must lie above it. The cut in the record of the lost name can be absent then, and no gate reads it.
When the End's control record cannot say where the successor starts, the loss is not released. Everything stays and no decision is taken. Each pass then counts in `rtdb_erasure_disposal_waits_total` and names the lost database and the error code (`UnreadWait::LossStart`). An outage counts too, because it can give the same code as a damaged record.
The record goes to a decision for exactly this lost database, successor and end. It goes to `nothing_left` when every keeper store of the segment holds nothing or is recorded as destroyed and a pass found no such object. An exact repeat of a decision gets the first answer, and another decision is refused.
A disposal closes the claims of its database with the permanent mark `collection/claims-closed/<database>` (`CollectionRecords::close_claims`). An upload and a staged payload write their claim first and ask for that mark afterwards. So either a list read after the mark has the claim, or the writer is refused with `rtdb.storage/claims-closed` before it stores a byte (Lean `Provider.Fork.an_admitted_claim_is_in_every_later_list`). The mark is never deleted.
Everything that stores for a database follows that order, and `WriterKind` (`unit-store/src/publication/ending.rs`) is the closed list. A root object, a unit of the erase ledger and a progress record have no claim. The admission of their name announces them, the sweep lists it, and `store_announced` asks for the mark between that admission and the send. So a birth or a checkpoint that wakes after the disposal is refused as well.
Erase jobs, the erase ledger and the erase progress have a second mark, `collection/erases-closed/<database>`, because relatives need what they store. `sweep_disposed` writes it once nothing is linked to the database, the database is closed to children and nobody reads a patch of it, and lists every name and claim after that (Lean `Provider.Fork.{whatever_is_stored_was_listed,an_erase_that_a_relative_needs_is_not_refused}`). A job that stood still before its first upload and wakes after the sweep gets no claim. Before this it stored a patch under a live key that no pass listed. The claims that were refused under this mark are released with the late writes.
Relatives also write under the name of the issuer: the writer of a fork records in the issuer's ledger which punctures its log shows. A fork beside a declared loss is not linked to the successor and can read a patch of it, and a new fork of that fork writes there too. So the sweep asks for a reader of each patch before it writes the mark (Lean `Provider.Fork.a_relative_that_writes_under_the_name_is_not_refused`). It asks again after the mark, because a reader can take a patch up in between. A writer asks for the mark before it reads the markers of an issuer. Where it stands, the writer logs no puncture of that issuer (`log_punctures`), because the ledger goes with every record that is still owed, and a marker whose key the sweep has punctured does not open.
Not proved: a reader that takes a patch up between the first question and the mark. The Lean theorem assumes that the mark waits for every reader (`waitsFor`), so it does not cover this case. By reading, nothing is lost there. The mark comes only once every erase that a fork beside the loss needs is retired. A retired erase has an archived receipt, so the log of each member that it covers carries its puncture, and no later swap punctures a page for it. The retirement fences forks below the erase, so a later fork has no cut from before it. The masks explain a lost page, and the logged puncture does not. The patch and the ledger stay, because the sweep asks again after the mark and after its probe. A mark that lands between the writer's question and its record leaves at most the one section that was just appended without a record, and the next root passes over the issuer.
A name that was announced before the mark can still receive its bytes after the sweep closed it. For a ledger entry or a progress record these are ids, digests and positions, no row, and no pass deletes them.
A drop, an unborn child and an unsealed fork are closed before their final retirement is recorded. A declared loss is not, because a writer that stood still can hold acknowledged commits of the lost log that exist nowhere else, also those of a held person. While nobody has decided, such a writer still stores its file, and the file stays and is told. The claims close with the first pass after the decision, before it reads them (`closes_claims`, laws LOSS-STEP-7 and 8).
A loss that was closed as `nothing_left` closes them right before its last sweep, and the pass asks again after the mark whether something is left. One limit is accepted there: a writer that sleeps past that sweep is refused although nobody decided, and commits that it had only in memory are lost with its process. To avoid it, an operator would have to decide every such loss, also where nothing is left.
`nothing_left` ends the wait and permits no deletion. A file that comes before the last sweep stays under the same rule as before (`LossRemains::keeps`, law LOSS-STEP-6). Each pass that meets one tells the operator (`tell_late_remains`), and a decision can still be recorded over `nothing_left`.
After a finished disposal no pass looks at the database. An upload that was claimed before the mark can still arrive then, and a refused writer leaves its claim: the file opens nowhere, because its keyring is gone, so both cost storage only.
`read_to_end` counts only where a fence of the lost segment itself chose the end. Otherwise a quorum can have acknowledged later commits before it was lost, and nobody can have read them.
After 24 hours without a decision each pass counts in `rtdb_erasure_disposal_waits_total` and names the loss. An erase that the kept segment may contain is listed as not proven complete, and an erase whose frames must be gone near its deadline raises its own alert earlier.
The record holds ids, the end in both numbers, times and at most a digest. It outlives the lost database, so that a repeat is answered. Nothing ends it today, because the birth record of a lost database stays for ever too.
The collector persists the prepared receipt before removing the tombstone so a crash after removal can resume publication.
It creates the permanent disposal receipt only after the tombstone, root objects, root register and final retirement are gone.
The root register goes, and a log is given up, only with an ending read back from the final retirement or the tombstone.
Records that disagree, or a lost log whose record names another ending, are refused.
With no pending segment, the finisher first raises permanent Ready to the maximum of its prepared deadline and the observed lease entries.
It then seals that exact row by conditional creation or tagged replacement.
An interruption before the seal leaves the row open, and contention requires reconsidering the winning row, including any new segment.
Each of eight seal attempts can spend up to eight Ready attempts before returning Busy.
After the seal a fresh Ready read supplies one unbounded deadline even if the journals have disappeared and publication lost its reply.
A missing Ready behind a seal is an error.
For Ready at 200 and a final lease through 300, a sweep at 250 leaves the hold through 300.
The seal contains no scopes, queue or deadline.
Deleting it would admit an outstanding create sent against absence, even with an immutable receipt at another key.
Route name reuse advances the name generation, but the lease key is addressed by database UUID alone.
Neither birth checks nor the predecessor tile cancel an issued object write.
Recycling that UUID would also alias the old receipt.
Both child release paths require the child's settled receipt.
A parent's Gone only ends that database's disposal work.
For an earlier erase, the recorded scope and prior claims independently name departed members in the claim window.
Each needs its own settled receipt and witnessed expiry, which later family intake cannot reconstruct from current membership alone.
The store must preserve tags and the sealed name, and producers must register obligations before destructive work and stop on refusal.
Disposal progress requires this receipt and a keeper witness past its lease deadline.

A typed erase with a source-place hold derives each held copy's placement from the erased version in the selected history, including when reapplying an erase to a restored cut.
An embedded erase with a hold seeks the selected units across the retained cuts of its fork family while it owns the family erase lock.
The issuer keeps one copy per source version in `sys.held` by the decision that closes the units for the family. Copies that its record does not carry lie in records before it ([erasure.md](erasure.md#copies-that-one-record-does-not-carry)).
Each retained cut contributes the visibility rule of its source table.
Native puts can carry up to 64 generation attachments alongside up to 64 ordinary units.
Each wrapping protection contributes at most one exact generation.
The attachment encodes a fixed tag, the caller's 32-byte protection identity and one big-endian generation.
A reseal replaces the whole row with the current wrapping generations.
Closing a generation through family erasure selects every version wrapped under that exact generation, even when other protections also wrap it.
Fork and restore preserve the original bytes and the inherited closure.
The erase writes each selected source version's canonical image to sys.held before masking the source, and one decision makes the copies final and masks the source.
A held copy stores its hold unit, the unit of its record, the held unit of each ordinary unit of its source and that version's exact generations that the decision leaves open.
It can carry up to 64 held units beside these two and its generations.
The unit of the record (`held_source`) is a digest of the source id. Its posting stands and goes with the copy, so one seek finds the copies of a record at every place and under every hold (`RTDB.Erase.HeldSource`). No erase may name it.
Whoever puts a copy takes its units from `rtdb_typed::erase::held_attachments`.
An erase that names a unit and its held unit takes the copies from every hold and lets no later erase make one. An erase that names the unit alone leaves them.
EraseStatus tells how many versions each hold lost to the erase: versions closed under a hold without a copy, and standing copies ended.
A kind that is missing in `counted` was not counted, and `omitted` above zero means that a bound cut the list.
The log record of the erase, its ledger entry and its stored receipt carry the counts, and the number of copies that the erase made. The commit's answer and the embedded surface do not.
A hold's id in this list is for the service that erases. Never pass it to the caller of the commit or to an app.
The canonical image retains every original unit.
The judge, unit index, read masks and physical purge select held copies by their stored attachments.
The ordered judge validates those attachments on every put, including puts emitted by adds in either a mutation or a condition.
Erasing the hold unit removes all its copies, and closing an attached generation removes any existing copy that still carries it.
Flush and compaction publish hold and generation filter evidence.
Older evidence keeps a held file eligible for purge.
R53 patches the actual matching versions in each retained file view, including views inherited across fork and restore.
A clear claim checks those same retained roots for negative unit evidence.
A completed audit records a digest of the committed mask.
The hosted receipt authenticates that digest together with member discharges, audited surfaces and recovery key posture.
Coverage from an earlier selector cannot certify a mask until a new audit passes.

The family purge retires held answer dependency records for the issuer, its members and their owner databases before it records settlement.
The purge retires recognized answers issued under the obsolete held-image attachment premise.
The name of a held answer is an HMAC of the digest of its body under the object-name key of its lineage, under its database and its cut ([`AnswerHome::key`](../../rust/crates/unit-store/src/ephemeral.rs)), so a listing of the bucket confirms no guess of an answer.
Its body is sealed under a key that the same lineage key gives, bound to the name (`AnswerHome::seal`), because it names units by plain digest and spells places.
The seal is deterministic, since a second reader at one cut compares what it finds with what it would store.
A body from before the seal lies under another name and is never opened: its handle is refused as `InvalidReadWitness`, as one past the floor is, and the next purge or the floor retires it.
An answer and its name go when an erase that reaches the answer purges it, at the first collection after a restore, an explicit raise or the history window passed its cut, or with the database.
A pass at the floor lists the answers in the order of their cuts and stops at the first one that the floor leaves.
The writer raises its own floor (`AnswerFloor`) before the stored one. It then refuses a guard with an answer below it, also one that a request opened before, so no send commits with an answer that a repeat no longer finds.
A new writer may accept what its predecessor refused, if that one stopped before it stored the floor: the refusal is on no record, and the answer still stands.
The window ends an answer only at a cut that the head refuses to every read and guard (`WriterCore::end_passed_answers`), so the end changes no decision. A repeat of a recorded request is answered from its receipt, which names no answer. A request without a receipt is refused as `InvalidReadWitness` and applies nothing.
The window is measured on the time of the data. A database that is parked or gets no new root keeps the answers of its last window, as it keeps that history.
Recognized evidence that fails decoding or violates its declared current premise aborts the purge before settlement.

## Ordered reachability proof preparation

The PC-D15 scenario of the retired `FamilyHead` TLA+ model used the K11 witness journal for verified catalog preparation, atomic root publication, and authorization.
Staging under existing custody does not advance that journal.
One witness advance publishes the new root and its verified inventory references together.
An exact reach addition invalidates an older negative proof even if the added reference has since been released.
The model separates Logkeeper's checked floor from the family grant, and resolves a delayed effect against the condemned incarnation after a fresh allocation.
Production adoption of these transitions waits for the E4 cutover and the joint recovery and producer contracts.

## Cold manifest erasure settlement and lineage accounting

No production code calls the inventory of `rtdb-reclaim::cold_erasure` or its loader in `writer/src/reclaim.rs`: the collector reads the archives itself, as described below.
An erase reaches a cold run where it lies, through the issuer's lineage successors, and never edits its manifest.
Once the erase job's audit settled every erase of a database's ledger after a manifest's settlement, the maintenance job `JobKind::ColdErasure` publishes the manifest's successor settling its runs through the table's latest erase (`spec/erasure.allium` `SettleColdErasure`).
It reads its evidence through `rtdb_maintenance::jobs::ErasureCoverage`, which `rtdb_erasure::ProgressCoverage` serves from the erase progress records, and decides once, in `rtdb_catalog::ColdEraseSettlement::settle`.
A line is proved only where no root of the database owes the erase a job that no audit judged. A file that was only in the log when the pass ran is named first by such a root (`asked_step.rs`, Verus area `cold_line`). The line has the date of the last audit that it rests on, never an earlier one.
Production collection walks the archives of retained roots and birth heads in `erasure/src/passes/collection.rs`.
It compares each loaded manifest with the entire committed summary, visits its data, metadata, patches and auxiliary objects, and follows scoped successors.
An unavailable manifest blocks a decision that needs it.

The erasure executor publishes a replacement before swapping the old keyring.
On partial failure it reads the metadata successors of confirmed and ambiguous swaps to protect all their replacement objects before discarding unrelated uploads.
Each leased swap needs a current witness with enough margin for the send.
The margin limits admission and does not bound completion.
Each rebuild publishes all targets under one nonce before sampling admission, including rings carrying only successors.
The upload expiry is also the immutable KeyHome generation of that attempt.
The keyring slot serializes local edits while every selected base is asked for its own floor and replaced exactly.
A closer can advance the stored floor without taking that slot.
Recovery closes the greatest registered generation of each ring, follows all rings again, then records the keeper upper bound plus the rate-adjusted key lease.
Another registration invalidates the digest even if its deadline and ring repeat.
Collection witnesses expiry before listing the registrations, closes all expired targets and then refreshes family and successor reach.
An intent arriving after that list cannot pass its post-publication admission check.
These rules also cover final retirement and a claim whose position has left the ledger.
Audit follows successive replacements so intermediate ciphertext can be revisited after a fork releases its hold.
A readable replacement cannot certify destruction of its predecessors.
Purge also depends on regional key settlement and expiry of outstanding leases.

### Pending segment attempts

The [retirement journal](../../rust/crates/reclaim-ledger/src/collection.rs) stores one row at `collection/segment-drops/<db>/<segment>`.
The rows stay until the disposal of the database.
Each reader lists them, so a row that is gone is never answered.
A process reads a settled row once: it keeps the bytes under the tag that came with them, and a row that is listed under another tag is read again (`UnitStore::remembered_row`).
A new process remembers nothing and reads every row, sixteen at once.
Each read sees the exact fenced span, its strongest observed ancestry and the current [retirement state](../../rust/crates/reclaim-ledger/src/collection/retirement.rs) together.

| State | Live send | Withdrawal |
| --- | --- | --- |
| Pending | Requires fresh admission and preparation | Unavailable |
| First(g) | A competing send first records Shared | Only a definite Needed refusal from generation g can withdraw |
| Shared | May retry after rechecking coverage and predecessor settlement | Unavailable |
| Withdrawn(g) | Fresh preparation can open generation g + 1 if it fits | Already withdrawn |
| Terminal | Reconciliation only | Unavailable |
| Settled | Returns the recorded result | Unavailable |

A terminal operation used to leave the same evidence as a competing prepared live send.
A restart after recording terminal work and before receiving its acknowledgment distinguishes these cases.
A live retry must still refuse on the terminal branch.
A missing row at the final decision also refuses a retry, even if a previous read saw a prepared sender.
An observation may strengthen the ancestry without modifying sender rights or a settled deadline.
A live sender must supply the entire known extent, including every authenticated link.
Settlement rechecks the span used for recovery retirement against the latest tagged row.
A delayed acknowledgment with weaker ancestry retains the stronger stored link.
A different range, a competing link or a claimed beginning over a known predecessor blocks the edit.
After a lost compare-and-swap the caller reads the row again and recomputes the transition.
A registration that would send must then observe the database lease register open.
A missing row requires a successful conditional creation before the caller can send.
This costs one extra tagged read and at most one create per prospective live send.
Checking before registration would let a concurrent permanent seal and journal sweep intervene.
A delayed request can still recreate a swept row, but it can no longer earn live authority.
An earlier authorized RPC may outlive its caller, and clearing late metadata still depends on the storage protocol.

One uncontended decision takes a tagged read and at most one conditional write.
A scan takes one object read per listed segment, including pending segments.
After a committed disposal the journal occupies one key family to sweep.
The [Verus laws](../../verification/verus/reclaim_kernel/laws.rs) derive the preparation source for every retriable prefix and the first settlement deadline over arbitrary finite edit sequences.
Each accepted edit leaves exactly the complete segment descriptions consistent with both the prior row and the supplied evidence.
For example, a row with an unknown parent and a row naming parent 3 can share the same deadline and span.
A read supplying a different parent succeeds only on the unknown row.
The distinguishing probes are row presence, exact reads with complete segment descriptions, pending work, lease readback, later send decisions and a delayed withdrawal before or after a fresh registration.
The separation result concerns this observation language, in which any complete description and any withdrawal generation can be presented.

The first live admission starts generation zero.
Only a withdrawn sole sender can be replaced by another sole sender.
Every such readmission advances the stored generation, including after a crash.
Shared, Terminal and Settled close the counter permanently.
Consequently no changed row can return to an earlier value within its lifetime.
The storage model projects actual conditional deliveries to one logical history, including changes whose replies were lost to timeouts or cancellation.
A duplicate of a successful journal write cannot apply twice, even if an equal body would reuse its tag.
A fresh comparison carrying a previously consumed withdrawal generation also has no effect.

On a fixed range a sequence of definite refusals can reach every one of the 2^128 generations.
After the last withdrawal another live admission returns StillNeeded, while terminal work remains available.
A withdrawal naming generation g distinguishes its sole sender from every other reachable sole sender.
Any representation supporting this many attempts and those probes needs at least 2^128 distinguishable states on that range.
This counts logical information. It gives no bound on serialized row length or RPC delivery time.

The delivery and lease arguments use the same physical positions.
A journal slot can hold a conditional write or a stutter, and the lease stream can seal the database and sweep its journal.
The proof of `prepared_delivery_before_send` reconstructs the delivered preparation from either a changed registration or an unchanged Shared row.
The initial sender can have lost its reply.
A later registration still has continuous authority back to the original preparation.
The checked witness in `registration_survives_lost_reply_but_not_sweep` also delivers a late creation after cleanup.
Its apparent First state cannot supply a new live permit.
Until the first physical sweep, `settlement_from_delivery` identifies the first installed acknowledgment on the exact range and proves its deadline persists.
This includes the time between the permanent seal and journal cleanup.

The [collector](../../rust/crates/reclaim-ledger/src/collection.rs) lists keys and reads each object separately.
For a certified range, `sampled_range` identifies a matching settlement write on each observed key in range and proves its deadline is still present when the scan ends.
This works for different read times on different keys.
An extent can gain authenticated ancestry between two reads.
In `staggered_reads_cover_a_frame`, the listing sees two keys before either settles.
The first settles, is read and gains a link before the second settles.
Both readings supply evidence although the two observed rows never coexist.
An ensuing sweep removes both.
The result concerns the keys returned by the listing.
Completeness of the inventory, including rivals created concurrently, still requires a provider and caller argument.

The delivery proof assumes well-issued proposals, faithful serialization and comparisons whose matching tags identify the expected decoded bytes.
The asynchronous implementation, lease register, authenticated extents, sender preparation, regional acknowledgments and keeper time still need refinement.

The retirement journal and keeper witness determine the first physical position whose destruction remains unproved.
Only the journal can establish the authenticated beginning.
[Frame review](../../rust/crates/erasure/src/passes/erasure/frames.rs) computes that position once and carries it with a refusal into the held-segment lookup.

The [frontier calculation](../../rust/crates/reclaim-ledger/src/collection/frontier.rs) bounds the linked end by every unsettled copy reaching the first local position, including an empty segment there.
Live deletion needs a settled predecessor, while physical collection also needs the predecessor lease to have expired.
The [predecessor decision](../../rust/crates/reclaim-ledger/src/collection/frontier.rs) requires the exact linked identity and span and rejects any unsettled key at or before the predecessor end.
When the predecessor is empty, the guard also rejects an unsettled row with that exact empty span.
These checks imply every earlier linked row has settled.
The guard records the exact journal position during this scan.
A missing or mismatched position refuses before building the index.
A later nonempty successor can share the empty predecessor's base without blocking it.

The successor index maps each observed parent identity to a position in the immutable journal.
It rejects duplicate identities, competing successors and multiple beginnings.
An extent with neither an authenticated beginning nor a predecessor still contributes its lease bound but cannot supply a link.
The walk checks each position, the predecessor identity, the authenticated beginning and the exact boundary between adjacent extents.
A missing successor or a numeric gap ends the prefix.
A valid gap ends it before computing the successor of the next extent.
A terminal position of `u64::MAX` therefore invalidates an adjacent extension but leaves the preceding prefix intact across a gap.
An invalid proposal, duplicate identity or ambiguous link supplies no coverage beyond the local beginning.
The [coverage proof](../../verification/verus/reclaim_kernel/laws.rs) derives contiguous coverage and maximality of the cut for the observed walk.
The production collection, predecessor and terminal decisions read identity, ancestry, span and settlement from the same borrowed row at each index.
Each certified local frame has a settled covering segment with an expired key lease.
Every competing copy in that range also has an expired settlement, including empty spans and rows outside the linked walk.
The converse holds as well.
For a strict logical advance, the journal admits the candidate exactly when the physical bound lies within the recovered prefix and every local position and competing copy meets these conditions.
Without a beginning, the only admissible bounds are at or below position one.
The [omitted-copy example](../../verification/rtdb/dependencies/segment_collection/proof.rs) reads one settled segment covering positions one and two.
The physical cut at position three is refused just before expiry and admitted at expiry.
Including a pending empty segment at one forces refusal even at expiry.
That last change demonstrates why a provider guarantee or separate argument for completeness is essential.
Every unsettled linked segment already contributes its own base to the global bound, so a separate lease scan of the linked chain cannot change the result.
The [deadline decision](../../rust/crates/log/src/time/deadline.rs) consumes the same keeper code selected by Cargo and Lean.
Its lower and upper observations can cross, and the proof covers all three verdicts.
The proof needs authentic headers, complete enumeration, faithful conversion of segment identities and the two authentic bounds from the keeper round.
Verus checks the index construction, duplicate detection and lookup against the standard library contracts for `BTreeSet` and `BTreeMap`.
When a complete unambiguous chain exists, the walk recovers exactly that order.

The passive collection ledger keeps one scheduling position per overflowing database until journal disposal.
A completed scan orders pending extents by the suffix after that position followed by the wrapped prefix.
Only the smallest 16 cyclic ranks survive selection.
Sorting those by extent before dispatch preserves live predecessor order because the earliest omitted pending row, any earlier withdrawal and any read failure block live authority.
The cursor cannot settle a row or witness a missing predecessor.
With complete stable enumeration, every 16 attempted rows followed by a successful cursor CAS remove 16 predecessors from the remaining round unless the target was selected.
Reinsertion behind the cursor waits for wrap.
Insertions ahead add to the rank and a changed extent has a new rank.
Overlapping scans can duplicate attempts and only the winning advance counts.
Neither an unfinished scan nor a lost CAS counts as a turn.
A persistent listing outage, repeated interruption before CAS or an unpolled worker supplies no bound.
Selection, fresh regional confirmation, journal acknowledgement and the caller observing settlement are separate events.

For residual keys, `recover_segment_leases` probes every pending name even after spending the follow budget.
An idle Logkeeper repair or an earlier timed-out copy can therefore let a different collector confirm a tombstone without another send.
An idle turn requires an activated database, a faithful primary listing and a winning reservation whose batch reaches the first poll.
The idle projection fixes the database, address, raw listing source, reservation history and first polls before choosing any window.
Each winning reservation names its own earlier listing cut, even when concurrent listings finish in a different order.
A restart after every target reservation can consume every opportunity.
A permit alone does not ensure that the collector gets past an earlier stalled read.
Logkeeper owner journal maintenance spends a separate budget from KeyHome retirement.
For a continuously due current or rekeyed stream, count the cohort at entry and subtract other cancellations and actual pops, including stale skips.
A full batch pays 16 pops, a reduced batch one, and interruption pays only the reached slots.
For next-round work count the cohort again at swap because arrivals before that cut can enlarge it without bound.
A live due recheck and handoff preparation still precede journal work.
Neither a pop nor a successful journal sync supplies a KeyHome comparison.
At the first primary retirement, let P be the previous primary revision and S the secondary revision when service begins.
While lag persists, each disjoint interval with a completed follow comparison either installs the tombstone or consumes at least one of the P − S possible live revision advances.
The same absent secondary can face a delayed create from a previously live primary or no such create after direct retirement from absence.
This bound uses the physical slot history, with no persisted retry counter.
A nonreturning provider or repeated replacement before the first poll can consume every interval.
The final matched store comparison publishes even when its reply is lost.
A caller can see that success only through the returned comparison or an independent fresh observation, which cannot identify the original winner.
The successful suffix needs fresh readable samples, a returned keeper upper bound and continued service of the unsealed lease row.
Each stale comparison consumes a distinct intervening change because the next tagged read follows that conflict.
Seven such changes allow a match within eight attempts, while a change during every attempt can exhaust the pass.
This counts store operations, with no bound on elapsed time or the number of interrupted passes.
The matching mutation removes confirmed names and joins the unbounded deadline, including any larger maximum on scope overflow.
A missing response leaves the caller uncertain.
A fresh observer can read that row and then the key pair, subject to seat validity and intervening registration or pruning.
Only a witnessed lower bound reaching the retained deadline pays the wait, and any pending name still blocks `holds_unbounded` clearance.

Live and terminal key sweeps carry incomplete work across the exclusive segment boundary.
A key error leaves a dirty hint and propagates the refusal.
A listing error has no usable boundary.
At wrap, only a new clean scan can supply namespace evidence.
A stale tagged replace or clear loses, even when both scans named the same scope.
A delayed first create can race disposal after its journal sweep and leave at most one inert hint per cursor family per disposed database.
There is no atomic cross-key absence fence.
Neither hint grants authority to reopen the database or delete a key.
