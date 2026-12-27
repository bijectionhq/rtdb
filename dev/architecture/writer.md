# Writer subsystem

Spec: [writer.allium](../../spec/writer.allium) · Lean namespace: `RTDB.Writer` · Crates: `rtdb-writer`, `rtdb-writer-index`, `rtdb-writer-retention`, `rtdb-flush-cut`, `rtdb-dr-export`, `rtdb-tx`, `rtdb-tx-contract`, `rtdb-resolve`.

## Scope and invariants

`rtdb-writer` sequences, applies and publishes database writes under bounded memory and derivation-work capacity.
`rtdb-writer-index` prepares directory edits and allocates their pages while the writer owns append authority and installation of the resulting prefix.
`rtdb-flush-cut` prepares files from frozen tables for flush and fork projection.
`rtdb-writer-retention` projects a floor from a captured prefix and reads parked floors independently.
The active seat compares the current stream, holds, restore links, window and suspension fence against the capture before committing a raise.
Speculation, ordering and publication of the new head remain together because they share the writer's mutable prefix.
`rtdb-tx` owns transaction admission, `decide_kernel`, keeper-witnessed time assignment, retry receipts, and replay; `rtdb-tx-contract` owns the requests, receipts and refusals that they exchange with a caller; `rtdb_database::resolution` declares the resolution port, and `rtdb-resolve` implements it: it evaluates SQL and document writes against the captured read view and returns `Resolution = Accepted { writes } | Refused(Refusal)` so a refused resolution structurally carries no writes.

## Ordered history and its representations

A request may be answered by an existing receipt, refused without ordering or assigned a new decision.
Only the decision consumes a position.
Preparation supplies evidence about a specific snapshot, and the ordering task checks that evidence against intervening decisions before using it.
The writer and log use different coordinates, so comparisons between transaction versions and log positions go through the active stream.
`RecoveredImage.Run.packet_member` follows a verified packet offset through the historical frame decoder and original producer, including all operations at that slot.
The Hot segment identifies the current tenure even after a roll.
The actor separately checks the live allocation before publication.
`ReadPages.inquiry` starts with the protected opening and delivered bytes, whose end may fall short of the target.
An independent historical run identifies the ordered decision and later masks for the proof.
The restarted reader needs neither the old packet nor the old callback.

| Question | Authoritative evidence |
| --- | --- |
| What can a new decision observe? | The committed prefix plus the ordered suffix in `SpeculativeHead`. |
| Which retries must join an unsettled decision? | Membership of the full transaction key, including its receipt namespace, in the deciding set. |
| Which WAL claims await results? | The ordered queue of outstanding appends in `writer/submission.rs`. |
| Which claims survived an uncertain append? | The fenced log prefix examined by `writer/recovery.rs`. |
| Which state can be returned as committed? | The applied prefix after quorum and ordered publication, subject to the read's freshness and erasure checks. |
| Can prepared maintenance replace the current representation? | The writer's validation of the captured root, cut, catalog, authority and erasure evidence in `flush.rs`. |

These are separate questions even when their answers refer to the same transaction.
A claim can be durable before its outcome reaches the writer, and a control frame can advance the log without a new row decision.
The writer derives progress from the queues and folded prefix instead of maintaining parallel counters.

### Typed guard evidence

`PredecessorView::unchanged_changes` follows the change positions recorded by `publish` and retained by `reclaim`.
A referenced missing entry refuses evidence even if the remaining entries are disjoint.
`check_staged_guards` and `guard_conflict` share `image_in_window` for the open basis and closed predecessor.
Stage can omit a certified prefix only under the definition, mask and visibility rules in the writer spec.
A parsed erased address still carries the ID even for a place family, so the matcher stores pinned IDs once without constructing a place by ID product.
An unresolved residual remains a possible hit.
`Absent` judges current live rows, whereas a present `Unchanged` includes changed slices through the assigned instant and stored endpoint crossings.
Recorded ranks use their authenticated scope and replay recipe, including staged replacements, scoring inputs and continuation.
A change behind the winner may leave all those observations equal or displace it without modifying its row.
Neither a preparation nor an interrupted validation establishes an applied receipt.

### Comparing two physical histories

`System.Multi.NativeHistory` places the same six scoped decisions on an imported stream with offset 40.
The first placement groups authorization and a keyed fallback at positions 2–3, then terminal and another fallback at 12–13.
Its boundary at 4 freezes through transaction 43, six file records precede the root at 11, and claim and mark occupy 14 and 15.

In the second placement a new writer freezes only the authorization at boundary 3.
The fallback lands at 4 while the cut is open.
The batch, receipt, deadline, material, change and place files at 5–10 cover transaction 42.
The root at 11 covers physical 2, even though its immediate row predecessor is now 44.
Lose the return to RTDB after the append lands and before promotion.
The next writer seals through 11 and appends boundary 12.
Only the fallback's batch and receipt need new files at 13–14, with tails (42,44].
The new root at 15 covers 11, with frontier 51 and transaction time from 44.
Keep both predecessor segments available for recovery and pack their evidence before retirement.
After retirement one branch can park at 15 under a fresh fence and Cold head.
The continuing branch appends through 19 without that park.

On the continuing seat small groups can pipeline immediately within the 256 KiB starting byte budget up to the configured `pipelineDepth` ceiling.
With no active ProbeRTT drain, spare intake, no deadline or deferred suffix and less than 256 KiB occupied, a second singleton can be sent while the first is outstanding.
Choose both sends before the first quorum reply.
The packet at 17 follows 16 and advertises commit 15.
The actor observes 16 first even if the second result is ready.
A caller missing the terminal or mark reply can retry only under its own receipt, retention and authorization rules.
The application versions move from 42,43,52,53,54,55 to 42,44,56,57,58,59.
Comparing a scoped request's operations across these placements never transports a packet opening, a grant or an exact receipt between them.

### Reader opening

`DatabaseOpener::reader_at_head` checks the head before `SeatLifecycle::open_reader` decodes its selected image.
A Cold seat has no replay tail and uses the head bytes directly.
A Hot seat uses `walk_recorded` or `walk_for_read` and retains the selected segments for replay.
The same image supplies the masking frontier, catalog, directory and birth erase obligations.
A local keeper WAL cut only controls that keeper's replay.
It cannot replace the checkpoint evidence, root binding, retained dependencies or scoped register observation.
Failure to open yields no receipt observation and grants no retry or retirement authority.

### Freezing a segment boundary

[The live index](../../rust/crates/fold-persisted/src/live/state/index.rs) pairs the latest completed key with its signed transaction position.
[The boundary selector](../../rust/crates/fold-persisted/src/live/boundary.rs) drops that pair at or below the absorbed cut and rejects a negative remaining position.
The [writer](../../rust/crates/writer/src/pipeline/flush.rs) emits the optional version.
[Replay](../../rust/crates/tx/src/replay.rs) checks that same selection when it folds a fresh boundary and keeps the selected local key, including its system time.

[Verus](../../verification/verus/segment_boundary/laws.rs) proves the selection, exact optional-version check and local key recovery.
Two histories with different times at the same live position emit the same version.
Consequently the section alone cannot certify the clock.
The link to [FrozenPredecessor.completed](../../verification/rtdb/RTDB/System/Multi/FrozenPredecessor.lean) requires the same completed batch history, with positions in range and the absorbed coordinate identified.
The live index projection, caller branches, section codec and persistence remain outside this Verus proof.

### Every schedule

`NativeHistory`, `NativePublication` and `Restart` follow chosen histories.
`System.Multi.Schedule` quantifies over every interleaving of transactions, flushes, publications that land, fault or lose their reply, catalog roots, promotions, rolls, boundary cuts that land or fail, interrupted appends, retries, withdrawals, parks, wakes and claims at any wall clock.
Replay is the writer's own entry fold behind a verifier, so replay completeness is one obligation per appended entry.
The roll installs its fresh segment before the boundary cut, and any event may run in between.
A root is its position, its floor, the metadata it froze and the oldest definition it keeps, which a raised floor prunes.
Each writer fix since Phase 16 is a flag, and each pre-fix revision fails a named law on a concrete schedule (`Schedule.Control`).
The writer records each entry it appends as a native frame: segment, position, version, kind, prior row and time, decision time and the end of its Logkeeper packet.
`Authority::prepare_inner` fixes the start and count before encoding.
`sealed_tail` checks the ordered output against that interval before any claim, including Beacon and trust-only traffic.
`committed_time` checks each application receipt against the frame database and stream version during both encoding and reopening.
A recorded refusal consumes a position even with no selected operations.
An answer from an existing receipt, a skipped candidate or a pre-order refusal consumes none.
Packet splits preserve physical positions while operation ordinals remain local to the same canonical transaction.
Before binding an acknowledgement, the prepared record vector determines every packet range and plaintext root.
The sending seat checks adjacent signed chain transitions and live custody again before installation and acknowledgement.
A terminal stamp cannot replace a missing interior reply.
`ResolvedGroup::drain_bounded` keeps each staged caller paired with one append, while joined retries take no additional position.
`Append::matches_request` binds the scoped key, database, granted version, recorded request bytes and any committed admission before serial submission or burst application.
The waiter's side is what the record would keep of its request under the staged answer. This costs one canonical encoding and its commitments per fresh request, linear in total request bytes with one request's temporary encoding live at once.
A retry with a changed second mutation can have the same scoped key but cannot receive the first decision.
`Receipt::same_recorded_decision` compares the stored outcome including the adapter branch and SubmitFrame digest.
The receipt row holds the write admission its decision committed in its `admission` column, the same bytes as the entry's owner section (`check_write_admission` refuses a record whose receipt and section differ), so an exact retry and `TxStatus` disclose it from the durable summary with no log read, after reclamation as before it.
`ReopenAdapterFrame` reads one durable Home receipt, compares a supplied admission with the row's, and returns the row's own Exact proof.
The installed frame interpreter checks the receipt clock on the same verified opening that supplies its Home version.
A retained fingerprint can still distinguish a retry after the body is trimmed, but a keyless opening alone cannot reproduce a client tag or establish caller delivery.
The independent positions survive overlap, a reload returning no fresh answers, and receiver loss.
`Published::slots` requires strictly increasing original positions inside this interval before fanout, then advances the receipt cursor only on a match.
For positions A and B with only B returned, A stays uncertain and B can answer its own waiter.
A repeated B invalidates the projection before either answer is delivered.
Control-only appends use the separate non-burst path and need no transaction callback.
`RecoveredImage.Run.physical_order` derives the entire position sequence from an opened run even when no acceptance replies survive.
`Run.physical_member` recovers the version of controls as well as transactions.
`RecoveredImage.Run.packet_members` indexes replay by physical position for every authenticated sender input and applies `ReadPages.inquiry` to transaction members after checkpoint absorption.
A missing opening or failed material replay grants no fresh authority.
File publications, the dropped-sketch control and the idle park beacon are entries of the schedule.
The record is a view of the writer (`Schedule.recorderView`, a `Logkeeper.Fold.Morphism.machineView`), so the chosen histories' frames are recorded `Schedule` runs and there is one writer step.
Catalog contents, sketch pages and time floors stay with the chosen histories.

## Admission during publication

The writer actor owns the submission queue and the single logged cut.
`writer/turns.rs` decides what it does next, and `Writer::run` runs that decision on `drive_exclusive`: plan, hear one source, do one turn, plan again.
The plan reads whether the cut and the unpublished bytes leave room for a submission, and the order of the sources is `Turns::rank`.
A control has its own channel and is heard before a ready submission, so an endless queue cannot keep a shutdown or a handover from the writer.
A burst that runs takes no more submissions once a control waits, and its intake is finite in any case.
`verification/tla/Handover` checks the turns, the burst, the recovery and the next writer together: what a caller was told stays true across the handover, in whatever order the burst hears its events.
A caller reserves a queue slot before it prepares speculative reads.
The initial prefetch and its refresh share a child budget limited to half the parent so speculation alone cannot exhaust publication memory.
The catalog checks actual reservations, including growth during decision and transfer to staged state.

The writer counts the typed request before selection with `Submit::decision_records`.
Common guards, condition members and the two arms consume scheduling capacity even if the request later joins a retry.
`SubmitWork` reports reached checks instead, including rejudgment and only the selected arm's observations.
The log budget uses the length of each sealed payload with a one-byte minimum.
`Authority::prepare_inner` installs the resulting budget with its cursor after the fence and deadline work succeeds.
A reserve constrains admission without becoming retained bytes, and resending the prepared group reuses that charge.

The passive flow estimate starts with at most 32 decisions per pass and learns retained bytes per newly staged write.
It keeps one eighth of the unpublished budget clear for transient costs, increasing that allowance up to one quarter for large writes.
A working cut can pause fresh intake while admitted writes settle and controls remain selectable.
Without a working cut the first request can still reach exact admission, so a stale estimate cannot deadlock the writer.
The byte trigger allows space for arrivals over the measured publication duration, bounded between one quarter and one half of the budget.
The fraction of the level-zero file limit occupied by the most backlogged live table scales down the early flush allowance proportionally.
This favors larger files as compaction falls behind while keeping the age deadline and half-budget trigger intact.
Positive maximum ages also arm the idle writer.
Two table uploads can overlap under the same frozen prefix.
Once a root is registered, a byte-due successor can freeze and upload its files while the previous root supplies evidence for segment retirement.
A [prepared sender](reclamation.md#pending-segment-attempts) can retry after rechecking the checkpoint and tiled predecessor.
The writer supplies the log, segment, checkpoint and preparation callback to `CollectionRecords::drop_journalled_segment`.
The ledger derives the extent from that segment, checks predecessor and keeper admission, and awaits preparation before creating sender authority.
For a retry it reads that authority with the extent and checks it again at the send decision.
Every unsettled row still blocks parking.
An explicit drain or waiting derived publication excludes this scheduling choice.
The writer settles the segment evidence before acting on the successor files.
Both tasks are cancellation-owned by the actor, and only the successor can be an unpublished cut.
The writer preserves table order and starts the next due prefix after publication waiters have had their turns.
The flow trace reports group growth, phase duration, net byte changes and estimated ingestion.
These observations do not enter the replicated log.

### Releasing retained log

`pipeline/log_pressure.rs` decides how a writer releases log bytes.
The keepers release a log by whole sealed segments, and client appends stop at three quarters of the quota, so a segment ends when it alone holds a quarter (`rtdb_log::roll_bytes`).
A quota refusal, an append every keeper refused and `Seat::crowded` set one state, `LogPressure`.
`LogLoad::relief` picks one step from the applied prefix: `Publish`, `Cut`, `Roll`, `Drop` or `Probe`.
The writer runs that step ahead of its submission queue (`Turns::rank`) and asks again.
`ReliefSchedule` repeats a step at once only if the segment, the log floor or the newest root moved, and backs off to 32 s otherwise.
The keepers say that they are full only when they answer an append, so a database that writes nothing would never hear it.
`WriterCore::next_relief` therefore appends a Beacon once `flush_max_age` (60 s) has passed without an answer, while the log holds work or a sealed segment.
A crowded answer starts the relief path above; an answer that says there is space changes nothing.
A database that nobody uses parks after 60 s instead, and a park publishes its root and drops its sealed segments.
The question reaches a quiet database within that minute, so it helps only if the busy ones take longer than that to fill the two rings between a warning and the end of appends.
Once keepers refuse appends, no database on them can publish a flush.
They still accept fences and drops, so a database whose root already covers a sealed segment still releases it.
The way out for the others is new keepers: a writer whose append every member refused fences its segment and opens the next one on keepers with space, publishes there and drops the old segment.
The covered drop normally runs as the last phase of the boundary cut's own checkpoint; `Drop` is the retry when that phase could not finish.
A due roll holds back the next policy cut, since back-to-back cuts would leave no instant without one.
A history pin, a fork, a suspension, a checkpoint that does not finish or keepers that do not answer can still hold a sealed segment.
Clients may then be refused `rtdb/log-flush-pressure` until the hold ends.

### Limiting kept retry evidence

A raised history floor ends reads, not retries, so the seal packs below it stay for 24 hours (`Archive::evidence_bound`).
`Archive::bytes_below` sums their lengths from the archive manifest, and `pipeline/kept_evidence.rs` keeps the writer's last measure.
The writer measures when it starts, after each floor raise and, at the limit, until there is room.
The limit is 48 times the database's retained-log quota (`KEPT_EVIDENCE_QUOTAS`), so 48 GiB for a quota of 1 GiB.
At the limit `LogBudget::admit` refuses new client writes with `rtdb/evidence-full`, a busy refusal that appended nothing and can be sent again.
Nothing deletes evidence to make room: writes resume as the oldest packs expire and collection deletes them.
A retry of a decided key appends nothing, so it is answered at any stock.

An erase does not wait for that room, because ordinary writes could otherwise fill the packs and hold it back for a day.
At the limit a batch that commits only erasure, or that erases a stored version beside its other writes, draws on a reserve of 2^24 records (`ERASURE_RESERVE_RECORDS`), counted by `spent_past_limit`.
Only such batches spend it, so an erase waits behind other erases and never behind writes that erase nothing, whatever evidence they left.
`rtdb_tx::log_entry::commits_beyond_erasure` recognises a batch that is only erasure, the same rule that admits an erase to a suspended database: erases by unit, family resolutions and router retirements pass.
The lapse of a turn passes too, as does a staging edit that only expires releases.
A suspended writer records neither until a gate over the whole pool says that every server reads them so (`LAPSES_COUNT_AS_ERASURE_EVERYWHERE` in `pipeline/suspension.rs`), because an older server's park would block the resume for good.
A submit is atomic, so one that commits more draws on the reserve whole when `erases_stored_versions` finds that its resolved effects erase a stored version (`takes_reserve`).
The writer decides this after it judges the submit, so an erase that selects nothing opens the reserve for no other write.
A suspension is stricter and still refuses such a submit.
A floor raise is owed work (`LogAppend::Control`) and is never held back.
One such record keeps at most 160 bytes of opening and, alone in its batch, a 184-byte batch seal, so the whole reserve adds less than 6 GiB.
The opening holds the record's header and one digest of its body, so its size does not depend on how many operations the submit carries.
The reserve is whole again once the stock has room.
Nothing else limits a flood of erases: only a principal with the erase right can send one, each erase is a batch of its own, and 2^24 records are 194 a second for a full day.
Past the reserve an erase is refused `rtdb/evidence-full` until the oldest packs expire, at most 24 hours later.
The count is in the writer's memory, so each new writer starts with a whole reserve.

Packs above the floor are the history that reads need, and the history window bounds them, not this limit.

## Policy flush preparation

`FlushRead::settled_authority` reads the actor's current serving epoch, applied fold, acknowledged end, speculative queue and physical reservation cursor.
A transaction can occupy the queue before its acknowledgement, and a Beacon can reserve the successor without occupying the queue.
`SeatedLog::require_current` separately rejects a withdrawn, fenced or unresolved opening.
The epoch can exceed the applied epoch when a successor owes its first boundary.
Recovery retains its seat to settle the suffix and rebuild the cursor before serving.

The actor releases at most 16 queued publications plus one catalog turn.
Each ordinary turn may yield one intake window under current pressure.
The actor reacquires the prefix after the window, and each section group checks it before reserving consecutive positions.
File records take one way into the log, `append_files`, which needs `PublishableNow<FileRecords>`: every object they name was stored and its claim still has the commit margin.
A root record takes `append_root_record`, which needs `Stored<RootPublish>` and asks the claim itself, after the prefix has admitted the root.
Both open the value for their own database and writer epoch only, and give the claim's deadline to the records as their last admission time, which bounds the append at the keepers too.
The other section appends refuse both.
`System.Multi.FlushSettlement` projects the selected decisions into that window, including acknowledgement of the decision after the boundary.
The projection uses the distinguishing first byte of these tickets only and cannot establish general receipt identity.
The adapter can replay its own retained transactions with `actual_held`.
Only the next position and pending domain agree with the symbolic example, so the first decision can retain its different ticket.
The configured serving report at physical position seven can carry due work even after the local marked resolutions through version 47 discharge the family list.
The report cannot overwrite a later sealed position, and a refreshed ledger mark can invalidate publication even when it resolves more work.
A pending cut can survive this refusal.
After application the same cut can continue against its own frozen frontier, subject to the existing catalog, retention and erase checks.
A job carries its upload epoch through each preparation, so a new writer cannot adopt a prior epoch's lease by preparing the same files again.
A successful local check cannot promise a future quorum or a delivered reply.

After the first upload the writer resolves erasures and asks the current catalog which tables require a newer erase witness.
It captures the pending cut, catalog and ledger mark alongside either the original files or a replacement upload frozen under the resolved masks.
One cancellable worker completes any replacement, binds each witness to its table, records keyring names in order and encodes the table entries.
The writer checks the epoch, pending cut identity, catalog and erase mark before ordering the entire group.
Later live writes can proceed during that work.
A superseding boundary owns its own completion, and a failed worker leaves the logged cut available for recovery.
The existing unrooted mark covers later lineage erases through root publication.
Explicit flush and park run the same preparation inside their ordered barrier.

## Write and publication pipeline

One writer decides a database's order.
The arrows describe dependencies, so independent work can overlap.

```mermaid
flowchart TD
    C[Clients] --> P[Parallel preparation against immutable snapshots]
    P --> V{Ordered validation}
    V -->|stale evidence| P
    V -->|exact durable replay| R[Return receipt]
    V -->|new decision| S[Stage in order and group]
    S --> W[Bounded FIFO of WAL groups]
    W --> K[Replicate to keepers in parallel]
    K --> Q{Durable quorum for contiguous prefix?}
    Q -->|yes| A[Apply in order]
    Q -->|uncertain| F[Fence and reconcile before resuming]
    A --> R
    A --> I[Immutable committed snapshot]
    I --> P
    I --> H[Checkpoint]
    I --> M[Compaction]
    I --> T[Retention planning]
    H --> B[Prepared publication]
    M --> B
    T --> B
    B --> D{Validate authority and inputs in order}
    D -->|stale| X[Discard or replan]
    D -->|valid| L[Commit via WAL or guarded metadata update]
    L --> J[Published root and retention bounds]
    J --> E[Reclaim only after safety checks]
    I --> U{Fresh read quorum and current masks match?}
    U -->|yes| Y[Read snapshot]
    U -->|no| Z[Ordered confirmation]
```

A client with one outstanding durable write waits for its group's quorum and ordered application.
Concurrent clients can share one quorum round, and the next group can be sent while a prior group is outstanding.
Neither speculation nor a local enqueue is a durable acknowledgement.
The writer can send a ready prefix while an owned worker refreshes missing or stale reads for the unassigned suffix.
The suffix keeps its place in the ordered queue.
Explicit flush, park and recovery remain barriers.

The [fixed-table benchmark](../../bench/scripts/temporal-comparison.adoc) observes this pipeline with a passive host test subscriber.
The client waits for a reset before each timed workload and requests its snapshot after the workload completes.
The subscriber swaps a bounded set of numeric summaries under one lock, keeping landing and burst depth samples separate.
The host merges case counts, sums and maxima before computing round ratios.
It integrates available slot time at the depth of each burst, so a change in depth does not distort occupancy.
The count and duration of successful ordered group witness acquisitions appear under `fields.group_witness_us`.
The sums of `fields.prepared_witnesses` and `fields.consumed_witnesses` count successful speculative samples and samples used in ordered decisions.
Several samples can come from the same unsent round.
These counts measure request coverage independently of physical quorum rounds and successful commits.
A pass that stops for missing evidence can acquire time without sending a group, and a group can include more than one decision pass.
Physical WAL sync accounting belongs to the keeper that flushes the pending changes.

## Ordered queue and group commit

In simulation, `simulated_pair` acknowledges entry to a dispatch pause and resumes at two queued submissions or two seconds of monotonic time.
This changes only when the actor next drains the FIFO.
Callers must still establish shared membership from the actual signed span and both Home openings, including after a timeout or an unrelated arrival.

The embedded typed ordering port admits a one-attempt reservation after a caller guard conflict.
An arm observation conflict uses the guard dependencies of the selected arm, including the condition's guards.
Hosted conflict redemption uses the failed observation's exact guard footprint.
Its footprint is a bounded set of guard predicates and its class is an opaque token.
The embedded port accepts explicit places and ordinary families whose predicate can be evaluated directly against the candidate's images.
The submitting caller provides standing as a list of opaque token sets.
The ordering owner checks coverage by token equality at its FIFO decision.
A reserved attempt defers to an earlier turn when its writes would invalidate that footprint and every requirement set contains some entire standing set.
An R81 census turn takes its table and passed interval from the authenticated range premise.
`Check::occupancy_probes` selects only the candidate's distinct put keys in matching census ranges.
The ordered writer and embedded database check those keys for retained unerased occupancy of the admitted generation at the candidate's predecessor.
`Check::defer_with_occupancy` treats a candidate put as intersecting a census turn only if the probe has no such predecessor occupancy.
Ordinary deletions and puts elsewhere leave the turn free to settle while the table grows.
A whole-table change to the authenticated table still invalidates the premise.
For a split place the ordering owner needs the coverage of all cells at that predecessor, and an admitted posting from any cell is enough to establish that the place was occupied.
Lapse is the earlier of the caller deadline and the configured attempt lease.
Deferred work has no effects, and lapse settles the attempt as `Expired`.
The grant reports the reservation count and admitted lease duration for charging.
The hosted opener reads the database's Control policy on each fresh reservation decision.
Standalone openers can set a fixed policy with `DatabaseOpener::with_reservation_limits`.
The policy caps the attempt lease and gives each holder-label stock and the ordering authority's tier stock absolute limits for live count and total admitted lease duration.
The holder key combines the authenticated principal with the hash of the canonical requirement.
The original lease duration occupies stock until settlement, lapse or an incarnation change, including after a checkpoint or take-over.
An over-limit offer returns `ReservationStockExhausted` before issuing a turn or consuming the conflict.
The refusal identifies count or lease time and the holder-label or tier limit.
Hosted gRPC reports resource exhaustion and pgwire assigns SQLSTATE `53400`.
A repeated redemption returns its original grant without another charge.
The single-log authority appends a conflict redemption before returning a grant.
Its checkpoint holds the live turns and original grant identities in the aligned log.
Each new single-log ticket has a sequence above the current head, so the restore marker fences all tickets from earlier incarnations.
The writer compares a retained receipt before admitting a ticket.
On a fresh request an earlier ticket returns `rtdb/reservation-restored` (of the `CutUndone` kind, naming the restore marker).
An earlier deciding conflict receives the same refusal before replaying a grant, and earlier turns contribute neither ordering constraints nor stock.
A database refuses a ticket or conflict of a fork ancestor or a lost database that it goes on from with `rtdb/reservation-succeeded`, naming itself and the last shared position.
The lineage of the applied head names those databases.
On a single log the writer checks the admitted turn and the candidate's signed changes before consuming the position.
It stores the end of an appending attempt in the same frame as the transaction and its receipt.
A deferred Submit waits for progress or lapse outside the writer task, then re-enters ordering.
A dominating writer may wait up to the number of queued reservations on its footprint times the attempt lease.

The published decision snapshot also holds a separate committed prefix, captured from the durable fold with its applied coordinates.
A planning read first obtains its own fresh quorum result.
It can use the committed prefix only at the identical segment and position under a live unfenced stand, after confirming all family masks and checking the snapshot stayed installed.
An owed erase, a moving prefix or a change to any witness routes the same quorum result through ordered confirmation.
Every write reaches the writer's Active Object through one ordered queue, typed submits and serving writes included; each queued write carries its origin, which names the order it is decided under (local, scoped, a grant, or a typed submit's bound epoch) and the reply it owes.
The hosted Submit adapter retains the admitted first frame when it classifies a suspended open and orders that same typed transaction with its decoded reservation ticket and yield set.
A batchable write (no erase, not validation-only) is decided in arrival order on the speculative head, so a later write's guards read an earlier write's staged effects, and the group's decided writes append as one batch.
`pipeline/writer/decisions.rs` owns serial and grouped admission and predecessor decisions.
The writer checks a pending reservation against the candidate effects before it takes the assigned position.
A batchable open-window write with a prepared receipt miss can obtain its time evidence in the append quorum round.
Preparation and side refresh skip Stamp for these writes.
Explicit grants, time bounds including retry expiry, publication and fence checks, erasures, validation, generation leases, interest edits and reservation tickets exclude this path.
The sequencer takes the maximum of the seat proposal, the retained keeper lower bound, the census floor and the predecessor time plus one microsecond.
Both the ordinary judge and the pre-resolved judge use that grant and the retained verified lower bound as `now`.
Each proposed frame supplies its assigned time as a ceiling and the batch takes the minimum of those ceilings.
The FIFO owner folds the verified append interval into `KeeperTime` and updates the seat offset before publication.
The burst counters `one_rtt_groups` and `one_rtt_writes` count successful bounded groups and their writes.

A caller needing prior evidence can join an unsent Stamp round alongside speculative reads after a receipt miss.
Only that request may consume the result.
Without usable evidence the ordered writer obtains a fresh sample after closing group intake and may share that sample with the remaining members.
Time windows, explicit grants and publication checks stay on the ordered path.
Preparation and the Stamp response can finish in either order.
Only a fresh decision after receipt lookup consumes the interval, once its reads are ready and the log has verified a distinct signed quorum for that segment and the round's nonzero challenge.
The writer checks that the epoch and segment still match at consumption.
A refresh, deferred suffix or later intake drops the old subscription and its result, even if a response arrives late under the same seat.
Each member gets its own grant strictly after the latest predecessor, including staged writes and the folded HeadWitness.
The grant covers both the verified upper bound and the current census floor.
A plain write still checks `not_before` against the original lower bound, even if the census advanced during preparation.
A batchable write's reads are prefetched on its caller's task: `WriterHandle::order` reads them at the `DecisionSnapshot` the writer publishes beside its status, round by round through the pure decision, before queueing the write.
Parallel resolvers retain eligible staged decisions, and the serial writer validates their dependencies against retained speculative history before rebinding order-dependent fields or falling back to fresh dispatch.
Caller preparation and refresh use the same scoped features, request-local claims, visibility and separate anchored receipt read at the acknowledged cut.
A decision borrows its preparation slot and consumes the transaction reads only at the first read round.
On a miss the worker replaces residual keys at the identical predecessor using a private read admission.
Unvisited requests keep their read sets, original snapshot marks and memory reservations.
A changed generation requires new reads, and every decision still validates the full interval up to its own predecessor.
The refresh worker discards old time evidence and requests a fresh round only if a member needs prior evidence.
The first eligible member starts the request and all eligible members draw at most one interval each.
The worker owns the finite subscription set until the deferred intake drains or is cancelled.
An acknowledgement can advance a prepared receipt through the retained interval from its durable basis to the current durable position.
The writer checks consecutive positions only through the acknowledged cut for receipts and through the speculative predecessor for decision reads.
A gap in the unacknowledged tail can therefore invalidate decision reads while leaving the durable receipt usable.
Unprovable intervals, generation changes and incomplete history leave the key for a fresh read.
A short `decide_group` result defers only the missing request and any later retry of a refreshing key, letting ready disjoint writes keep their preparations and join the current append group while refresh proceeds.
Each burst owns a bounded side-refresh lane with one active worker, one immutable decision snapshot and one closed witness cohort per refresh round.
Only deferred requests discard their prepared witnesses, and each repair remains associated with its originating request.
The writer can form successive groups of disjoint prepared writes within a closed decision pass.
A request with a private timestamp sample runs individually.
Each parallel group uses a shared ordered round or append bounds and validates conflicts against every earlier installed decision.
The passive unpublished candidate borrows no mutable pipeline state.
It holds its generation and a strong reference to the immutable predecessor metadata until staging.
The writer checks that exact predecessor, transaction basis, receipt and deciding set before recording the footprint or taking the grant.
The pending queue owns the index of its full retry slots.
The index represents exactly the pending namespace and ledger-word pairs, with one occurrence per slot.
A change of speculative generation clears the sliding conflict history while pending slots stay occupied.
Only successful adoption, a checked applied prefix or withdrawal frees a pending slot.
At an anchor, the writer folds the eligible prefix into a private copy of its durable transaction state.
Each step uses the previous result, the staged write and its metadata at acknowledgement.
Every returned receipt must match that decision's cut, signed write key and retry slot.
A failed step or a mismatched receipt leaves the entering state and every pending slot intact.
The writer installs the new state and retires the prefix only after the entire fold succeeds.
Changing metadata or settling staged erasure leaves the ordered slot sequence intact.
This covers witness advances at an unchanged cut and generation changes that reuse a position.
A read miss keeps the remaining decisions on the serial path so the first pinned request still closes the pass.
Reentry consumes no additional resident credit, takes priority over new intake, and repeated misses pin the request for synchronous resolution.
The proposed grant and admission drop before the worker starts.
The writer selects ready refreshed work alongside new intake, controls, checkpoint completion, recovery and expiry, and drains outstanding refresh work before crossing an ordering barrier or ending the turn.
The same refill path can resume a prepared prefix during the oldest outstanding append, within the original turn budget.
A ready outcome takes priority, and a suspended refresh keeps its receiver and displaced barrier across cancellation.
It keeps the unready tail ahead of later submissions, so a ready prefix can start a WAL append while slower reads are still outstanding.
That task prepares at most one intake concurrently against one immutable snapshot.
The original work returns in order before the displaced barrier, with its typed reply and speculative basis intact.
Retries of already staged keys join settlement directly.
Reentry repeats receipt lookup and fresh authority and reservation checks at the current predecessor.
A second refresh covers acknowledgement of the ready prefix during the first pass.
After two passes or a preparation error the writer finishes the reads at a pinned predecessor.
Serial writes and groups needing publication lease or fence drain checks use pinned decisions throughout.
One ordered suffix owns the unacknowledged decisions, including each staged write, its metadata and its cut.
The last entry supplies the speculative predecessor, and an empty suffix reads directly from durable state.
Acknowledgement consumes the front and withdrawal removes the tail, so neither maintains a second queue or copies of the latest metadata.
The speculative head keeps each recent decision's footprint and funded staged events across acknowledgement, within 256 decisions and 8 MiB of staged batch bytes.
The caller's snapshot can be advanced only with an unbroken suffix from the same head generation.
Witness updates and the replay fold's physical replacement at the acknowledged cut preserve that generation.
`ReadSet::bring_forward` overlays point, range and seek histories under the head's erasures, resolves receipt histories at the new cut, and supplies batch and cut times from the recorded transaction positions.
A newly nominated range or seek entity joins directly when its base point was prefetched.
If that point is absent, the writer needs the entity's earlier history, which can include tombstones even when no put in the snapshot nominated the entity.
The writer also reads affected counts because a scalar count records neither the old contribution of the changed entities nor other groups that may become largest, and a count at the cut time can change without writes to its table.
It fetches missing first-round keys, reads affected keys when a whole table changes or catalog changes invalidate their selection, and reads all keys after a generation change or an expired overlay window.
A write landing a row that carries units reads each unit's erased-unit marker among its first-round keys (`transact::state::read_keys`, `source_read_keys`), so an erase by unit staged since the snapshot touches it and the on-actor decision refuses the write `Erased{unit}` alone ([transaction.md](transaction.md)).
Each write keeps its own receipt; a typed submit's Exact seal is the original seal of the batch holding its frame, and its reply carries that frame's inclusion proof (`rtdb.data.v1.Applied.frame`, a `FrameEvidence`).
The receipt's version on the database line is `rtdb.data.v1.Cut.position` in recorded outcomes.
Replayed outcomes retain the version of the original decision.
With `SubmitRequest.report_work`, a Submit refusal can carry one `Refusal.work` entry with its `QueryWork.submit` counters.
The attempt counts the receipt lookups, witness checks, guard judgments and mutation judgments it reaches, including repeated judgments.
The counters remain request-local and are never copied from a recorded receipt.
Delivery rechecks the writer scope, caller authority and family erasure admission.
Refusals for unreadable protected rows carry no counters.
The adapter advertises this behavior as `typed.refusal-submit-work`.
Both come from one `SealedFrame` (`rtdb-log` `sealed_frame`), the frame and its path under its batch's original seal: `WriteView::cut_evidence` reads it from the log (`frame_batch`) or the seal archive (`Archive::cut`), so a submit's reply, its retries and a read at its cut carry the same evidence.
Before it asks the keepers, the writer looks for the frame among the openings of the records it acknowledged last (`pipeline::recent_frames`), so a fresh reply costs one signature and one tree per batch and no keeper read.
Those openings take at most 512 KiB of the writer's memory budget, and an evicted one costs a keeper read.
Logkeeper signs that seal only once the writer's commit covers the batch, and the openings enter only after the group's quorum acknowledgement is installed.
A keeper or archive read can return a seal the writer signed before its commit covered the batch.
`WriteView::commit_shown` then signs that seal again if this writer still holds the segment's key, or adds later seals that link onto it, or a commit of the segment that continues it (`rtdb_frame_evidence::commit_proof`, `rtdb.data.v1.CommitEvidence`).
By default the writer returns the first proof that reaches the record, consulting stored keeper votes last.
A fresh decision without a proof fails with `SUBMIT_UNSEALED`, while a signed replay can still return `SignedOnly`.
With `require_keeper_quorum` the writer skips those writer-only proofs and looks directly for live or stored keeper votes, even on a replay.
Both sources share the same chain of up to 64 later seals, counting the links inside the selected votes.
The original frame identifies the segment.
The writer sends both the remaining seal count and the voted batch's last position to Logkeeper.
A keeper that needs a longer chain to certify its page cannot answer this request.
If the keepers cannot supply a page, the writer asks the archive through the same position.
The sparse pack index narrows the byte range, then the reader stops at the voted batch before checking any later seal or loading any later frame opening.
A replacement head or a missing pack beyond that vote cannot prevent this lookup.
A page may end before the requested vote, so the writer resumes after its last seal and requests only the remaining budget.
It never crosses into another genesis to complete the path.
If a later page is unavailable, the writer can still verify stored votes reached by the earlier pages.
Stored votes for the original batch need no additional links.
When both sources need those links the read error stands.
Corruption and permission failures stop the search immediately.
The receipt stands if the votes cannot be obtained, and the error leaves the outcome open to inquiry under the same key.
The writer can sign one batch again as its commit advances, so two of those seals can differ in their commit bound and signature, and in nothing else.
Every field of a retry's recorded outcome apart from its seal, frame and commit evidence is a function of the receipt row and the caller's label projection, so it is identical before and after the record is trimmed, the writer replaced or the state recovered from a checkpoint.
The ordinary history floor trails receipt retention, so only `RaiseFloor` can pass the cut of a retained receipt.
The raise ends reads at that cut and not its retries: every frame reaches the seal archive before its segment's records go, below the floor as above it, and collection keeps a pack until 24 hours (`RECEIPT_RETENTION`) after its last frame (`Archive::evidence_bound`).
A pack holds signed headers and salted commitments, so it keeps no plaintext, key or guessable digest of what a purge erased.
A retry within its horizon therefore returns its original evidence, a retry of an erased or undone answer gets `AnswerErased` at its position, and a later retry is refused `KeyExpired`.
`AnswerErased` is an outcome of its own and not a refusal: the key is decided, its answer is gone for good, and nothing about it says that the request was not applied.
A Submit whose erase misses its acknowledgement bound is answered `ErasedLate`: the recorded `Applied` with its proof, and the bound it missed (`HostedDatabase::recorded_adapter_answer`, `ReplyVerifier::erased_late`).
`WriteView::erased_decision` adds the frame at that position when it can be read, because its header still signs that a typed decision was recorded there.
The salt that tied the decision to the key went with the receipt, so `ReplyVerifier::erased` returns the position as RTDB's word (`rtdb_says_decided_at`) and the signed decision (`SomeDecision`) as separate facts.
`WriteView::adapter_exact_seal` answers `rtdb.adapter/cut-retired` only to a call that outlived the horizon of a receipt it had already read; Submit and Publish report it as `CutRetired` at the decision's cut with `MAY_HAVE_APPLIED`.
A write whose order fails at its decision is refused before deciding and takes no position.
A burst keeps several batches in flight (Logkeeper API-v1 §5.4) across three explicit in-process stage handoffs (`pipeline/writer/stages.rs`): `Resolve -> Log -> Apply`.
Resolve validates prefetched reads against the speculative `ConflictWindow` seam (the bounded retained suffix of decided footprints and staged writes) and drains one non-empty, contiguous, single-epoch `ResolvedGroup` (`waiters`, `writes`, `through`) within burst capacity for Log.
Log encodes and checks each `ResolvedGroup` via `Authority::prepare`, claims and sends it through `Authority::send` (`SegmentLog::send_shared_with_ceiling`), holds each `Sent` in a FIFO, and confirms the oldest landing into a `LoggedGroup` (`writer_epoch`, `accepted`, `frame_digests`, `waiters`, `through`, `claimed`) whose length, digest count, contiguous positions, epoch, and tail LSN are verified before Apply.
`Authority::prepare` seals a group of four or more frames on the blocking threads of the writer actor's host runtime when that host is multi-threaded (`FrameEncoding::Offloaded`), even though the actor itself runs on an isolated single-threaded runtime; otherwise it seals on the writer's task, because a blocking thread cannot drive a single-threaded runtime's timers.
Apply consumes `LoggedGroup` in `Writes::publish_staged_burst`, installs the committed prefix, and returns `(waiters, AppliedGroup { receipts, positions, full_evidence })` so the burst loop enqueues deferred full-pack archiving on `EvidenceArchiver` and answers callers in exact submission order.
The inclusive range from the first accepted LSN to the confirmed tail replaces a second per-write position vector.
Contiguity and equal waiter count come from confirmation, including a singleton at the maximum LSN.
Rolled-segment evidence (`keep_rolled_evidence`) remains synchronous inside Apply rather than offloading to `EvidenceArchiver`, because `keep_segment_evidence` seals closed predecessor packs and persists birth evidence (`ensure_durable_birth`) that must be durable before replying or permitting predecessor segment retirement.
Each claimed submit starts one child task to drive the batch while the writer works on other decisions or publications.
The FIFO owns the task handle, the prepared writes and their admissions until ordered observation.
Dropping the handle aborts the task, and a failed join yields an unknown outcome.
Only the FIFO owner folds the completed batch's keeper witnesses and binds its acknowledgement.
Row-deadline reservations stay on the writer task through settlement.
The prepared group carries an `acknowledged::Cut` with its database ID, writer epoch and expected final log position.
The writer binds its entries and charges to the reported acknowledgement at that position and checks the database and epoch before publication.
The publication stages carry that database, interval and epoch to the answer, as [Evidence types](evidence.md) describes.
The serving writer can promote a contiguous prefix of staged application transactions directly into the committed live index.
Each decision binds its encoded `TxBatch` and optional co-folded `StagingRootEdit` with a SHA-256 digest.
A staging settlement renews that binding only if the staged receipt remains unchanged.
Before promotion the writer checks every frame against that binding, the log order, epoch, stream version, receipt, cut and staged predecessor.
The [pairing pass](../../rust/crates/writer/src/speculation/promotion.rs) borrows each acknowledged [append](../../rust/crates/writer/src/pipeline/writer/submitted.rs) entry with its original charge.
Matching all versions against the ordered pending prefix determines the endpoint from the last frame.
On the acknowledged interval, checking a common offset at both ends is sufficient.
Strictly increasing integer versions fill every intervening position because the endpoints are exactly one less than the group size apart.
The transaction fold accepts arbitrary frame slices as input and still checks each coordinate.
If any decision fails to match, every entry, charge and digest remains available for replay.
An overlap, birth, segment boundary requiring a cut, prepared census, control or unmatched frame sends the entire group through ordinary replay.
The receipt supplies the frame's timed cut after its metadata and write predecessor pass the promotion checks.
The transaction fold borrows the same frames, checks every signed write key and carries the highest witnessed lower bound into the last metadata image.
It adopts the staged writes without opening the batches or fetching index reads again.
Both paths retain the same records, charges, frame digests and tail evidence.
The [resident frame index](../../rust/crates/tx/src/replay/frame_index.rs) records one 32-byte digest per observed physical position.
Overlapping recovery and replay observations must agree.
A root can link an entire resident range even when takeover read the older frames after a prewarmed suffix.
The index stores sorted disjoint runs, extending the last run on an ordered append in amortized constant time.
With r runs, a historical insertion uses a binary search and can shift up to r descriptors when a new run is necessary.
A complete k-frame read copies exactly 32k payload bytes into the result across as many adjacent runs as needed.
Retirement can move the surviving descriptors and copy the surviving suffix of the single run it splits.
After installation, authority checks and any required evidence packs, the writer compares all receipts with the staged prefix and checks its predecessor chain and final applied version.
Any request-local reservation guard prevents the receipt from representing an original staged decision.
The speculative pipeline adopts the committed fold with its catalog, shared erase obligation and applied coordinates, then propagates the keeper lower bound to the remaining suffix.
Control records and overlapping replay still require ordered anchor processing, and records that replace the writer fold rebuild the pipeline.
The applied watch and placement callback run after installation of the prefix and exact mirror.
`Publication::install` returns the result of applying the installed prefix to the speculative writer.
If version conversion, a control edit, staged adoption or rebase fails, `acknowledge_publication` withdraws the writer and keeps the committed prefix.
This also covers a failure after earlier controls have already changed the speculative metadata.
The burst identifies groups of staged submits at this send, one frame per staged submit, so retries that only replay a receipt or join a pending submit contribute no new submit to the [grouping sample](log.md).
The seat adapts its per-seat in-flight byte budget beneath the configured `pipelineDepth` hard slot ceiling.
While in-flight groups already fill `pipelineDepth`, the seat's current in-flight byte budget, or a single-group ProbeRTT drain, the burst holds preparing and sending the next batch while still admitting arrivals into the staged queue so they coalesce instead of freezing into small unclaimed groups.
The ordered writer uses the free resident slots and remaining turn budget to limit admission.
Increasing append depth does not reduce the number of immediately ready writes eligible for one group.
The staged queue is the open group until ready arrivals run out, a resident or cost limit is reached, or a barrier, control or expiry requires a yield.
The passive flow estimate targets 100 ms of decision time per intake and reacts immediately to slower work while decaying gradually after a faster sample.
Each request costs at least one operation, counting typed mutations or affected rows across both branches.
The same intake also spends a soft 2 MiB byte allowance across passes, using prepared request sizes where available and the canonical request after staging.
Neither estimate replaces exact memory admission, the seat's encoded limits or keeper time checks.
The writer keeps the last transaction whole and leaves the next queued request in place until the group can drain.
No batching timer delays a lone write.
Only contiguous positions leave the queue together and the log enforces encoded byte and record limits.
The commit stream reports the seal reason, queued and staged counts, encoded bytes, in-flight byte budget and pending groups.
It also counts receipt misses needing refresh, requests deferred after obtaining time, residual keys, retained preparations, incremental repairs and full worker preparations.
The configured `pipelineDepth`, capped at the resident capacity, also bounds the number of resident windows admitted in the turn.
After a successful publication the ordered writer can refill its freed slots while other groups remain outstanding.
Replays, refusals and joined retries retain their admission charge through the end of the turn.
A ready outcome takes priority over new intake.
A due policy cut or a completed background phase closes refill.
The same completion check closes fresh submission intake between bursts, so a continuously readable channel cannot repeatedly overtake a finished cut phase.
On the final retention attempt the writer reserves the turn from the start of the search.
This prevents fresh deadline edits from continually displacing the observed directory while leaving withdrawal available.
The writer still checks the current pins, slot roots, floor, segment and keeper comparison before committing retention.
A foreground turn between prepared publications has one window regardless of depth.
The node's `burstCapacity` bounds the single-owner writer's drained, staged and in-flight work, including joined retries, and defaults to 64 writes.
A completed burst reports total and longest intake staging time, capacity waits, and time selecting with an outstanding append, including wakeups for controls and new work.
The sum of outstanding group lifetimes divided by burst duration gives time-weighted occupancy.
A resend contributes another group and its writes to the send counters, while an admission counts once.
On the commit target, admission_to_reply_us includes channel reservation, caller prefetch and the entire offer-to-reply interval.
The first dequeue ends queue_us and begins service_us, which includes refreshes, rewinds and projection up to the reply handoff for each successfully projected batchable write.
On the burst target, decided_to_submit_us starts at the oldest staged decision still in the group and ends when the actor starts submitting it.
It includes preparation and any preceding busy attempts.
The actor reports submit_us for the successful send, reply_group_us for delivering the published group's replies, and rewind_us and rebuild_reads_us separately after a definite wall refusal.
The longest staging intake is a head-of-line indicator and can include useful CPU work.
The `rtdb::writer::burst` tracing target emits drained batch size, average ordering and staging time per drained write in microseconds, in-flight batches with the configured pipeline depth, and time waiting for the log in microseconds.
`completion_to_observation_us` measures the interval from a submit task's completed WAL result to the writer observing it at the front of the queue, using the seat's monotonic clock.
This interval is already part of the observed group lifetime.
For each successful publication, `publish_setup_us`, `publish_apply_us`, `publish_install_us`, `publish_evidence_us` and `publish_ack_us` measure validation and setup, promotion or replay, installation and notifications, expiry and evidence work, and pipeline acknowledgement on the writer's monotonic clock.
The writer emits `publish_fast_groups = 1` on `rtdb::writer::burst` for each successful direct promotion.
These intervals end before the burst publishes its status snapshot.
Once a policy cut finishes, the writer freezes its queue of derived publications and processes erasure deadlines before the catalog seal.
Each subsequent publication gives one ready write burst a turn without crossing a queued barrier, and the writer recovers interrupted appends before taking a new turn.
An explicit barrier finishes the frozen queue without interleaving later writes.
Enable these samples with `RTDB_LOGGING_LEVEL_WRITER_BURST=debug`.
Each `frontier` event on this target describes one database and `writer_epoch` in inclusive log positions.
Read `decided_lsn` from the speculative head through the stream map, `submitted_lsn` from the newest outstanding claim and `applied_lsn` from the writer's published acknowledgement.
When present, `frozen_lsn` is the pending cut tip and `published_lsn` is the newest root coverage at or below the applied prefix.
Only the cut tip needs conversion from a version to a log position.
The local replay buffer starts at `retained_from_lsn` and reports `retained_log_bytes` when accounting is complete.
These observations cannot authorize object deletion or log trimming.
An empty queue uses the applied prefix for submission.
The `quorum_confirmed` event advances `quorum_confirmed_lsn` to the exact oldest landing while `applied_lsn` still shows the previous publication.
Only successful publication emits `applied`.
For example, decided 19, submitted 16, confirmed 12 and applied 9 means the writer can publish through 12 while a later group is outstanding.
A `rewound` event releases a wholly definite failed suffix, while `unknown` retains the pre-drain submitted extent and confirms only the applied prefix.
Use each event as a snapshot, since retries can reclaim positions and recovery can replace the speculative suffix.
The writer keeps no additional frontier counters.
Pipeline depth is reported as zero when the seat has no configured depth.
A `Busy` send claims nothing and goes first again once room returns.
Deadline arms and cancellations join the same contiguous groups as their neighbours.
A group that edits deadlines waits for older groups before it reserves a head, then holds later sends until settlement.
The writer folds each keeper packet's changes over its previous staged roots and settles the packet before reserving the next, so a failed suffix cannot change the roots of an acknowledged prefix.
A group whose later appends wait for a segment roll also holds later sends.
After a failure the burst drains every later batch in flight before deciding whether it can retry.
A wholly definite suffix containing `WallAhead` increments `one_rtt_wall_ahead_retries` and raises the seat offset.
The writer ends the generation, drops all affected seals and admissions, restores the sequencer at the acknowledged prefix and discards the append authority.
After renewal, the writer prepares the rewound requests against a single new snapshot using the shared speculative memory budget.
The number of simultaneous read futures is bounded by available processors.
The writer acquires the ordered stamp after preparation and resolves any missing evidence in place.
Retry staging contributes elapsed time without charging another intake slot.
Logkeeper marks the refusing capability broken, so the writer rolls in place and completes the owed boundary before re-deciding the requests in order.
Each affected request keeps its original authority and basis checks, drops its stale reads and requires a fresh Stamp even on subsequent attempts.
Other wholly definite failures allow one resend of the prepared suffix per burst.
Any uncertain outcome requires recovery before further appends.
A wait for room in the node's shared memory has no bound and refuses no write (`writer/leave.rs`).
A shutdown, an end or a move ends it: what was not sent is withdrawn, and the command runs next.
A batch whose first keeper group landed cannot be withdrawn, so it is told as one that may be held (`SegmentLog::send_shared_until`).
A discarded speculative submit with a definitively absent append returns `Refusal.withdrawn` with `EFFECT_NOT_APPLIED` and no recorded cut.
A submit whose append may have landed returns `EFFECT_MAY_HAVE_APPLIED` and the caller resolves its retry key before re-executing.
A submission carries an admitted time window, never an instant: home's sequencer assigns the instant at grant and judges it against the window once (`time_window.rs`, `Grant::fit`), and the decision fills every acceptance-relative term from the granted instant (SHARD-v2 §6, R55).
Erases and validation-only writes stay alone between groups.

## Speculative typed reads and submits

Data advertises `typed.speculative-read`.
`ReadAt::Speculative` uses the hot single-owner seat's published `DecisionSnapshot`, including its retained suffix, under the usual typed read work and page limits.
Pool ingress can relay the read to the current seat and a speculative read never wakes a parked database.
A missing or invalidated snapshot is refused `NotSeat`.
The answer's `ReadPage.speculative` contains the generation and position.
Historical and sealed reads use their applied cuts, and speculative reads carry no seal or recorded answer evidence.
A speculative read can use keyset bounds, while a query that needs a continuation pinned to a retained cut requires an applied read.
Capture and plaintext release check the live seat, generation, floor and committed lineage masks on the caller's task.
A fresh capture masks the published rows with the committed family prefix it just read.
Release compares that exact prefix to the then-current prefix and refuses delivery if it changed.

A generation combines a fresh head incarnation with a checked counter.
Withdrawal, recovery, relevant ordered controls and new lineage erasures retire the generation.
After an interrupted append, replay folds the settled prefix once.
Recovery uses the same pipeline constructor as writer installation, capturing the applied version and recorded cut even when control frames follow the last transaction.
Both local withdrawal and replay derive the next log position from the later of the head version and the highest durable decision.
A rebuild or a writer restart gives the new head a fresh incarnation even when it starts from the same applied cut.
Data binds Submit to the ordered writer independently of the speculative snapshot, so a retry can reach its receipt even when the snapshot is absent.
The writer first compares the authenticated key to the retained receipt or joins the same key's pending decision.
For fresh work it compares `SubmitRequest.basis_generation` to the live generation after refresh and before assigning a position.
A mismatch returns `GenerationEnded` with effect `MAY_HAVE_APPLIED` and leaves the log and other decisions unchanged.
If routing or receipt lookup cannot settle the key, the refusal preserves its typed reason and leaves the effect indeterminate.
A valid basis read at position `s` precedes its write's decision position, and `Applied` implies durability of the prefix through that basis.
Write-free validation uses an applied cut and accepts no speculative basis.
A fresh epoch-bound submit rechecks the writer scope at the ordered decision, including for erasure.

The single-owner writer emits the optional `SubmitReply.decided` frame only after publishing a speculative head containing the decision.
For a serial erase, this publication follows its append and lineage ledger settlement.
`Decided { generation, position }` is advisory progress.
A subsequent read proves visibility of the decision when `ReadPage.speculative` carries the same generation and a position at or above the decided position.
The terminal reply can still report a withdrawal or an unknown outcome and retains its existing durability and receipt semantics.
A replayed receipt or a write-free validation has no new staged position.
The snapshot and its generation exist only with the hot writer, and parking releases them.

## Expired typed rows

The single owner uses the committed R48 deadline order to nominate one page through the keepers' witnessed lower bound (R69).
Each page is an ordered typed system batch with the assigned-time and visibility rechecks in [transaction.md](transaction.md).
An applied page retires its exact nominations under the append reservation.
A page that validates without an append retires those nominations by comparing the current seat's head.
New arms can advance the writer's timer, and unrelated head changes leave it alone.
A retired deadline can leave an earlier wake, at which the timer takes its new value from the index.
A settled park can pass the timer to the cell, and a newly seated writer reads the first deadline directly from the committed index.
First admission of an unindexed history and a fork or restore seed the index once from the folded expiry entries at the admitted cut.

## Fencing and staging

The writer reacts to `log`'s segment `Fenced` refusal by tearing down and re-waking rather than rolling in place.
The seat's cell write fence refuses the same way when the cell no longer admits the process's build ([control-plane.md](control-plane.md#store-admission)).
Every send takes the fence's current ceiling beside the bound its members' decisions need, so a batch sent again takes a new one.
A `WallAhead` refusal from a member's own bound makes the writer decide the group again, and one from the fence's ceiling alone is retried once as an ordinary definite refusal.
Cold park archives the seated segment's Exact evidence through the proposed cut while Logkeeper still serves its committed frames.
The writer then invalidates the segment lease before requesting the keeper fence and returns a park for sealing only when the recovered end matches that cut.
Staged rows preserve IID multiset order until flushed by byte or age threshold into L0 tries.
Assigned commit times are strictly monotonic, at least `witnessed_hi`, and never before the `as_of` of a census that answered while the database was parked.
The writer reads that fence once when it opens, after the head names it, and does not open if it cannot be read.
The census moment of a batch starts at the one of its predecessor and at the lower time bound that the log has witnessed (`DbHead::census_floor`).
An anchored peer request passes the seated node's placement check before entering its writer's queue.
The writer checks the forwarded epoch at dequeue and decides under the caller's admitted visibility.
Anchored receipt status reads the seated writer's fresh cut, and a forwarded erase still settles home's erase ledger before ingress releases its receipt.

### Seat lifecycle

The seat this database opened has one lifecycle, `SeatPhase` (`pipeline/seat.rs`), state the writer task (an Active Object) owns and publishes after every command.
The cell's node residency reads it only through `SeatOccupancy` in the published `WriterStatus`: `Occupied(epoch)` while a writer serves or recovers, `HandedOff` after the writer's own handoff or a quarantine, `Vacated` otherwise.
No process asks a writer for its own handoff (`SeatLifecycle::adapter_handoff`): only tests call it, to end an epoch.
A panic that ends the writer's actor closes the status channel, so `WriterHandle::status` reads `Vacated` unless a handoff was published; `ActorDeath` wakes the residency, whose next visit releases the seat.
`SeatOccupancy::holds` and `SeatOccupancy::releases` are the two residency verdicts; the cell keeps no predicate of its own over the serving role.
Every failure on the seat withdraws the writer (to `Vacated` or `HandedOff`) or leaves it recovering with its background retry armed, so a held seat is serving, retrying, redirecting or released (`spec/writer.allium` Seat lifecycle, `RTDB.Writer.SeatRoll`).
A recovery that goes on failing is told: `recovery/lasting.rs` counts `rtdb_recovery_refused_total` at once for a refusal that does not pass by itself, and after a minute for any other or for a writer that hangs while it recovers, and again each minute. The minute counts from the moment the writer stops deciding, and a timer beside its turns asks. A recovery alone ends nothing: only a minute of work after it lets the next failure count as a new one. `WriterStatus::recovery_refused` and `AttachmentHealth::WritesStopped` then show the refusal, and a write or a request that waits for a cut (Stage, Publish, Abandon, a park, a fork) that finds no serving writer hears `rtdb.writer/writes-stopped` with the code of that refusal (`recovery::told_why`). That is a Busy refusal and no route refusal, which would send its caller elsewhere. Each act that frees log space (cut, publication, roll, drop, probe) is judged by the same rule (`recovery/space.rs`): `rtdb_log_space_refused_total` counts it, and a write that a full log refuses then hears `rtdb.writer/writes-stopped` too. The timer judges one that does not end. A refusal is over once nothing is left for its act to do (`lasting::stands`), whichever path of the writer did the work.

### Staged publication

No RPC reaches Stage, Publish or Abandon any more. The queue and the directory below stand until [their own cut](bijection-boundary-endgame.md#one-submit-for-every-batch).
`rtdb_writer_index::publication::directory::Directory` prepares an immutable staging root with keyed part references, unit custody and a stock balance.
A Stage compares the expected digest at the named placement cell range and part name under its authenticated publication key.
The directory charges the canonical part address, body and retained metadata, admitting only the increase against available staging stock.
The writer checks the publication key at the install predecessor and orders an exact `StagingRootEdit` that installs the new root and balance together.
A same-body Stage returns the held digest and manifest once the writer has checked that the key is still open.
Abandon compares the exact manifest and installs its released byte count and stock decrease in the same root edit.
Replay applies the root edit against its exact predecessor independently of the current stock limit.
It leaves the row cut at the preceding transaction.
The catalog checkpoint retains the directory reference and the balance across log trim.
A fork starts without the parent's pending publications, and restore drops the pending directory of the restored database.
A terminal decision requires the exact manifest and orders the parts by their placement cell span and name.
Publish takes one optional final part.
Its guards and selected mutations, including an erase, join the same decision as the staged parts.
The receipt binds the final part so retrying the same publication key with a different part conflicts.
`rtdb_tx::publication::PartKey.cell` holds a `PartCell` covering the rows of either arm and of condition adds.
The R57 placement map resolves those cells to their current owners for handoff and Xact.
The home cell is explicit and unsplit.
`WriterHandle::stage_publication_part` seals the part's stored body on the caller's task, so its decode does not hold the actor.
`WriterHandle` queues Stage, Publish and Abandon between append groups and after any in-flight flush cut.
The actor's `WriterCore` checks the database, writer epoch and grant before opening the directory or consulting a terminal receipt.
It orders the edits produced by the passive `Directory`.
The directory stores small part references in its keyed copy-on-write tree and keeps bodies in separate bounded pages through an allocated-page store.
The same staging root orders a reverse index from protected unit digests to the directory addresses of staged bodies.
Replacement and settlement change both trees and the charge in the same root edit.
Condition adds that can create a protected counter contribute its unit digests before Stage.
`Part::validate_stage` derives the units from both arms and from condition counter creations.
Each bound put adds its sealed proposals to its explicit attachments for closure admission.
The directory indexes those same proposal digests for removal and key retirement.
Publish judges the selected binding at its ordered predecessor.
The submitted unit names stay local to typed closure refusals.
`Directory::discard_closed_units` prepares the staged-part removal for an R56 scoped-erase participant at its grant.
It confirms each reverse-index hit against the authenticated directory leaf without opening the staged payload.
Each matched part releases its charge and all of its custody entries once, even when the scope closes several of its units.
The participant installs the edit with the closure and retains the returned payload references for purge.
A joint decision checks the exact manifest and verifies each opened part against its committed digest and length.
On the single-log writer, a staged leg can carry a keeper-time deadline up to thirty seconds ahead.
Renewal orders a new deadline on the authenticated leaf before the existing lease lapses and preserves the body digest and manifest.
Every staged part has a lease of at most thirty seconds, and a Stage without one is refused.
The common transaction decision checks the earliest authenticated deadline against its assigned keeper commit time before resolving any effects.
An identical retry that has a retained receipt answers that receipt before consulting staging.
An expired lease prevents settlement by Publish, and Abandon can still release the expired part's bytes and custody.
A grant at or past the cutoff appends an empty frame and the edit is refused as a lapsed lease.
A Publish across owners carries the earliest deadline of every owner's part into its one decision, so it is refused unless its grant lies before all of them.
A handoff carries a part's lease with its leaf.
Each flush discards the publications with a part whose deadline the keepers' lower bound has reached, and so does a Stage that finds no room.
It rechecks the cell span against the declarations in the corresponding arm before handing off the combined submission.
Each single-log Stage can authenticate a checked change prefix for public, non-expiring `Unchanged` guards.
Typed `Unchanged` and witnessed guards compare the transaction versions of row and definition writes against their basis, including writes at the basis's system time.
The evaluation clock still determines whether a row has expired.
Stage can also certify a public, non-expiring `Absent` range whose local table definition is already held.
For a certified range, Publish reads only current versions of keys changed since Stage.
It evaluates the ordinary range if the checked prefix loses its table definition, mask, retained basis or restore continuity.
The directory charges its version, erasure admission and guard positions along with the part.
At Publish the change scan selects only candidate keys changed since the staged predecessor, while their before-images still come from the original guard basis and obey its retention window.
When erasure admission, table definition, restore or visibility invalidates the prefix, the writer judges the full guard.
The single-log writer allocates immutable sealed units and records their log-tail claims before uploading them.
It publishes the allocation keyring before ordering a staging-root transition.
The claims protect an acknowledged staging edit through writer change until a checkpoint can take over reachability.
Before uploading a protected page, the writer records its assigned seal and writer epoch in the staged-payload custody ledger.
The custody record names the allocation, its key and the units it protects.
It survives any failure between allocation, upload and ordering.
Once the custody of every protected page of a Stage is recorded, the writer reads the lineage's ledgers again and uploads the pages only if the Stage's units are still open.
An erase job reads custody after its erase's mark is published, so it sees the Stage's custody or the Stage sees the erase.
A Stage refused for a closed unit retires its payload keys before it answers.
After an applied directory transition, the single-log writer uses the authenticated directory to identify currently held protected allocations without reading any body.
It punctures absent allocations through its own writer epoch and releases custody only after both regions record the puncture or the entire keyring's retirement.
A successor writer and reclaim passes retry remaining custody.
An ordered local unit erase or inherited family resolution removes affected parts and settles their keys before the ledger mark advances.
On the single-log writer, `WriterCore::publish_publication` judges that assembled write at its ordered predecessor.
An applied publication records its staging release in the same transaction as its receipt and row effects, including when its branch leaves the rows unchanged.
Abandon, erase and restore record their dispositions and exact stock releases with the root edit.
Restore clears pending parts and preserves the release ledger.
A retained release answers from its original cut if that cut survives restore.
The common receipt window applies, and expired evidence remains as a tombstone.
The writer consults the durable receipt before opening a directory for Publish and refuses further staging under a completed key while that receipt is retained.
Abandon records the exact manifest and released bytes in a receipt tree under the same ordered staging root edit.
A retained receipt lets Abandon answer after a writer change without opening the released bodies or changing the visible cut.
The retention interval uses the configured adapter receipt limit and readable history window, measured against keeper-witnessed time.
Later staging edits prune expired receipt entries in bounded pages.
An assertion refusal leaves the publication open.
The deployment configures the database's durable staging stock at `DatabaseOpener::with_staging_stock`, with a default of 64 MiB per database.
The hosted Stage command gets this limit from the ordered writer and checks the growth before allocating part pages.
Stage and Abandon confirm the same database, writer epoch and grant again before installing their root edits after page I/O.
For a protected Stage the single-log writer judges unit closure both before writing its body and at root installation.
The first decision records the database erase mark, folded closure copies above it, and the observed lineage mark in the authenticated descriptor.
Each check uses the typed transaction's closure predicate at the durable head, with fresh lineage masks and the folded closure markers.
The publication path still needs authenticated replay for effects wider than one transaction frame and reusable evidence for the other guard forms.

## A root object that does not open

A writer that takes a `Hot` head opens from the newest root object that the register supplies (`newest_replay_base`).
If that object does not open, the walk passes it over and takes the next root whose files are still kept: one that the register holds, or the birth root while no root is published or where the birth was empty.
The walk then proves each step of the log from there to the head. Every acknowledged record is in the log above the older root, so none is lost.
The writer counts `rtdb_root_object_damaged_total`, and it cuts a new root in the place of the damaged one. Nobody has to act.

Four states hold nothing else that answers:

- The database is parked, and the object of the root that its head names is damaged. The head holds the digest of that root and none of its bytes, so nothing can be stored again from it. The park released every older root and dropped the log below. The wake is refused with `rtdb/root-damaged` before it seals, and only the same bytes under the same name open the database again: a version of the bucket or the recovery copy can give them. A database that is parked for long rests on this one object, and this is a limit of its durability.
- The database was parked and woken, and the object of the root it was parked on was damaged after the wake. The park released every older root and dropped the log below that root.
- The database has published no root, and its birth object is damaged. The log states the class and the signed terms of the birth, but not its window, its census or the closures it inherited.
- The log has rolled, and no root has followed the boundary root yet. That root lies at the end of the older segment, and its publication drops that segment at once. The same holds while that drop is under way or stopped partway: an older root no longer reaches the log. An idle database stays in this state until its next flush that publishes a root. After that root, the register keeps the boundary root beside it, and either one answers for the other.

Outside these states one damaged object leaves no gap.
A drop ends at the newest root's position or below, and always at the end of a segment where the register holds a root (`drop_through`). It reads the newest root whole before the first key goes.
So the log keeps every record above two roots, the newest one and the one at its floor, and either answers for the other.
An older root stays in the register from the first destroyed key until the drop is done, and its own records can be gone then. The search takes it only when both of the others are damaged, and the open is then refused.
That refusal is no loss: the log still holds the `RootPublish` of the newest root, and the catalog that it names holds every row.
A replay whose next record is gone starts again at that publication (`Committed::read_prefix`), so a reader that opens from the older root answers with every record, and it refuses where the log joins no root.
Only a writer needs the object itself, for the proof that it serves what it opened from.
The register keeps the older root during a drop on purpose. Releasing it before the first key would save no refusal, and a drop that stopped there would leave one root where the whole log still gives two.
The archive of sealed segments does not fill such a gap: it holds batch seals and frame openings, and no rows.

The third state is routine, and it stays as it is.
Keeping the older segment until the next root would close it, but the segment holds the log copy of every row erased in it, and that copy has to go with the roll.
A second root right after the boundary root would close it too, at the cost of one more root object for each roll. Nothing does that today.

There the open is refused with `rtdb/root-damaged`, and each attempt counts the same series. The alert is `RtdbRootObjectDamaged`, and the log line names the database and the object.
A read of such a database is refused in the same way. The log still holds every record after the damaged root.

An operator does this, as read in the code and not tried:

1. Do not delete the database or its log, and do not declare a loss: a declared loss needs the same object and ends the log for good.
2. Put the object back under the same name and with the same bytes, from a version of the bucket or from another copy. An object with other bytes is refused, because it carries its own digest. The next attempt opens the database, with every acknowledged record.
3. If no copy of the object is left, restore the database from its latest regional recovery image. That loses the records after the image. A fork that has published no root can instead be made again from its parent, without its own writes.

## The look before a seal

A seal replaces the head. A node that seals first and reads afterwards can take a database that it cannot open, and it can take the last copy of a genesis away.
So `Seats::seat` reads first (`SeatLifecycle::look`), with the head as it stands: the root under this build's schemas, every genesis from the head's segment down to that root, and each record that a quorum holds.
Only then does it seal, over exactly that head. The open goes on from the prefix that was read, so a failover reads the log once and then only what the old writer still added.
A `Way` is the proof of such a look, and `Seats::seal_hot` takes one for every seal.
A wake that is refused because the old writer still speaks keeps its look for the next try over the same head version (`KeptLook`), and drops it when it ends.

A refusal leaves the head unchanged, so a later try, another node or another build can still open the database:

- `rtdb/genesis-missing`: no keeper answers with a genesis on the way, or the head holds the last copy of one and no root covers the records below it.
- `rtdb/segment-forgotten`: the keepers have forgotten the head's segment, so no quorum can fence it. No tool repairs it. The head has to be kept, and the developers have to be asked.
- `rtdb.history/behind-schema`: this build does not read a schema that the database has admitted.
- Any other error, such as a silent keeper or a bucket that does not answer. The caller tries again after a pause.

The seals that open nobody, for a Drop (`seal_unopened`) and for the fence of a writer that is gone (`seal_absent`), need no root that this build decodes. They ask only whether the head may be replaced (`Way::unopened`).

The pinned Logkeeper gives up an empty copy after `segment_expiry_secs`, also where it is the only way to records that no root covers.
Takeovers that stop before their first record for that long therefore end in the refusal. `EMPTY_COPY_EXPIRES` in `seats/look_tests.rs` states this, and the pin that keeps such a copy turns it to `false`.

A gap below an empty expired segment can be repaired exactly as long as the head still names that segment, and not after its successor replaced it, so this look is what keeps such a head repairable.
From Logkeeper `d04e28ff0` on, expiry no longer leaves such a gap. The pinned revision is older.

`DatabaseOpener::writerless_boundary` could put a root under such a head without a writer, and nothing uses it for that.
It opens a reader at the end that the head's genesis records, replays the sealed predecessor exactly to that end, and certifies the root with the fence that the genesis carries (`Checkpoint::boundary`).
It reads nothing of the head's segment and appends nothing, so it works even where the keepers have forgotten that segment.
It publishes under the epoch of the head's own segment, so it fences no writer that still runs. The register holds its files from the staging on and keeps the first root that covers the position, and a later root of that writer refuses this one.
It writes the whole database again (`Selection::Whole`), which is why a seat does not do it.

## Where a removal can stop

Each row names a crash between two durable steps, and what the next writer opens from.
The table is read from the code. Only the rows that name a test have one, and no test was run for this table.
`an_act_that_stops_after_any_durable_step_loses_no_row_and_no_receipt` stops a flush, a roll, a drop, a park, a wake, a restore, a floor raise and a pass of the collector at each write of the bucket and each append in turn, and at one unanswered call of the log of each kind.
It opens the database again after each stop and compares the visible rows and the receipts.
`a_drop_that_stops_between_any_two_record_keys_loses_no_row_and_no_receipt` stops a drop before each record key of its segment.
The collector's pass runs behind the same fault (`Cell::faulted_passes`), and each deletion counts as a write.
A pass over a live database deletes no key series, only the disposal of an ended one does.
`a_disposal_that_stops_between_any_two_key_series_is_finished_by_the_next_passes` stops that disposal before each key in turn.
The collection that a writer starts inside another act still runs past the fault.

| Removal | It stops after | What stands | Does a writer open |
|---|---|---|---|
| Flush | the root object is stored, before its `RootPublish` | The register holds the root as pending. | Yes, from the root before it and the log. A pending root is not supplied. |
| Flush | `RootPublish`, before `RootCovered` or the register edit | The log publishes the root and the register does not select it. | Yes, from the root before it. The replay finishes the publication. |
| Roll | the new segment is installed, before the boundary root | The older segment is the tail. | Yes. The older segment goes only below a registered root. |
| Roll | the boundary root is registered, before the older segment goes | Both answer. | Yes. The next drop pass takes the segment. |
| Segment drop | some record keys are destroyed, oldest first | The log begins inside a segment, at a position where no root is kept. | Yes, from the newest root (`a_log_whose_drop_stopped_between_two_records_opens_from_its_newest_root`). If that root is damaged as well, the root at the end of the dropped segments answers. Where that is the same root, an older one cannot reach the log, and the open is refused with `rtdb/root-damaged` (`a_drop_that_stopped_under_a_damaged_root_is_refused_until_its_object_is_put_back`). |
| Segment drop | every record key, before the journal row | As above, with the segment's own key still live. | Yes. The drop repeats, and destroying a key again changes nothing. |
| Segment drop | the journal row, before the segment's key | The row names a send. | Yes. The drop is sent again under the root registered now. |
| Segment drop | the key in one region | The key is unsettled. | Yes. The walk records the drop as owed, and a later pass follows the tombstone to the other region. |
| Segment drop | the key in both regions, before the row is settled | A tombstone under an open row. | Yes. The walk or the next pass settles the row. |
| Segment drop | the last key, before the register releases the older roots | The register names a root whose following records are gone. | Yes, from the newest root, or from the one at the log's floor if that is damaged. If both are damaged, the open is refused with `rtdb/root-damaged`. |
| Several segments | the drop of one of them | The older ones are gone, and the log begins at a segment. | Yes, as for a segment that stopped halfway. |
| Park | the root object, before the head's seal | The head is still open, and names no root. The object leaves with its upload claim. | Yes, by a failover. |
| Park | the seal, before the register edit | The sealed head names the object, and the root is pending. | Yes. The wake registers the seal that its genesis names. |
| Park | the register edit, before the parked segment goes | The head is `Cold`, and the segment is alive, whole or with some of its record keys destroyed. | Yes, from the parked root. The wake drops the segment or records it as owed (`a_crash_before_the_parkers_drop_leaves_the_segment_for_wake`). |
| Wake | its seal, before the writer opens | A `Hot` head over an empty segment. | Yes, from the parked root's object. |
| Failover | its seal, before the first record | A `Hot` head over an empty segment, above records that a root may not cover. | Yes, while the keepers hold the genesis of each segment down to the root ([The look before a seal](#the-look-before-a-seal)). |
| Restore of a parked database | the parked segment's drop, before the claim | The parked head. | Yes. The parked root covers the segment. |
| Restore of a parked database | its root object, before the restored head's seal | The claim stands, and an object that no head names. | Yes, once the restore is finished or withdrawn. |
| Restorable floor | the head's new floor, before the history below it goes | More history than the floor promises. | Yes. Collection takes the rest. |
| Collection | a superseded root object is closed, before its bytes go | The register still selects the newer root. | Yes. A later pass finishes the deletion. |
| Collection | the root objects, before the files that only they reach | Files that no kept root reaches. | Yes. The retirement record stays until its files are gone. |

An open that is refused for another reason, such as a bucket that does not answer, changes none of these states.

## Recovery image export

`rtdb_dr_export::image_export::Exporter::export_image` supplies the source Cell's recovery `ImageSource`.
`DatabaseOpener` implements `rtdb_tx::replay::source::ReplaySource` and keeps the reader seat alive for the scan.
Only the segment log is accessible through that seat.
It selects the newest root object that opens at or below the barrier cut, reads every catalog page and file that root reaches in plaintext, and reads the committed records above it through a reader seat of its own, so it neither stalls nor races the serving writer.
A record above the root can carry a `CatalogPublish` of a flush or compaction whose root object is not the newest at or below the cut (a pending flush's, whose root object is written after its publications); the closure ships every file such a publication names (`PublishRecord::object_names`) beside the root's, read from the store the publication committed them to, so the import's suffix fold never names a file outside the image.
The export cannot instead cut the suffix at a published root: the barrier fixes the cut, and a busy database can always have a flush in flight.
Each record keeps its keeper position, logical version, committed system time (an untimed frame keeps the time already reached) and opened record bytes, split into suffix objects of at most `SUFFIX_RECORDS` batches.
It refuses a cut above the committed position (`rtdb.writer/recovery-uncommitted`), a cut below the database's first root of its own (`rtdb.writer/recovery-unrooted`), and a cut whose records are no longer retained or whose recorded time differs (`rtdb.writer/recovery-cut-unreachable`).
The scan always reaches the record at the cut, even when the root already covers it, and refuses a cut whose record carries another writer epoch than the barrier names (`rtdb.writer/recovery-writer-epoch`), so a certified cut always belongs to the tenure that the certificate's writer key must match.
The import refuses an image whose records above its root hold an erase that the family head does not hold (`rtdb.writer/recovery-erase-unsealed`), before it writes anything.

## Runtime selection

The hosted installation runs one ordered log per database.
It writes the existing aligned formats with a single Home owner and no placement snapshot or protocol records.
The authenticated catalog supplies the admitted families, which must be readable by the base runtime before it opens the database.
Critical retired frame and record openings refuse typed before they can release data or advance the applied head.

The runtime factory is the extension boundary for future installations.
Any future scale-out must retain one ordering authority that assigns every version, with additional stores deriving their state from it.
Additional stores must never assign versions.
Row and unit addresses still use logical cells, and the standalone Home unit prefix keeps its existing encoding.

### Member firing after erasure

The writer rechecks each matching transaction in the sealed member prefix at the ordered predecessor.
It selects signed writer events for the enrolled table and place and checks their exact slots in the lineage masks before consulting authority.
This catches an erasure ordered after the handler read its input.
An unavailable prefix blocks an effect-bearing advance, while a bare consume can still pass it.

### Original receipt directory

The domain opener creates a passive reader over the original database log and confirms a fresh read before exposing the directory.
The reader keeps the confirmed log position, witnessed lower time and receipt lookup on the same applied state.
It refuses incomplete ownership coverage and projects a recorded answer under the caller's current labels.

### Cold-manifest offload publication

`WriterHandle` and `FlushWriter` accept `JobReply::ColdOffloaded` and implement `JobWriter::publish_cold_offload` through the same guarded `PublicationBasis` and `publish_derived` pipeline used for compaction publications.
Local and remote workers return one checked publication, encoded as `CatalogPublish` on the wire.
After redecision the writer checks the planning root, the current caps and erase mark, and reads back the sealed manifest.
It claims the manifest and the complete dependency set in the log tail before append.
Acknowledgement and suffix recovery both use `HeadState::with_catalog_event` to install the summary and retire the inputs.
A deferred checkpoint leaves this transition replayable.
The host enables the job only through `domainStorage.coldTier.enabled`, which defaults to false.
