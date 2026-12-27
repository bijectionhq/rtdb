# Log subsystem

Spec: [log.allium](../../spec/log.allium) · Lean namespace: `RTDB.Log` · Crates: `rtdb-log`.

## Scope and invariants

A seat proposes an inclusive append ceiling from the local wall clock plus a learned nonnegative offset and a two-millisecond margin.
The offset survives an in-place roll and rises to cover observed keeper lead, with an extra margin after a definite `WallAhead`.
Neither the host clock nor a refusal establishes witnessed time.
`SegmentLog::send_shared_with_ceiling` passes the same ceiling through every immediate, deferred and rolling send.
Logkeeper verifies the signed positions and RTDB checks quorum size, chain coverage and the greatest signed time for every physical group.
An empty or over-ceiling quorum gives `Unknown(Corrupted)`.
Only a wholly refused batch can report definite `WallAhead` with the greatest reported keeper time.
Possible acceptance or a committed prefix keeps the outcome unknown.

A keeper can replay a complete change after a lost reply.
`Seat::send_on` refines the pre-send commitments and verifies the returned packet before ordered delivery.
`Landed` advances from the requested start using the delivered ends, retaining the longest compatible covering suffix until a direct roll.
A missing reply stops the prefix even if a later signed vote names its end.
`SeatedLog::settle_prepared` checks the original packet partition once at acknowledgement and samples sending authority.
The writer derives apply charges from those same records and checks settlement again at publication.
The seat still needs authenticated packet settlement against the sending segment.
`InstalledCut::settle` judges the packet against the first successor, including a split or a different packet below the same tip.
`settlement_agrees` accepts its exclusion only for an uncertain claim.
It reads each settlement and leaves the decision to `seat/settlement.rs` `judge`, which Verus area `append_settlement` checks.
A live resumption has a separately observed frontier and must check coverage again.
An inaccessible packet leaves the opening unresolved, even if a replacement already covers its position.
The [seat](../../rust/crates/log/src/seat.rs) reports a failed settlement read separately from a failed write.
The writer preserves the refusal and the original uncertainty.
An unrecorded end permanently closes this path through retained history and withdraws the seat.
Storage denial stops automatic recovery and names the operation and object. Evidence of equivocation goes to quarantine.
The passive seat records each installed successor under the exclusive capability guard before any packet, authority or registration await.
A cancelled roll can leave the original stand without a capability.
A retry compares the observed genesis with the retained tip and accepts only that tip or its direct continuation.
The next writer authenticates the whole path through `InstalledCut::from_writer`.
Its first cut supplies both packet settlement and the returned end.
Only publication transfers those edges to the stand tail and clears the pending path.
This custody lasts for the seat lifetime and cannot replace a missing head or authenticate a skipped edge.

Logkeeper checks the header, signatures, distinct membership and quorum for each segment clock round.
A live call measures the request and hands the reply to `Stamps::verify_stamp_reply`.
RTDB checks the positions against its committed chain before an idle Beacon can advance the shared clock.
Replay uses Logkeeper's retained trust and offline bounds.
To report conflicting histories, RTDB can ask `Stamps::verify_round_members_kept` to authenticate positions even if the clocks disagree.

A seated log can prepare a verified interval without advancing the shared keeper clock.
Each stand owns a witness monitor that runs on the callers’ tasks.
An idle caller takes the round mutex immediately and challenges for itself.
During a round, each arriving caller holds one strong reference to a shared waiting room.
The monitor holds only a weak reference, so cancellation before closure removes that subscription.
The room’s `OnceCell` elects one caller to acquire the round mutex, detach the room under the admission lock and count its members before challenging.
Only those members can read the verified bounds or error, and each successful caller constructs its own interval.
Dropping the round guard releases the mutex, and cancellation during initialization lets another member retry without reopening the closed room.
A roll or tail trim publishes a fresh monitor, and withdrawal fences the issuing stand.

A closed refresh group requests its fixed number of subscriptions directly with one challenge.
The finite iterator yields a separate non-cloneable interval for each subscriber and cannot be extended.
The interval holds a weak reference to its issuing stand and can be consumed only once.
Consumption checks stand identity, fencing and uncertainty before advancing the monotone lower bound.
An interval that no longer covers the lower bound is discarded.

`rtdb-log` owns ordered database segment operations, witnessed keeper time (`KeeperTime`), sealed frame headers, evidence verification, head feeds, declared loss (`lost_end`), restorable floor publication, and terminal records over the `LogContract` premise.
`rtdb-frame-evidence` shares writer signature, span and chain checks between native log operations and clients.
Keeper checkpoint recovery selects a local WAL suffix and preserves its order under the storage assumptions in Logkeeper SPEC.
A successful reopen gives no evidence that RTDB published a catalog.
For handover and declared loss, `durable_roots::select_image` compares the catalog digest and its publication position against the requested cut before preferring a publisher.
Only decimal publisher names in the u64 writer epoch range enter this order.
An object certified at 4 carrying a catalog from 3 can still answer its own checkpoint lookup.
It cannot cover a registration at 4 even if the top page digest is unchanged.
An installed seal independently fixes the root bytes, so the selected object must also pass the catalog comparison.
RTDB owns its roots, and Logkeeper names a root by an opaque digest that it never reads.
`ProvenRoot` is the proof that the object of a root is stored, for one database and one cut, and only a read of that object makes one.
A checkpoint is confirmed, and a log is opened or woken on a root, only with that proof.
The passive domain root source serves exact reference hits from its bounded cache.
On a miss it admits up to sixteen caller-owned reads, each with a ten-second deadline per attempt and one retry for timeouts or retryable outages.
A completed miss is `NotFound`, and an object that differs is `Corrupted`. A head holds no root bytes that could stand in for the object.
So a parked database whose only root object is damaged can't be repaired from its head ([writer](writer.md#a-root-object-that-does-not-open)).
The root object has layout 24, and the frame around a stored root has format 3. A build refuses every other number by name and decodes no older one.
Cancellation drops the future and releases its permit, and saturation reports unavailability.
The request retains its verifier through completion and checks the independently decoded basis, including declared loss.
The basis is RTDB's own `RootBasis`: empty, a checkpoint, a fork of a parent, or lost under a loss certificate.
The history checkpoint binder checks the database, epoch, cut and chain, while native fence evidence verifies the bound checkpoint against trusted keeper identities.
A live point obtains one validated Logkeeper commitment vector and asks for one record at the requested LSN.
For n commitments the vector contains 32n digest bytes plus the seal, before framing.
Logkeeper still asks each contacted keeper for up to the committed remainder clipped to max(page size, 4096) and verifies the returned records, starting chain, covering seals and any partial packet prefix.
Byte caps, racing keepers and retries affect actual transfer.
Fenced certification keeps its own suffix walk.
Backwards clock scans reuse a packet only within the same segment and certification scope.
RTDB decodes one stored envelope and retains one path (8-byte index, one count byte and 32 bytes per sibling, at most 12 siblings) plus opening and witness.
A pack has no path table, so a cut reads the header, genesis, index, seal window, packet offsets and all packet openings before constructing one path.
Whole seal history still binds every opening and emits all paths.
The passive `SealedFrames` owns the witness and ordered paths together until consumption.
`PlainBatch::new` checks the signed count and root, and `PlainBatch::paths` iterates exactly the commitment indices.
Only an immutable slice is exposed while the packet claim exists.
This lets terminal certification rely on that count while still checking chain adjacency, the terminal bound and every positioned proof.
The tree costs linear hashing once per packet, with logarithmic path copying per emitted proof.
No keyless operation recovers erased business bytes or upgrades a compatible later signature into an earlier acknowledgement.
An active nomination can outlive two rollovers.
Only an unpinned puncture may consult a new checked head and walk back through independently verified fences.
The final link can use the nominated genesis after its own segment has disappeared.
If an intermediate genesis is gone, its retirement proves nothing about an earlier nomination.
A verified Cold checkpoint can establish the end of its own issuing segment.
Release also requires positive regional retirement of the exact key.
A miss can race pack publication, so the caller may look again after release and must match the nominated genesis.
Pinned observations, explicit loss and service errors never take this route.
For parked retirement the writer builds the pack before sealing, then stores the matching Cold image and registers it.
A head alone does not establish that the object is readable.
Seal pack headers, archive ranges and page cursors carry `Lsn` across the log, unit store, writer and lifecycle ports.
The pack decoder derives object byte ranges from those LSNs and the encoded opening index.
The `logkeeper-contract` entry in [Cargo.lock](../../Cargo.lock) selects the release whose `docs/endgame/CONTRACT.md` defines the admitted contract and formats.
Every genesis and segment header commits to its storage domain.
Each node holds one Logkeeper client whose pool identity carries the domain from its `PoolDomain` record.
The domain is also the key home's scope and is immutable for a database.
Pool and database handles expose their address, verifier, clock and limits through a shared read-only binding.
Moving pools consumes a handle through `routed_to` and removes local keeper and append authority.
Public head observations bypass the task's private seal observation.
An explicit withdrawal can cancel only the matching preparation before admission.
After admission, the normal exclusion proof still governs reclamation.

An ended-node settlement retains the original refusal through the plan.
A permanent refusal stops even a give-up plan and reports an incident immediately.
The worker keeps the row and waits for a new assignment turn or a changed operator decision before trying that node again.
A timeout or retryable failure leaves cleanup pending, and a live writer can finish without raising an incident.
The ordinary branch of `start_node` calls `LogkeeperLogs::start_retirements` on the cached tier client at every startup.
Followers and stateless analytical readers share construction without starting this service.
The worker reconstructs database identities from bounded primary key names, including when a provisioned cursor is unreadable.
The passive `ScopedHeadRegisters` adapter checks the bound domain and routes the 16-byte discovery position directly to the conditional object store under the existing domain annex grant.
This position can exist before any head, independently of per-database sweep cursors.
A matching advance follows a bounded turn for the discovered database or an empty suffix, so successive owners can rotate even when earlier wakes would otherwise consume every tenure.
Repeated loss before installation can still starve later databases, and a timed-out turn can leave all key work outstanding.
A segment retirement follows the original primary tombstone even after a split.
The host cannot start a live deletion through this operation.
The [database log](../../rust/crates/log/src/database_scope.rs) takes bounded two-region inventory from the same domain-bound segment keys that delete, observe and follow.
An unavailable inventory cannot certify a sweep. A page containing only retired keys can still have a continuation.
Logkeeper checks both regions before initiating a retirement, including at a missing name.
This keeps a secondary-only tombstone visible as divergence and lets a primary-only tombstone resume with its own failure cause.
The database log reobserves both buckets before handing the acknowledgement to reclamation.
Logkeeper validates raw segment names before suppressing paired tombstones and owns the mapping from observation errors to typed refusals.
RTDB preserves a permanent refusal across failed follows and cursor races. A changed scope ends a sweep. A failed observation of the same scope reports the failure.
Hosted pool logs and node claim readers take their evidence verifier from the bound client.
The client and head register must agree before the host can register either log of a departed node.
One head at `head/<domain>/<hh>/<db:032x>` holds the authoritative pool and writer.
A destination node pulls a move with one conditional swap.
Logkeeper supports a direct Hot move, but RTDB admits only a Cold move.
For a Hot source, the [leaving seat](../../rust/crates/cell/src/lifecycle/seats/leave_run.rs) first parks and fences the writer at the source.
The [scoped register](../../rust/crates/log/src/scoped_head.rs) requires the same Cold image, annex and feed identity at adoption.
This keeps every direct segment predecessor in the same pool. A chain can cross a pool boundary through a checkpoint.
RTDB supplies the configured zones, bucket count, hint store and clock to `logkeeper::KeeperDirectory`.
Placement and mTLS discovery share the directory’s expiry clock and learned addresses.
A refresh preserves the register’s typed failure until RTDB maps it to a log refusal.
The directory learns canonical IPv6 endpoint sets from `logkeeper/keeper-hint/v11` and resolves a keeper by its identity.
A segment placed on hinted keepers names the build admission generation read from `hint/<cell>/_admission` when it is created.
Keepers provision that record at their first start, and placement by hints fails while it is missing.
The directory walks each configured zone's `logkeeper/hint-bucket/v2` trie only through children a parent names, and caches those splits per node.
A missing, denied or undecodable named bucket fails the whole refresh; the node keeps the placement it last read.
Member lookup reads only the walk to the keeper's leaf, never its presence object.
The directory also holds the cell's one `AdmissionReader` over `hint/<cell>/_admission`, the record of the keeper builds that may commit.
Each seal that installs a segment reads that record again.
A failed read places nothing: the node uses neither generation 0 nor an earlier reading.
A keeper that read only an earlier generation refuses the genesis `AdmissionMoved`, and Logkeeper retries it with a new reading.
The genesis also names the node's quiet window (`quiet_ms`, log format 33).
A keeper with a shorter window refuses to create the segment, and the seal answers `FormatUnsupported`.
The writer judges its head lease with at most the named window, every member waits at least that long before it fences, and a declared loss waits at least that long.
So the nodes, the keepers and the node that declares a loss need not hold equal values for one writer to exclude the next.
After a keeper build is removed, an informed keeper refuses further appends on a segment named before the removal.
When every member refused it for that reason, the append ends as definite `Expired`, and the seat rolls or the writer recovers at the same position.
When a member may hold the batch, the outcome is unknown and is settled like any lost acknowledgement.
This record says which keepers commit; which RTDB builds write is Control's separate [store admission](control-plane.md#store-admission).
The Logkeeper transport dials IPv6 and matches the keeper's certificate to the ID and zone in calls addressed to genesis members.
The keeper derives its placement, hint zone and genesis admission from the same certificate.
The disk and SimDisk in-process ports use the same immutable `KeeperPublicKeys::routes` lookup.
Those test credentials exercise routing and store replacement without exercising a network handshake.
The tier compares the full writer duration to the keeper configuration in whole milliseconds.
Truncating a longer writer duration would extend its lease past the configured window.

For scoped declared loss, `LossRecord::checked_segment` reopens the terminal control against the installed End.
Root release, successor seating and terminal collection require the selected Hot round, signed genesis, ordered stores and covered predecessor.
Two Hot installs can share a database and keeper IDs while naming different keys.
An unavailable control withholds these actions without reversing the recorded loss.
A writer signs the canonical Logkeeper binding with the node identity its keeper port presents.
Keepers verify the writer binding before storing a genesis and RTDB checks it before using the writer node in head or history evidence.
Logkeeper's typed locators supply the head census, its own annex keys and the IAM paths.
RTDB keys the objects that it keeps beside a head under `registers/rtdb/keepers/<domain>/<database>/`. The key names no pool, so a move keeps them. They lie in the cell's registers and not in the bucket that holds the heads.
RTDB creates the tagged seal preparation object before publishing the database's create-only head.
The scoped head register is RTDB's Logkeeper `HeadRegister`: every head read and seal of a client passes its judge, and the plain object store below it is never handed to a client as a register.
`SegmentReads::quorum_fence` gives a read-only, offline-verifiable proof that a quorum of a segment's members is fenced; RTDB acts only on a certified proof that it verifies again where it is used.
Hosted discovery is initialized with regional Availability Zone IDs, so it reads the prefixes written by those keepers.
Keepers provision the initial directory head and zone root with create-only writes.
An HTTP 403 is a typed storage denial, including when a client reads an unprovisioned zone under a policy that cannot list the hint namespace.
RTDB reports Logkeeper's `StorageDenied` with the same `rtdb.storage/permission-denied` code as its own store's denial, carrying the operation and object; it is never retried.
The feed-key lookup and cut certification hand an RTDB store denial back to Logkeeper as `RegisterError::Denied`, so it never folds into a retried `Unreachable`.
Observing a segment key and following its retirement preserve the same error categories. A failed secondary follow leaves the retirement pending, even when the error requires operator action.
When reopening served logs or recording an ended node, RTDB budgets four waits on the supplied clock and as much total sleep as four whole quiet windows of the cell need (`Silence`: four times `fence_retry_after_with_rate` of `quietMs`).
Logkeeper's `fence_retry_after_with_rate` includes the configured clock rate and its own lease floor.
If the full delay cannot fit, RTDB returns the refusal.
The fence verifier counts only replies whose certified zone matches the corresponding genesis member.
Legacy AZ-name rosters cannot be opened as hosted segments or validated from archived fence replies.
An ambiguous scoped head write is accepted on exact readback of its stored bytes, including RTDB's annex and operation metadata.
Logkeeper's sole seal entry takes a digest-bound `SealEnvelope` whose CAS selects the transition and exact annex at one predecessor version.
RTDB reaches that entry only through `HeadActs::replace`, whose `Route` names why the head is replaced, refuses a transition of another route before anything is sent, and alone adds the held batch or the roll source.
The writer's own roll goes through `DatabaseLog::reseal`, which uses Logkeeper's `Writer::reseal` unless the head reserves a row-deadline append.
The digest binds the optional source segment for a same-writer roll and one optional register input.
The first byte of the register input says whether it is a private Restore turn or the control that a Move consumes, and a Move control fits only a `Next::Move`.
The seal's predecessor read, conditional write and lost-CAS readback carry the same envelope.
Restore segment operations have a database-bound read view on the same keeper and writer state, and their writer reseals carry both inputs.
Resume reopens the preparation under the exact envelope's digest.
Annex-only writes use the ordinary handle.
A lost CAS reads back the head and returns its refusal, allowing an ordinary caller to reprepare only after checking an annex-only move on the same logical seal.
A seal whose reply was lost is settled by the head read after it, never answered as a refusal: `rtdb_cell::decide::after_unknown_seal` resends only from the expected version and counts an End as landed only at the next version when the head records its ending.
`rtdb_cell::lifecycle::pool_heads::seal_end` is the one End settlement for drops, terminal decisions, splits and declared losses, and accepts a landed End only when the head selects the envelope it sent.
Writer reseal refuses Busy after sixteen annex-only displacements without installing a successor and keeps the writer only when no fence or genesis request was sent.
RTDB stages each Park cut create-only within the database's tagged preparation object, at an address bound to the predecessor, root, position, chain, annex and Restore input.
The register opens that exact cut and publishes it with the Cold head.
A head and a Park preparation use one cut codec.
The first octet is 128 plus the number of eight-byte payload words.
A frame digest takes four words, the pending pair of position and signed time takes two, and a recorded signed time takes one.
The sum identifies which of the three fields occur, in that order.
The head record or attached birth begins at the next byte.
A reader rejects any other descriptor or a short field.
Park clears every field at position zero, refuses a pending time at any other position and admits an attached birth only on a private cut with a frame digest.
Resume retains the selected standing through an explicit annex on the Cold-to-Hot seal.
The register checks its immutable preparation at the envelope digest and confirms the Hot genesis against the selected Cold head.
A prepared Home move binds its selected control digest to the exact predecessor in the seal envelope.
The register compares that digest with the selected Move control in the predecessor's annex.
The conditional write preserves the annex, Cold image and feed key, and authorizes the destination pool.
The preparation object's compare-and-swap removes entries whose version is strictly before the predecessor of a published seal and advances its retirement watermark.
A private restore uses its published base for this bound until it exposes its working head.
After exposure, the closed claim can have no further private readback.
Its retirement cutoff is the exposed version, preserving any preparations for a new public seal at that version.
A failed cleanup can retain old preparations until a later seal advances the cutoff.
The census lists the head prefix of Logkeeper's registers bucket.
Preparations, the members of installed segments, held votes and retained content-addressed evidence are RTDB's, and live below `registers/rtdb/keepers/<domain>/<database>/` in RTDB's registers bucket.
Evidence is create-only: the bucket refuses its replacement.
The [production pool handle](../../rust/crates/log/src/database_scope.rs) constructs head writes and installation reads from the same bound Logkeeper tier.
Pool and sibling conversions carry the restore turn with the bound ports. Returning to the claimed database restores the same private view, including its refusal of public maintenance.
Only fixtures can omit this register. A missing provisioned directory stops recovery.
Logkeeper reserves each exact genesis roster under the current head tag and version before creating its key or asking any keeper to store it.
After validating the successor, RTDB admits only that reservation to a public or private head swap.
Recovery can instead withdraw it under the same directory comparison. An absent, withdrawn or closed reservation cannot cross admission.
Logkeeper reopens the exact withdrawal before retiring even a missing key, so a delayed create meets a tombstone.
Only the regional retirement receipt can close the withdrawal for journal handover.

[Birth](../../rust/crates/log/src/scoped_head/birth_gate.rs) wins a create-only comparison on the head key before touching its two permanent slots, the seal preparations and the installed keepers.
The gate contains the exact initial head. A scoped read or census returns that head from the gate and writes nothing.
The next write over the head, the read that starts its seal, a losing birth or a recovery finishes interrupted provisioning.
A denial or a busy answer on the way is reported as itself, although the head may already be readable from its gate.
A helper creates unusable markers with a generation it won, rereads the gate and activates only the marker tags it observed.
Only then does it publish the initial head under the gate tag. A duplicate birth cannot recreate a missing directory on a live database.
The maintenance cursors have no markers: an unwritten cursor reads as absent and its first write is create-only, as Logkeeper expects.

A public admission keeps the expected version and head tag until a seal protects the current Hot winner before replacing it.
A journaled attempt absent from the current public head can be excluded once its tag is stale.
If the tag still matches, the worker competes with the delayed swap by advancing just the physical head revision.
On a Cold head selecting Resume, this comparison reopens the selected control and the exact prepared wake.
It writes the same object bytes under the observed tag, leaving Resume selected for another wake.
Move and private restore remain fenced, as do ordinary edits and withdrawal of an unmarked restore under Resume.
It then compares the original row and membership before recording exclusion. A winning swap or a protected predecessor prevents exclusion.

The [v8 installation directory](../../rust/crates/log/src/scoped_head/installed_keepers/pages.rs) holds roots for two [B+ trees](../../rust/crates/log/src/scoped_head/installed_keepers/pages/tree.rs), a free list head and pending replacements.
One tree orders rosters by segment. The other counts installations by pool.
Each v4 slot holds at most 32 entries. Non-root nodes have at least 16, bounding depth to 16 with 64-bit slot numbers.
Point reads and edits follow the affected paths. A handover publishes at most 32 removals, including pool count changes.
One tagged directory write publishes all replacement pages together.
Readers use pending pages immediately and any writer can finish installing them before another edit.
A cleared slot can be reused because conditional writes compare the old slot tag and each new occupant carries a higher revision.
A reader that encounters a later revision reopens the directory.
A departure releases the register image before checking any private turn.
It retains only the last segment name and the number of names left from the initial count.
Entries in other pools count against that limit, so destination writes cannot extend a traversal indefinitely.
The final inventory after a move or End reads the departing pool’s count and advances its revision under the same tag.
A late registration using the earlier tag fails even when a pass resumed in the middle.
The [keeper journal](reclamation.md) hands the log a `KeeperJournaled<SegmentKeepers>` receipt only after storing or matching the exact roster and indexing any outstanding work.
The constructor stays in `rtdb_log::release_evidence`, alongside the archive and disposal statements.
The register removes a batch of accepted entries in one tagged write, comparing the database, pool, segment, genesis issue time and ordered membership on every attempt.
An already removed entry needs no further change.
A mismatch discards the entire draft, and an interrupted handover leaves the installation available for retry.
The passive scoped register binds once to the tier client and keeps its served database as the source of cell and pool.
The host checks that client and certificate node before sharing its address with the routed revocation ledger.
The served exception compares full placement, including the pool name omitted from a head key.
A head lease can spare a seat a head read, but cannot select a record format or replace a fence.
RTDB owns the served log's claim format, loss settlement and ordered incident feed in `served/src/served/ledger.rs`.
The passive journal in `served/src/served/journal.rs` rolls Hot and replays through Logkeeper's feed below the new base.
A failed or ambiguous append consumes its seat until a new writer fences and replays the prefix.
Only a definite expiry permits resealing at the original cursor.
A process whose certificate names no pool member (a read follower or a stateless analytical reader) writes no database.
`rtdb-host`'s `KeeperWrites::bound` asks `NodeIdentity::member` for a `MemberCertificate` before the tier is built, and without one hands the tier only the decorators of `rtdb_log::keeper::read_only`.
Their keeper port answers `NotInScope` to every request that is not a read, without sending it.
Their head store refuses every write as a storage denial.
Both the local loopback client and the standard client have only segment key leases and retirement observations.
The tier relinquishes Logkeeper maintenance before sharing the client, so clones and private views cannot start a retirement worker or probe a key.
The tier also owns a clock registry with one envelope for each visited pool.
Moving a handle selects the destination envelope, while the shared host wall clock uses the widest rate the tier has seen.
A node of its pool keeps its served claims (`rtdb_log::served::ClaimKeeper::Pool`).
Before it serves a position of an unended tail it sends `KeepServedClaim` with the database, segment and position to the pool's nodes in rendezvous order, at most three, each within 3 seconds.
The node authenticates the reader's own certificate and requires a live member record of the same pool and reader role.
It reads the database's head itself and requires its own pool and the named segment, whose genesis gives the claim's base (`PoolLog::keep_for_reader`).
It then keeps the claim in its own served log, so each claim costs one head read, and a claim it already holds appends nothing.
Every follower of a pool may serve every database of that pool, so the pool is the assignment the node checks.
The reader serves the position for 30 seconds from before it asked, and a replica asks again after 10.
A lapsed replica withholds its head with `rtdb/follower-unavailable` until a node keeps its claim again.
The claim itself does not lapse: the node that holds it settles it and raises its incident, and two nodes that each kept one raise one incident each.
A served log belongs to one node ID, and a replaced ECS task has a new one, so another node of the pool settles the logs of a task that ended (`cell-custody/src/logkeeper_logs/ended_nodes.rs`).
It does so once it has seen the node without a lease for ten minutes. The membership names one node of the pool for each ended one, and the name changes every four hours.
The plan is in `cell-custody/src/logkeeper_logs/settle_node.rs`. It opens the served log, which tells the incidents in it, and settles each open claim by the head and the lineage of its database.
While a claim is on a segment that is still written, the log stays open and the node looks again every minute.
When no claim is open, it ends the log at the last position that it replayed, so an End never comes before the telling.
A log that was never born is made impossible, because its birth can still be on its way. The register takes an end only for an ended node's log, and no birth for one.
Then the node hands the keepers of the ended log to the collection ledger, deletes the segment keys, does the same with the probe log, and deletes the row `served-log/<node>` last.
If the work gets nowhere for an hour, an incident names the node and the databases. An operator can then give up what the logs still held with `rtdb ended-node-logs` (row `served-log-given-up`), which says what may be missing. RTDB never gives it up by itself.
Known limits: a pool without a running node settles nothing. A claim can't be judged once the segments of its lineage are gone, and needs the statement. A log that was given up without its End leaves its segments on the keepers.
An open or an append of the served log that began and has not succeeded is a break (`Revocations::broken`).
The settler opens the log again while a break stands, also when no settlement is owed.
After a minute the node logs an incident with its node ID and the served segment, and `rtdb_served_log_failing_seconds` alerts.
A node has a second log of its own, the probe log (`rtdb_log::probe`), which shows that the pool's keepers take a new segment.
A seal fences the old segment before it places the next one, so a node never probes with the served log.
Each segment of the probe log ends before its first position, and the register takes no other for it (`own_log::admits`), so no keeper takes a record of it.
No loss can be declared for a served log, so one that lost its keepers for good ends only with its ECS task.
A node whose break lasted for a minute therefore tries once a minute to end itself (`cell-custody/src/logkeeper_logs/give_up.rs`).
It asks up to three other nodes of its pool whether the keepers take a new segment (`ProbeKeepers`), and counts only a probe that began after its own break.
An asked node answers only while its own served log works. It rolls its probe log at most once a minute and gives everybody the same answer with its age, so a failed probe leaves it serving.
Then the node has to win the row `served-exit` of its pool, which one node gets in ten minutes, by its own clock. If nobody knows who won, it stays.
If its log is still broken, it logs an incident, hands its databases over as in a normal stop, and ends. ECS starts a task with a new node ID, and so with a new served log.
The only node of a pool never ends itself, and neither does one whose pool can't show that the keepers work.
Before the first of a node's two own logs is born, the register row `served-log/<node>` is written (`log/src/node_heads.rs`). It stays when the node ends, until another node has settled and ended both logs.
Both rows are in the grant class `pool-mutable`, which a pool's nodes may write already, so no AWS policy changes.
Such a process starts only after a node of its pool opened its served log for it (`OpenServedClaims`), and refuses to start after 60 seconds without one.
Such a process starts no retirement worker.
Under `LocalSingleKeeper` the client builds its own transport, so only the head store is held.
A failed replay installs no writer in the ledger.
A replacement cannot use an empty roll over a served writer's nonempty history as a checked frame cut.
For an advancing ordinary cut, the judge compares up to 32 positions to the requested interval before interpreting any opening.
A contiguous short page permits a separate exact endpoint read.
Only the consumed suffix and an in-segment terminal target need frame interpretation.
Earlier bytes have keeper evidence only.
See `RTDB.Log.FrameCommitment.fenced_frame_requires_slot` and `cut_window_exact`.
The fenced-cut judge reports a definite validation failure as `RegisterError::Refused` before publishing the replacement.
Logkeeper returns `WriteError::Definite(Refusal::JudgeRefused)` with its code and detail after the first refused put.
An authenticated frame with a retired critical opening returns `FRAME_EXTENSION_UNSUPPORTED`, mapped to the existing `rtdb/frame-extension-unsupported` anomaly.
Append recovery without a writer capability returns the typed refusal and closes the roll attempt.
RTDB's in-process keeper set models each placement zone as an AWS Availability Zone ID and carries it into the segment's genesis members.
Each in-process keeper owns a separate lifecycle lock.
A call binds to the current store through a weak reference and holds the shared side of the lock only while deciding on that incarnation.
Stop and start take the exclusive side, so queued calls cannot keep old media open or deliver to a replacement.
The in-process adapter runs potentially durable steps on Tokio's blocking pool.
That lets other keeper lanes make progress while a WAL thread flushes.
Logkeeper still orders the requests in each writer lane, decides when a reply is durable and validates the quorum.
Genesis, append, beacon and prefix trim require the authenticated owning pool.
Segment queries, reads, descriptions, plaintext commitments, fences, repairs and covered drops may cross pools in the same cell and storage domain.
After a covered drop deletes the segment key, Logkeeper attempts to fence any keeper that returns `NotFenced` and retries that keeper's ciphertext drop once if fencing succeeds.
Logkeeper owner keepers extend pool-feed read, tail, held tail, replay, replay cursor and route admission to data pools in the same cell and storage domain.
An owner compares the domain in the authenticated data pool's identity with the domain in the stream scope.
The client checks the genesis pool domain of every advance page entry.
Every owner-feed RPC preserves typed keeper refusals.
An owner-feed `Malformed` is a definite, non-retryable refusal of the request, surfaced by RTDB as `rtdb/log-malformed-request`.
A keeper's `Malformed` on quorum and segment paths counts as unavailable.
The client uses `Corrupted` for invalid evidence, invalid order, an unexpected reply shape, or an invalid expiry floor.
A move switches pools on one existing register in the same storage domain.
The prepared move must select the current control digest, preserve the Cold image, feed key and annex, and name a different destination pool.
The register keeps the recorded cut and carries the birth and restore evidence.
The scoped register distinguishes a direct conditional annex write from a seal by the operation sent.
The [annex check](../../rust/crates/log/src/scoped_head/annex_step.rs) accepts only the version immediately after the current open head, with the same database, pool, feed key, head value and seal nonce.
A skipped version, a reused version or an attempted advance at the version limit fails.
The scoped wrapper retains the writer epoch, cut, birth evidence and last seal and applies the original tag comparison.
A selected move or resume still fences the write, and a private restore keeps it busy.

A move or resume can begin only on an unfenced parked head.
A control edit against an existing move needs its exact identity and a parked head.
A pending resume can be addressed before or after its writer installation.
The [control comparison](../../rust/crates/log/src/scoped_head.rs) retains the full object matched by the storage tag.
During a restore, the administrative reader uses the original head and the restore owner uses the working head.
Each reads its own evidence.
Both retain the private wrapper as the object matched by the tag, so neither view can authorize a public edit.
The [revision](../../rust/crates/log/src/scoped_head/revision.rs) counts successful conditional writes to one database head, starting at zero.
It follows a 21-byte discriminator in the current, chained and pending envelopes.
The [scope header](../../rust/crates/log/src/scoped_head/evidence.rs) uses `rtdb/head-current/v3` and a single kind byte.
The writer epoch follows the revision, before the two length-prefixed bodies for birth and restore evidence.
Kind zero has no predecessor. Kind one adds the 32-byte digest after both bodies.
A digest is carried only for its own writer. This rule makes the second copy of the eight-byte epoch redundant.
Before the last seal, cut and head, the header costs 53 bytes plus the two evidence bodies and the optional digest.
The restore body preserves the latest authenticated restore followed by a count and [older markers](../../rust/crates/log/src/scoped_head/marks.rs).
Every marker lies strictly above its cap position.
An untimed cap uses two ascending big-endian words, position then marker.
A timed cap uses two descending words, marker then position, followed by its signed microsecond instant.
This costs 16 or 24 bytes per mark.
Equal words, an instant at position zero and an explicitly stored lower timestamp endpoint are invalid.

The scoped restore field holds a four-byte length, the latest sealed record, a four-byte count and the earlier marks.
A publisher opens the installed history once.
An exact replay leaves those bytes in place.
For a new record it checks the issuer database, then reopens the encoded seal with the configured replication and compares the complete record before packing the surviving marks.
The [scope readback proof](../../verification/verus/restore_spans/storage.rs) follows the opaque seal and the counted history through the birth field, physical revision stamp and both lengths.
It recovers the opaque bytes unchanged and derives the same marker lookup from the authenticated cap and predecessor.
The authenticator and its projection remain separate obligations.

Admission of a new signed marker uses [the same link rule](../../rust/crates/history/src/basis/interval.rs) as checkpoint replay.
The first marker omits a predecessor.
A later marker must name the installed marker version, advance that version and advance its commit instant.
The slot in the physical log must increase separately.
For example, after version 9 at slot 4 and time 20, a proposal at version 11 and slot 7 still fails at time 20.
The [publication proof](../../verification/verus/restore_spans/storage.rs) starts with arbitrary stored restore bytes.
It derives the list order from the reader and requires an initial decoding for every success.
It then characterizes acceptance, encoded size and lookup for every decoding of those bytes.

A restore is durable in the log before its evidence reaches the retained index and then the head.
A writer that stops between them leaves the head naming the previous restore.
Such a head would present the undone versions as valid and refuse every later restore, which names the missing one.
A starting writer and a recovering writer therefore [compare the two](../../rust/crates/log/src/scoped_head/restore_debt.rs) before they register a root or serve.
Only the newest restore can be missing, and it must name the restore the head holds.
The writer reuses the evidence the interrupted attempt kept in the index, or opens the record again.
Any other disagreement is corruption and stops the writer.
A restore whose evidence fails after its record landed leaves its writer recovering, so no later write is decided first.

The [settlement proof](../../verification/verus/restore_spans/settle.rs) lets any subset of the restores of an admitted history be interrupted this way.
With settlement before each append and at the end, the head hides exactly the versions some restore undid.
Without it the next restore's evidence is always refused.
The proof takes the calls in the writer, the index reads and the head writes as given.

The record is the only source for evidence that was never published.
A segment drop and a park therefore make the same comparison on the head they observe, and refuse while the newest restore is missing.
A writer compares its log only with a head it still owns, since a successor may already have restored again.
Two writers can hold different valid bytes for one restore because a batch may be signed again at a later commit.
The index keeps the first bytes and both writers publish those.

The restore's record and its row-deadline rewind settle as one append, so no crash leaves a deadline of the undone history armed.
Everything after the record runs again when a writer starts or recovers: the evidence, the end of answers held at undone cuts and the expiry coverage.
The same step ends the answers below a floor raise that is already in force.
A failure in any of these leaves the writer recovering, and the restore answers that its outcome is unknown.
A scoped head names every birth before the segment holding it can be dropped, including a created database's.

The [reclamation proof](../../verification/verus/restore_spans/reclaim.rs) runs any schedule of restores, checkpoints, reclaims, recoveries and writer replacements.
Any restore may lose its writer between its record and its evidence, and records below a checkpoint may already be gone.
The final head reports the same undone versions as an uninterrupted run.
Checkpoint contents and replayed records are modelled as exact.

Both the checkpoint scan and scoped publication use [the same prefix decision](../../rust/crates/history/src/basis/interval.rs).
A cap at a marker keeps the older interval.
A cap at its start subsumes it.
A cap in the open interval fails because that version has already been undone.
The scan runs from the newest interval backwards, examining the removed suffix and at most one surviving interval.
Across successful checkpoint steps each removed interval leaves the stack once.
Scoped publication truncates the opened vector in place and appends the previous signed marker only if it survives.
Writing the retained bytes still takes work proportional to their length.

The [signed restore plaintext](../../rust/crates/frame-evidence/src/frame_header/restored.rs) starts with that same compact marker.
Three big-endian words follow it.
They carry the physical log slot, the previous logical marker version (zero at birth), and the signed commit instant.
The slot can differ from the logical marker.
The commit instant is mandatory and strictly follows any data instant on the cap.
The two public cuts in `LastRestoreEvidence` carry the cap's data instant.
The opening carries the marker's commit instant separately in `restore_time_micros`.
The first two words determine the full length, so neither another presence flag nor a nested version is needed.
The outer `RestoredRecordOpening` uses format 4.

For `n` signed plaintexts with `t` timed caps the total is `40n + 8t` bytes.
The first restore uses four more bytes than its old encoding and each subsequent restore saves four.
The [field recovery bound](../../verification/rtdb/dependencies/receipt_lifetime/opening.rs) applies even to variable-length encodings of the parser's admitted inputs.
Take `R = 2^63 - 2` choices independently for the slot, logical marker, cap, previous marker, commit instant and, when present, data instant.
Place every logical marker above the caps and predecessor names and every commit after the data instants.
The `R^5` untimed and `R^6` timed inputs each outnumber all byte strings shorter than their respective 40 and 48 byte encodings.
This gives a matching worst-case bound in each class.
A writer restricted to a smaller family of reachable states may admit a smaller bound.

A history of `n` earlier marks with `t` timed caps occupies `16n + 8t` bytes after the count.
It admits disjoint intervals in increasing order and no surviving marker above the newest cap.
When the signed predecessor lies at or below that cap it must end the stored prefix.
A predecessor above the cap has been subsumed.
Removing a suffix while preserving the original count, or changing the count of an intact body, fails to reopen.
The [omitted interval witness](../../verification/verus/restore_spans/storage.rs) shows why the register must still preserve the installed bytes.
With predecessor 11 subsumed by a cap at 8, removing the interval from 5 to 8 and decreasing the count admits a different history that changes the answer for version 6.

These lengths are [worst-case minima](../../verification/verus/restore_spans/storage.rs) for the projected marker query when an older mark is the only varying input.
Fix two later marks including the signed predecessor version.
Write `R = 2^62` and ask for the restore hiding version `R + 1`.
Every cap from `1` through `R` and every marker from `2R` through `3R - 1` covers that version.
The answer returns both endpoints and the time when present.
There are `2^124` untimed answers and at least `2^186` timed answers, allowing `R` different times.
Even all strings shorter than 16 or 24 bytes, respectively, cannot name these answers.
This bound applies when all information that changes with the answer is charged to the encoding.
It leaves open joint compression across many correlated records and the set of histories an external issuer can sign.

Each write advances the big-endian 128-bit revision from the complete object under the provider tag.
A short header or exhausted revision refuses the write before submission.
The logical head version can repeat after cancellation.
The physical revision cannot, provided a matched tag identifies the captured bytes and the key retains one lifetime.
A cancellation publishes the exact stored base with the next revision of the wrapper.
This avoids rebuilding the scoped evidence and removes the need to draw a fresh random value on every update.
If a lost reply is followed by exact readback of the proposed bytes, one change occurred between the original read and readback.
Two callers proposing identical bytes can both observe that change.
The [delivery proof](../../verification/rtdb/dependencies/segment_collection/rollback.rs) allows arbitrary delay, duplicate requests, cancelled futures and restarts.
It includes a history where copying the original revision would let a delayed claim take effect after cancellation.
It also gives an exact state count for the following restricted experiment.
Start at revision zero, claim the same parked base and cancel before any private seal, reusing one retry identity and epoch.
At the `k`th return the revision is `2k` and every other public byte is unchanged.
Admission reserves four writes, so the final return has revision `2^128 - 4` and three writes left.
There are `2^127 - 1` public observations including the initial one.
For any two of them, a request to claim the earlier head wins at that head and loses after the later return.
An implementation preserving those comparison answers needs that many distinguishable states across the register and the provider together.
The ordinal `k` suffices for this experiment, requiring 127 bits in a fixed-width code.
The full protocol must also represent private working heads and unrelated edits.

The [restore wrapper](../../rust/crates/log/src/scoped_head/restore.rs) adds 73 bytes of framing.
Its 20-byte tag and one-byte phase precede a 16-byte revision, 32-byte retry identity and four-byte base length.
The revision and length use big-endian order.
The saved base already contains its writer epoch.
A retry, private seal and exposure all take the predecessor epoch from that same base, even after the working writer changes.
Phase zero stores the exact parked base once, saving one entire head including its evidence.
Both views select that base.
Phase one requires a nonempty working head distinct from the stored base.
It occupies the remaining bytes after the base.
Removing the working bytes leaves a truncated phase-one object.
At the same outer stamp the phase byte alone distinguishes that truncated edit from a complete claim.
This includes the placeholder stamp used before submission.
It cannot be read as an untouched claim or used for cancellation.
The private tag excludes public access even when the phase or length is malformed.
Every private log handle opens from a captured claim in this database's own register.
The seal input carries the 32-byte retry identity, eight-byte predecessor epoch and 16-byte revision of the stored parked base.
This 56-byte input is unchanged across working edits because they retain that base.
Changing the outer revision after cancellation changes the revision in the next parked base, even at the same logical version.
The owner check compares the full input and database before a private read or seal.
A delayed private request cannot fall back to a public head or use a subsequent claim.
A refusal before the first wake releases the exact captured claim.
Once the working head names a segment, the writer keeps that segment's authenticated fence through every early refusal and unchanged result.
The working head alone is identical immediately before and after the singleton append.
An empty fence permits a return to the public base. A landed frame must be recovered and exposed.
An eraser settling an in-progress rewind needs the retained history of the original parked image in either case.
`DatabaseLog::settle_private_rewind` checks both heads from one register read and fences an active segment itself.
An active segment must start immediately after the base and end empty or after its first frame.
A parked edit must cover exactly that one position.
Only the parked predecessor reaches the eraser. It receives no working head, writer epoch, fence end or cancellation handle.
A private claim needs a new segment base strictly below the final log position reserved by Logkeeper.
It needs two logical versions, one for the hot writer and one for the parked seal.
The register also needs four physical revisions for the claim, wake, Park and exposure.
Only a fresh claim tests all four. A retry of a held claim reuses its reservation.
The first wake starts from the exact parked bytes.
An empty segment can roll again only while two logical versions and three physical revisions remain.
Park needs one revision for itself and one for exposure.
Those bounds also leave room for a single cancellation where cancellation is still legal.
Every additional empty replacement costs exactly one logical version and one physical revision.
A cancelled turn can therefore leave segment keys whose expected versions exceed the public version even after a pool move.
Each private admission records its turn, expected working version and exact previous private segment, if any.
Before exposure RTDB follows the parked checkpoint back to the marked Cold base, protecting only the selected segments.
Each exposure edits the tip and at most 31 predecessors under one directory comparison.
Each link must name the same turn and pool at the next descending comparison version.
The tip stores the next segment and comparison version together with protection of the rows just visited.
A partial batch returns Busy. The writer reopens the same parked turn and retries exposure with its recorded receipt.
A retry starts at the durable cursor. A complete tip needs no predecessor reads, even after an interrupted head write.
Only then may the exact private head comparison expose the Park.
A journaled, unprotected attempt can be excluded only after observing a public Cold or Hot head beyond the turn's physical base revision.
An annex edit, wake or pool move does not invalidate this exclusion. The logical version alone decides nothing.
Logkeeper reopens the exact exclusion and checks the public references and key envelope before retirement.
The [delivery proof](../../verification/rtdb/dependencies/segment_collection/rollback.rs) constructs this route for arbitrary draft payloads whenever its counters fit.
It assumes successful comparisons for the constructed route. Concurrent delays and failed comparisons can prevent progress.
Each replacement must still start at the same physical position.
If the old writer appended a frame, its successor would start one position later, so the register refuses the replacement.
The parked seal closes this sequence.
An attempt at the current version must pass these checks before any new fence and again under the conditional write.
A read after a lost comparison can still see the newer version under the same claim.
A selected public Resume stays public. Its control already fences restore admission, and its installation and replay use the ordinary handle.
The same claim supplies authority for a private birth and exposure.
A new birth must open the working segment's genesis.
When a dependency stamp is the genesis frame, the writer attaches that birth to the prepared cut.
The proof occupies the suffix after the three optional fields of the cut.
The register verifies its genesis against the matched working head and its frame digest, masking mark, singleton extent and final chain against the image.
One conditional head write then installs both cut and birth.
This saves one head revision and one complete rewrite of the private wrapper.
Until preparation retirement, the temporary object also contains the encoded birth.
The public birth method refuses a private wrapper.
At exposure, the current working head must match the writer's pool, version, value and annex.
The private writer used the immediate successor of the parked base version as its epoch.
The parked seal names a later version, after adding exactly one physical position.
A dependency stamp preserves both the last masking position and the predecessor's serving epoch.
A rewind masks the new position and exposes the private writer's epoch.
Its authenticated singleton batch starts at the new position and names the old position as its predecessor.
The old parked chain need not be the batch's initial digest, which derives from the new segment.
The batch's final chain must be the new parked chain.
The stored cap time and frame digest must match the verified opening.
A public head with a later version cannot by itself acknowledge a private publication.
A retry consults its durable receipt.
The [claim](../../rust/crates/log/src/scoped_head.rs) retains the exact wrapper and provider tag from recovery or successful installation.
An unstarted release uses those same bytes and tag without reading the current register again.
It requires the working bytes to equal the entire parked base.
`delayed_release` exhibits two successive claims for the same retry and epoch.
Refreshing the old caller's tag lets that caller release the later claim even under a strictly increasing revision.
A retry can replace a cancelled working segment at the same epoch, head version and log position.
The [restore fence](../../rust/crates/log/src/database_scope.rs) keeps the segment, restoring turn and verified end together.
On a refused rewind, the [register](../../rust/crates/log/src/scoped_head.rs) compares that segment's id, genesis, writer and base with the working head read under the tag of the conditional write.
A signed empty end for the old segment cannot release its replacement, even if cancellation arrives after the retry has appended a frame.
The observed pool, head, annex, version, writer epoch, cut and last seal must still match the decoded object.
The edit takes the prior control, birth and restore evidence from those same bytes.

The caller that began a restore can disappear, and its mark hides the head from every reader.
`DatabaseLog::end_unrecorded_restore` ends such a mark for whoever needs the head next, without the first caller's retry.
It answers a `CommittedRestore` when the segment holds the record, and only that value lets another caller finish the exposure.
A segment that lost its keepers answers no fence. `DatabaseLog::hidden_restore` judges it under an operator's evidence by Logkeeper's rule for a lost segment, and only its `LostRestore` releases the mark then.
The writer first stores the word that the restore was given up under the restore's own receipt key, which is written once. A receipt that is there already refuses the release, because evidence of the record then lies in the bucket by position.
The keepers are the cheap question whether the writer still answers: they refuse the fence while they heard it within the quiet window.
A mark without a segment carries no name, so a running restore that has not reserved its segment yet cannot be asked and loses its work.
It is refused at its next step, and its retry starts again.
The receipt keeps a rootless sealed checkpoint for the private segment.
Recording or reopening it requires Logkeeper's `ParkCheckpoint` under fresh or retained trust respectively.
A quorum selecting the maximum cannot issue this receipt until a quorum attests to holding that exact end and chain.
Logkeeper requires the retained checkpoint to mask through its end because the receipt carries no records to replay.
The rewind masks its own position, so RTDB records that position and checks the parked root against the receipt before preparing the seal.
RTDB checks the restore packet against the receipt and passes that checkpoint with the Park envelope to Logkeeper's `Heads::park_from_fence`.
Logkeeper checks the bound register input, the retained writer tip and a quorum of signed replies at the exact end and chain.
It plans and posts the ordinary Park without contacting the keepers again.
RTDB's register judges the restore turn, recorded cut and exposure reserve in that same comparison.
Whoever finishes a committed restore derives the standing of the restored head from the parked base alone, so every finisher ends the same suspension with the same bytes.
`HeadObservation::shows_restore` says whether a visible head lists a restore, never listed it, or lists a later one that may have dropped it.

An explicit seal always follows seal admission.
A [control](../../rust/crates/log/src/head_annex/control.rs) is one kind byte and its body in the annex.
A control names segment evidence by its digest, and the digest covers the tag of the evidence's kind.
A direct update may carry standing data.
A move, terminal or resume selection requires the corresponding prepared operation.
An otherwise valid direct successor cannot reserve a move by copying a prepared control.
A birth carries the exact Cold image, feed key and annex in one create-only request at version one, at position zero on the empty chain.
Only inherited deadline roots and an optional Standing are admitted.
The collection section is empty at floor zero.
RTDB settles a pending deadline reservation before the seal that leaves its segment, and Logkeeper asks no register for an annex.
`DatabaseLog` fences the segment, decides the reservation at that end and names the settled annex in the envelope, over exactly the head version it read.
The seal fences again and finds the same end.
An annex written in between moves the head, so the seal is refused and the settlement runs again.
A quarantine recovery ends the segment at the held batch instead, where a plain fence may end it elsewhere.
It keeps the annex, and `DatabaseLog::settle_inherited_reservation` settles the reservation on the installed successor.
The register can reject the bytes of an annex and cannot substitute another one.

A quorum acknowledgement establishes append durability independently of the optional evidence cache.
Before fencing, RTDB spends at most 250 ms trying to save the last open votes and keeps at most 16 segment entries.
On takeover, Logkeeper selects the highest end accepted by a quorum of distinct open keepers and the lowest votes covering that end.
Through `SegmentReads::open_votes`, Logkeeper reads any missing links from the member that signed the highest selected vote.
For example, with open votes at 9, 10 and 12 and a quorum of two, that member can show the chain from 10 through 12 even if only 10 is committed.
Logkeeper checks the seals against ciphertext and the signed positions.
The result proves a quorum at 10 and leaves the ordinary read limit unchanged.
RTDB supplies the 64-link budget and stores only a complete path within its byte limit.
An absent, late or evicted set leaves only the evidence the writer can supply.
`CommitProof::verify` distinguishes `KeeperQuorum`, `CertifiedWriter` and `SignedOnly`.
Contradictory votes fail verification even alongside a valid signed commit.
Only the first two results can establish a new decision.
`ReplyVerifier` preserves the strength in the verified reply so a caller can require `keeper_quorum()`.
For `require_keeper_quorum`, the writer considers the live stand's latest acknowledgement and then the segment's stored votes.
The path through intervening writer commits and the links inside the votes together use at most 64 later seals of that segment.
For quorum proofs, the requested batch end bounds keeper reads, certification and archive validation within each pack.
A keeper that needs later records to certify the prefix leaves it to another member or the archive.
Votes for the exact batch need no links leading to it.
Logkeeper checks the votes against that segment and chain, and the reply verifier repeats the check using the caller's trust anchors.
All seals and direct edits advance one version from an open head.
Exposing a private restore may skip intermediate private versions, but the new head belongs to the same database and pool and its version increases strictly.
A terminal head cannot be reopened.
After a row deadline or control edit the register checks the final encoded annex.
Seals, move and resume controls, and private restore exposure preserve the floor and both collection fields.
A direct annex update may raise the floor while retaining the collected position, the pending claim and its signed deadline.
Changing this pair requires a fixed floor position and can release only a position already held.
The [section proof](../../verification/rtdb/dependencies/segment_collection/deliveries.rs) characterizes this check exactly on decoded, bounded sections.
Every permitted change to the pair can be reproduced by the release step for some callback answers.
Only the collector can justify those answers from the journal and the clock.

If the write has an unknown outcome, Logkeeper can settle it from the exact successor version.
An open successor with the original nonce and the proposed bytes witnesses a win.
Another successor at that version proves a loss.
Matching bytes after intervening changes leave the outcome unknown.
The Logkeeper sender rejects a nonce equal to the current installation before releasing the writer or fencing its segment.
The register applies that same `HeadRecord::prepare_nonce` check to an incoming seal over the matched predecessor.
A cold wake can retain the placement and a cold move can retain the image.
Both can carry exactly the bytes proposed by the annex writer at the same next version.
The [successor proof](../../verification/rtdb/dependencies/segment_collection/proof.rs) shows how a repeated nonce would cause a false win in either case.
For a reader given the previous nonce and the observed open status, version and annex bytes, a projection of the observed nonce alone must distinguish any two possible values.
This lower bound is specific to those inputs.
For a control edit, RTDB admits the selection, checks room for its conclusion and carries the scoped evidence under the original register tag.
Logkeeper's `HeadRecord::prepare_annex` changes the version and annex.
An ambiguous result goes to `settle_annex_outcome` with both full records, including the seal nonces.
The [joint proof](../../verification/rtdb/dependencies/segment_collection/proof.rs) runs the pinned Logkeeper record mutation, the scoped receive checks and the record's ambiguous readback on one proposal.
The caller's expected version, the sender's source read, the receiver's current head and the eventual readback are independent inputs.
The proof derives the new version and preserved fields, including the nonce, from the mutation.
It compares the actual byte sequences and checks each annex preparation refusal before the write.
The model uses owned byte vectors and assumes faithful native projections of identities, head shapes, bytes and collection sections.
The adjacent check needs no randomness assumption.
The async callers, nonadjacent seal identities and the single-register compare-and-set contract remain separate obligations.
An indistinguishable write of the very same annex witnesses the proposed result without identifying a network delivery.

An empty head annex is encoded as zero bytes, and any other encoding of it is refused.
Every other annex starts with `rtdb/head-annex/v11\0` and has at most 4096 bytes. A reader refuses any other tag.
Its sections have one order: the floor with its log position and time, the row deadline roots, a pending deadline append, the retained deadline slots, the version ceiling, the last masking position, the collection section, the order of a drop, the lineage stamp namespaces, the control and the succession.
One conditional write of the head changes all of them, and no section spills into another object.
Only the end of a drop states an order, and only a Terminal control goes with a succession.

Nothing that a caller chooses can fill the annex, because then no park, suspension, move, quarantine or End could be written.
Callers name the lineages, so a head lists at most 16 stamp namespaces (`MAX_LINEAGE_STAMPS`), which is 512 bytes.
One more is refused for good with `rtdb.log/lineage-stamps-full`, and no other write of the database is refused by it.
The other sections take 333 bytes at most, so at least 3200 bytes (`CONTROL_ROOM`) stay for the body of the control.
The largest body is a Move of 3078 bytes: it carries the standing of a quarantined database with its last Resume, and the receipt of a prepared fork.
A split of 16 children takes 2816 bytes and stands only beside a Terminal control, which is a digest.
A test in `rtdb-log` builds every other section at its largest, and `rtdb-cell-registers` and `rtdb-cell` build the largest standings and Moves.
These bodies write each byte field as one unpadded URL-safe Base64 text, and refuse any other form.

[Segment evidence](../../rust/crates/log/src/scoped_head/kept_evidence.rs) never goes in the annex, whatever its size, because a genesis carries certificate chains.
The evidence of an End and the seal that a suspension keeps are create-only objects `evidence/<digest>` of one family.
Each is stored before the head write that names it, and a reader checks it against the digest. A missing or different object is a refusal and never means that there is no evidence.
The disposal of the database deletes them, except the one that its last head names.
That head stays for good, so a drop that is ordered again, and every other read of the End, still opens its evidence.
A head that stops naming one does not: the same cut can be suspended again, which gives the same digest, and a late delete would remove an object that a head names.

The annex has [one collection section](../../rust/crates/log/src/head_annex/collection.rs).
An empty section means no collected history or pending claim.
A collected position alone occupies eight bytes.
An armed claim always occupies twenty-four bytes, including a zero collected position if necessary.
Its three big-endian words are the collected position, the higher claimed position and the signed lease deadline.
The annex flags select the section.
A claim that crosses the committed floor is refused.
[Reopening](../../verification/rtdb/dependencies/segment_collection/proof.rs) recovers the exact pair and consumes no bytes from the next bounded section.
The proof starts at that section, with the other flags and the optional retained digest already identified by the caller.

The collected position can be read directly.
To distinguish two different claims at the same collected position, choose the lower claim and then the earlier deadline for a tie.
A clean pass for the chosen claim at that exact point advances only one side.
The same probe separates a claim from its absence.
This necessity result assumes every such candidate and interval is permitted.
It places no lower bound on the number of bytes needed by a different encoding.

RTDB's sole fence between writers of one database is `SeatWriter` over pass C's per-database `WriterEpoch` and `handoff`: at most one writer epoch appends at any order point.
`CellWriteFence` judges the process instead: whether its build, and in a cell with regional recovery its enrollment, may still write in the cell.
It can also bound an append in keeper time, and `DatabaseLog::bounded_append` tightens every append's ceiling to that instant, the private restore append included.
Keeper equivocation withdraws the writer, fences its seat, and durably quarantines the database until resolved through a verified held seal chain or explicit drop.
Logkeeper's `NotInScope` maps to the typed `rtdb/log-scope` permission denial, and the writer withdraws its seat when an append returns that refusal.
The writer captures each continuing frame’s position, coordinates, segment stand and outstanding witnesses in log order.
Every eligible frame carries those witnesses until a carrying append commits.
Blocking workers encode and seal contiguous chunks using the captured stand and the log’s record protection, which leases keys asynchronously.
The writer joins the chunks in position order before charging the log budget or claiming an append.
The prepared group and its pending sends share one record vector, and the seat copies only record descriptors with shared ciphertext into Logkeeper’s owned packets.
The seat binds each verified header to the sending stand before passing its reply into ordered observation.
The authenticated node is part of that header, while custody comes from the actual seat and witness handles.
The original stand records the verified request before releasing the capability read guard.
Recovery takes the exclusive guard and snapshots every outstanding request, including replies queued behind an earlier hole.
Only observation removes a queued request, so dropping it after replacement adds no new obligation to a retired opening.
A verified request must be admitted, even when an uncertain request could legitimately be excluded.
Observation transfers the packet identity, stamps and original covering links from one verified Logkeeper reply.
The sender partitions the prepared vector into maximal contiguous groups under the keeper count and RTDB byte limits before reserving or sending any group.
`PacketSettlement::settled_end` independently reconstructs those boundaries and uses Logkeeper's `AppendExpectation::for_positioned_records` and `refine` for each group.
The sending stand supplies the segment and the prepared vector supplies every position and ordered commitment.
The sender and settlement also fold the input bytes in order before comparing digests. The masking byte of a frame is one of those bytes.
`Prepared::acknowledge` calls `SeatedLog::settle_prepared` to check the immutable evidence and sample each revocable sending authority.
Publication rechecks authority because cancellation or replacement can invalidate the opening without changing that claim.
A direct roll joins the old chain at its exact installed cut and starts the new chain from the successor genesis.
The seat pipelines appends (Logkeeper API-v1 §5.4): `Seat::send` claims and sends without waiting, refusing `Busy` while a roll or withdrawal holds the capability, the pipeline is full, a member is too far behind or the node's writers hold too much memory, and each `Pending` shares the capability until its outcome returns, so a roll or withdrawal waits for every append in flight.
Logkeeper decides every append in bounded time, `Unknown` if its members stay silent, so that wait is bounded.
A wait for room holds up no roll and no withdrawal: `Seat::roomy` gives its share of the capability up when `Seat::exclusive` asks for the whole, and waits behind it.
The tier sets the three limits of Logkeeper's writer (`Scale::log_config`).
One store read ends after 15 s.
A keeper may be 64 MiB behind a writer; if it holds the writer back for longer than its patience it is lost to that segment, and the writer rolls.
All writers of a process hold at most 256 MiB of appends, which is at most 1 GiB of real memory with three keepers: the quarter of a 4 GiB node that its `memoryLimitBytes` leaves free.
A definite `Expired` may roll and retry an unframed Logkeeper record at the same position.
A sealed RTDB frame binds its segment, so an expired frame requires a new decision and commitment.
Positioned grants and idle Beacons take fresh coalesced signed positions from the seated segment.
Cold and erasure time reads use the coalesced Witness verb.
The application folds the maximum of the per-group minimum signed times into HeadWitness.
An unknown outcome goes to the caller for recovery and keyed retry.
The sending stand keeps each unknown claim's request identity (`Stand::retained_claims`).
Recovery checks every claim against the live segment or the installed successor cut.
A missing packet answer leaves recovery pending, and declared loss fences the seat.
A node samples one append round per acknowledged nonempty Logkeeper send on a seat in its own pool, from just before `Writer::send` to when the caller observes the successful `Pending`, including ordered delivery.
The passive `AppendCapacity` shares a fixed one-minute ring of one-second completion buckets across those seats and ignores zero-duration rounds, refusals and unobserved outcomes.
Every Home seat the node holds in its own pool feeds that estimator and obeys the same adaptive in-flight byte budget beneath the configured `pipelineDepth` slot ceiling.
The pool node's budget applies independently to each seat's in-flight occupancy and starts at 256 KiB (`MIN_INFLIGHT_BYTES`), with configured `pipelineDepth` (Logkeeper's default when unset) enforced strictly as a hard protocol slot ceiling rather than an adaptive slot throttle.
An empty seat always admits one group regardless of encoded byte size so a large group never starves.
An overlapping group is admitted only when the seat is not probing unloaded round time, claimed groups stay below `pipelineDepth`, and claimed encoded bytes stay below the current byte budget.
The controller tracks the minimum observed positive round time as its unloaded baseline and refreshes a stale baseline after ten seconds without a new minimum by draining once to a single unloaded probe group (`probing_rtt`) before recomputing the byte budget from the fresh baseline.
It tracks the peak delivered byte rate over the same ten-second window and sizes the per-seat in-flight byte budget from the resulting bandwidth-delay product, bounded between 256 KiB and `pipelineDepth` times the 4 MiB append limit.
An acknowledged round that filled the seat's byte budget expands the budget to the greater of five quarters of the measured BDP and five quarters of the current budget, up to that ceiling, only while its round time stays at most three halves of that baseline.
A round at least twice the baseline or an Unknown outcome halves the byte budget (to a minimum of 256 KiB), without raising the baseline to the queued sample.
One change invalidates feedback from earlier sends for the controller, so a failed suffix cannot repeatedly reduce the budget or prematurely end a ProbeRTT drain.
Already claimed rounds drain normally after a decrease or ProbeRTT entry.
A batch that encounters the byte budget, ProbeRTT drain or hard slot ceiling defers the remaining appends until room opens.
Per-seat concurrency derived from the current byte budget divided by the mean acknowledged group bytes in the current bucket and 59 preceding buckets (rounded up and clamped to one through `pipelineDepth`), divided by the mean round time in seconds and rounded down, estimates how many Logkeeper batches a single writer could acknowledge per second.
The node has no estimate once the window contains no acknowledgements.
`SegmentLog::send` splits a batch at the log's limits and reserves any deferred suffix with `SegmentPending::holds`.
Logkeeper drives claimed appends independently of its reply handles.
For a split batch, one caller-owned `FuturesOrdered` polls the claimed groups together and delivers their results in position order.
A single successful claim with no suffix awaits its reply directly.
Each physical reply releases its seat slot and feeds the capacity estimator as before.
`SegmentPending::complete` retains the committed ranges and verified stamps of that batch until the ordered owner calls `CompletedAppend::observe`.
Observation folds each group's evidence in position order, including a committed prefix before an error.
Awaiting `SegmentPending` directly performs both steps.
After delivering the oldest group, the pending batch can refill available slots with segment-bound frames while the rest of the prefix is still in flight.
On Busy it delivers the oldest pending group and retries the same position, waiting for the capability only when it holds no sends.
It drains in order before an unframed group's rolling `Seat::append`, a later refusal or final success.
This gives a busy keeper more chances to group work without adding a timer or changing the sealed positions.
The writer marks groups of staged submits explicitly, so the seat can count the submits in each acknowledged physical batch, including a split group's deferred batches.
The same ring records submit-batch count and total submits, giving their arithmetic mean rounded down to thousandths of a submit per batch.
The grouping observation is absent until one of those batches is sampled and expires when the newest sampled submit batch leaves the window, even while other append rounds keep the latency estimate fresh.
A batch's failure is `AppendFailure::Definite` only when nothing of it was sent (an equivocation never is); unknown on any group, or a failure after a group committed, is unknown for the whole batch.

The host exports process counters under `rtdb.keeper.client.` tagged by cell, pool and node ID and logs cumulative values at debug level on keeper refresh.
Use matching counter deltas for a measurement interval.
Divide `ack_elapsed_ns` by `ack_groups` for mean nonempty seat acknowledgement latency in nanoseconds, including ordered observation and the final authority check.
Divide `acked_submits` by `submit_ack_groups` for submits per marked group, and `overlapping_ack_groups` by `ack_groups` for the fraction claimed with another seat slot occupied.
A zero denominator leaves the corresponding mean or fraction undefined.
These totals include zero-time rounds and survive ring expiry.
The observer reuses its previous snapshot if the capacity lock is busy, so the next successful sample includes any intervening increments.
Concurrent durations can overlap and their sum is unsuitable as wall time.
Logkeeper's segment commit worker swaps the pending queue before writing and syncing the WAL.
Only that worker can measure which changes share a physical sync and how long it takes.
Logkeeper exports those segment WAL counters on its metrics endpoint.
The in-process keeper fixture snapshots them directly with a weak store identity, rejecting intervals that cross a restart.
Client overlap does not establish coalescing on any replica.

Each row-deadline reservation binds the replacement roots to the end and all authenticated commitments of one atomic Logkeeper append.
A singleton uses its frame commitment and a multi-frame append uses the signed root of its ordered commitments.
`decided_row_deadline_roots` resolves the historical segment and checks the requested position in the immutable `PlainBatch`.
Logkeeper's `PlainBatch::new` checks the ordered root for every provider, including a late read from trimmed history.
The consumer verifies the header, replication, bounds, span and signature separately.
Logkeeper's `Plain.Path.batch_seal_verifies_every_interior_position` supplies the point witness from these inputs.
No separately supplied point path is consumed here.
The frame encoder caps overhead above ciphertext for every frame, including a genesis with a signed birth.
The continuing-frame bound remains tighter, and both bounds include the opened frame's stored-length field.
Settling through a fence or terminal cut selects those roots only for the exact append at or below the recovered end.
An immutable database's segment keepers must lie in a failure domain no mutable database's segment uses; Logkeeper's keeper placement does not yet take the lineage policy, so this is owed (`ImmutableReplicasApartFromMutable`).
Created and empty-loss genesis frames use offset zero.
A fork's birth, filtered or not, uses the version of the root it is born on as its offset, because every log begins at position zero, and its filter is staged at that same address.
Before a declared-loss successor first seats, the log checks its cold root basis against the exact durable checkpoint or birth basis of the predecessor's checked `End`.
An invalid annex on that same `End` prevents the successor from acquiring its first Hot seat.
The successor genesis authenticates the logical cut in the inherited fold.
Copied adopted frames prefix the shared sectioned log body with the giver's big-endian version.

## Reverse restore pages

The [reverse-page model](../../verification/rtdb/RTDB/Serve/RestoreChain.lean) asks whether a further list of older signed records is admissible.
An older interval must leave every newer cap visible.
Checking only neighboring entries misses a chain with markers 12, 10 and 7 and respective caps 5, 8 and 3.
The last open interval hides 5 even though it leaves 8 visible.

When the next marker is `m`, only previously seen caps strictly between 0 and `m` can still be hidden.
Retaining their membership bits suffices for every continuation with the same physical and time bounds.
To detect a particular position `q`, choose the older interval from `q - 1` to `q + 1`.
When `q + 1` is below `m`, first use a marker at `m` with cap `m - 1` naming `q + 1`.
The first interval hides nothing and the second hides exactly `q`.

The model realizes every subset by a valid descending prefix of `m - 1` records ending at the same bounds.
The chosen caps increase from 1 to `m - 1` and an unchosen position uses the current marker's immediate predecessor instead.
The last record has slot and commit instant `m + 1`.
Hence all `m - 1` bits are necessary in the worst case, even with no requirement to return the prefix itself.
This is a projected observation bound for `m ≥ 2` and enough earlier slots and instants.
The construction fits the native scalar ranges when `2m` is below the reserved upper timestamp.
It assumes no limit on the number of records already divided into pages.
Issuer reachability and wire delivery remain separate obligations.

The production [restore boundary](../../rust/crates/history/src/basis/reverse.rs) keeps the required version, exclusive physical slot and commit instant, and a sorted vector of unresolved caps.
Each accepted step compares the largest remaining cap against the new one.
On success it drops the suffix at or above the next marker and appends the new cap only if still at risk and distinct.
Each pushed cap can be popped once along a walk.
Over `n` records from an empty boundary the loop inspects at most `2n` vector entries, counting the final surviving entry in each suffix search.
The vector uses one word per live cap and may retain unused allocation from an earlier step.
This sparse representation does not attain the dense worst-case bit bound.

A [page verifier](../../rust/crates/adapter-services/src/protocol/seal_evidence/chain_page.rs) returns `More(next)` only on progress.
Use `next.marker()` as `from_marker` and `RestoreChainStart::Continue(next)` to check the reply.
This binds the database and carries the order and cap obligations over the page break.
A bare `FromMarker` starts a fresh query.
Retain a copy before verifying a reply if a refusal must leave a retry possible.
The server's [page walk](../../rust/crates/cell/src/seal_history/restore_walk.rs) uses the same step for each record.
It names a record for reading only at or above the floor observed by that request.
A name strictly below that floor ends the page as `Floor`, even when the page is also full.

The [Verus comparison](../../verification/verus/restore_spans/pages.rs) checks two disjoint slices of an arbitrary history split at any index.
The second slice receives the issued boundary.
Reading back to birth accepts exactly the histories admitted by forward checkpoint validation's `legal` predicate and strict physical order.
The [receipt lifetime proof](../../verification/rtdb/dependencies/receipt_lifetime/proof.rs) also checks the actual projection from [opened records](../../rust/crates/frame-evidence/src/frame_header/restored.rs).
It uses the Logkeeper position type from the shared revision and verifies that the predecessor names a version even when its physical slot differs.

The [paged walk proof](../../verification/rtdb/dependencies/restore_pages/walk.rs) runs the client's own page verifier over any number of replies of any size.
Each verdict is stated against the complete newest-first history, without reference to a page or a boundary.
Resuming with the issued continuation accepts exactly what one page holding the same entries would accept, for every start and every claimed end.
Every reply must be for the walk's database, make progress and name the marker its last entry names.
A continuation opens no page of another database, and a cap from any earlier page still refuses an older interval that hides it.
A walk from a verified head to birth accepts exactly the histories the forward checkpoint validator admits in strict physical order.
The caller authenticates each record and any early floor before the verifier sees its fields or position.

The [served walk proof](../../verification/rtdb/dependencies/restore_pages/served.rs) runs the server's page walk against the same client verifier.
Each request may observe a different floor.
Over any complete history the client accepts every page and each nonempty page limit makes progress.
The client finishes with every restore back to birth, or omits only restores strictly below the last observed floor.
The proof assumes the retained index returns the recorded restore for each marker the walk names.
Record authentication, floor evidence and async reads are outside both proofs.

## Keeper inspection

The passive [segment shipper](../../rust/crates/log/src/recovery_history/segments.rs) uses Logkeeper's `KeeperInspection` on the pool port.
It binds the installed successor to its predecessor and compares the certified end and digest before considering an existing manifest.
Logkeeper checks the retained fence, reads the ciphertext through the full chain and checks each returned chunk against that chain.
Both passes check signed writer batches with their positioned plaintext commitments, including batches spanning archive objects.
The second pass must reproduce both the chain and the commitments at each boundary.
RTDB writes the archive's 16-record objects and publishes their v2 manifest last.
A previous manifest cannot acknowledge an export under this rule.
The same extent partition selects the objects to tombstone on retirement.

[Keeper release](../../rust/crates/log/src/database_scope/keeper_release.rs) uses the same read-only API to ask whether a store holds a segment.
Logkeeper checks fresh signatures, store identity and the time after which an absence is final.
RTDB retains the signed answer from that inspection and supplies the recorded destruction of each eligible missing store.
Logkeeper checks the complete set against the stored genesis before issuing an `UnheldSegment`.
For an empty predecessor, the scoped register retains the genesis by segment id because no frame pack exists.
Logkeeper's `SegmentGenesis::verify_kept` verifies the writer binding and the carried evidence, including the predecessor's fence and signed tip or empty chain.
The pool feed and recovery use this same decision. RTDB compares the independently observed predecessor, feed and any held seal.
The issuance time comes from Logkeeper's genesis or the exact predecessor header retained by its successor.
A refusal or unverified reply, including a malformed response, counts as an answer and leaves the duty open.
An authenticated replacement can identify its own store only.
RTDB supplies the read-only absence probe deadline and decides whether an operator's destruction record covers an original store that did not answer.
Logkeeper distinguishes silence from a reply that began before the deadline and stalled.
Both the hot fence and the last predecessor probe count that incomplete reply as an answer.
The covered drop retires only the key.
[RTDB's durable release ledger](reclamation.md) selects the outstanding members for every physical release, including the first.
RTDB checks the database, pool and requested membership.
Logkeeper alone checks both key tombstones for release admission and reports each member's outcome over the drop, any required fence and the retried drop.
An unadmitted request supplies no evidence and leaves the ledger unchanged.
For a physical release, `ControlRecords::destroyed_keeper_store` passes only a `RecordedStoreDestruction` through the ledger.
Its constructor takes a register observation, checks the full key and family against the cell and the stored identifiers, and requires a nonblank audit statement within the operator's byte limit.
`DatabaseLog::release_members` matches it to its own cell and the requested keeper and store incarnation.
Regional reconciliation still resolves uncertain key retirement for the journal.
A final signed release clears the debt.
Otherwise, an answer anywhere in that exchange blocks an operator override unless Logkeeper can attribute every reply to a replacement store.
RTDB uses the exchange itself, so a second probe cannot overwrite an answer with silence.

## Whole packet observations

`DatabaseLog::open_frame_batch` derives the next LSN from the signed predecessor and the number of accepted openings.
`PlainBatch::new` fixes the count from the ordered commitments, with a limit of 4096.
A short page can advance the read if its quorum covers the signed end.
Every row comes from a Logkeeper `AcceptedPage`, which exists only for dense rows that whole signed packets and a quorum or certified end admit.
A reader takes a row's packet from its own page with `page.packet(at)`, so a row and its packet never come from two reads.
Each reader checks that the page is of the segment it named and starts at the position it asked for.
A replay scan also carries the page's `Tail` and refuses a page that does not continue it.
A scan starts with no `Tail`, so its first page is joined to the replayed state by the Fold's own chain.
A weaker answer can stop the attempt without revoking an earlier observation.
`LogEnded::certify_held_tail` checks the segment chain and each position before recording coverage.
A crash before completion leaves the certification unavailable and no inferred retry authority.
The passive read retains at most one packet of openings plus a page before path construction.
At one member per successful page it requires at most one successful read per member, excluding retries and the original batch lookup.

## What RTDB owns between two logs

Logkeeper opens, seals and ends one log, and knows no other.
RTDB composes the lifecycle of a database from those acts, and states in the annex of an ended head what continues the database.
[`head_end`](../../rust/crates/log/src/ended.rs) is the one judgment of an end, over its cause, its order and its succession.
A reader of `EndCause` alone cannot tell a split from a decision to close.
An ended head whose cause and annex disagree is `Corrupted`, and is never read as a drop.

Every log begins at position zero on the empty chain.
`ForkRoot.at` and the surviving cut of a loss are positions of the parent's log. They name what the child was born on and order nothing in the child's log.
A child that never sealed ends at zero.
A floor that it inherits stands at zero of its log (`Committed::floor_lsn`), below every record of its own.
The control record of a loss names where its successor starts: a position, its chain and the database whose log the position is in (`Survivor`).
That is the database which the lost one was born of, where the lost one had no root of its own yet.

Each transition stores what it names before the write that names it.

| Transition | Order of its writes | What a crash before the deciding write leaves |
| --- | --- | --- |
| Fork | the parent's root pinned in the edge, the child's root, the child's head, the link | An edge without a head. A retry creates the head, or the edge expires and refuses the birth. |
| Split | the children born and published, the evidence, the End of the parent with their names | A live parent, children that are its ordinary forks, and evidence that no head names. |
| Declared loss | the successor born, the evidence, the End of the lost log with its name | A successor that serves nothing. A repeat takes it again, or its timer ends it. |
| Unborn retirement | one create-only tombstone at the head key | An empty slot, where a birth can still win. |

The tombstone (`rtdb/unborn-head/v1`) names the cell, domain, pool, database, feed key, reservation and decision.
It is the one RTDB object at a head key, and so in Logkeeper's bucket, because it has to race the birth on the same slot.
It stands where a head would stand, so a birth and a retirement race on one key and exactly one wins for good.
Every read of it as a head is refused as retired unborn.

The segment keys of an ended log go once each successor that its end names is settled: the children of a split and the successor of a declared loss.
A published root of the successor's own register settles it, and so does its admitted disposal.
A pending root settles nothing, and a successor that cannot be read is unsettled, whether or not the lineage manifest links it.
`SettledChildren` carries that judgment to the drop, which answers `Busy` until it holds.
An ordinary fork is no successor. It begins on a stored root and reads its parent's patches, and never its log.

## Names

RTDB names a database by cell, domain, pool and id (`rtdb_domain::placement`), and Logkeeper names a log by cluster, scope, owner group and log.
[`log_address`](../../rust/crates/log/src/log_address.rs) is the one place that maps between them.
It is total towards Logkeeper, and it checks each name that it reads back.
