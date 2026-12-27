# Erasure

The family ledger entry carries the erasure dependency stamp of the ordered erase when one was supplied.
A member resolving that erase carries the same stamp in its own transaction and ledger entry.
An admitted mask includes stamps from the entries in its committed prefix, including entries above the selected data cut.

The committed erase ledger supplies the family mask and the R53 purge receipt accounts for physical settlement across the family.
`rtdb-erasure::settlement` reads an erase's settlement and its reported state from the issuer's erase ledger and progress records alone; `rtdb-database` serves EraseStatus through it and arms erase collection once it archives a settled receipt.
The purge follows each member's registered current, retained and fork-birth roots, and carries prior members forward until authenticated disposal and regional lease expiry.
The issuer publishes one sealed ledger entry and raises its one monotone masking mark after key publication.
The publisher opens the winning entry at the folded notice's issuer and position before publishing any keys.
Its admission time and exact set of typed operation ordinals must match the folded notice, even after a lost reply or writer replacement.
The winner keeps its recorded custody scope and in-flight bound.
The purge archive compares the same time and ordinals again before retiring the ledger selector.
The ledger and mark readers refuse retired fields, including anchor lists and historical publisher marks.
Router retirement follows the original issuer's erase and waits for issuer coverage, judged landings and regional settlement.
The due queue accepts only canonical Home router-retirement and hold-close invitations for these erase duties.
A recovery journal can use a lineage attachment for a descendant-issued unit under the same ordered evidence as Adopt.
The parent records the unit and subject in `sys.unit_lineage_attachments` until an Adopt creates the live binding.
Family subject pages walk the two relations in order at each member's fixed intake cut under its current erase mask.

See [the erasure specification](../../spec/erasure.allium).

The typed table, source-cell registration and first-split scan share the exact `sys.held` identity.
Built-in read visibility uses that same identity and scopes reads of the stored copies by their `hold` label.
Owner routing also uses that identity for the base table of held index entries, whose writes follow the copy's source cell.
Native transaction arms reject row and catalog effects targeting the hold table or its backing indexes.
The typed hold judge validates the outer hold unit, the unit of the record, held units and exact generation attachments before emitting the row and its derived entries.

## Retirement evidence

The K11 walk includes every current registered fork-birth catalog until its database publishes its own replacement.
The planner and audit share one passive file-content reader for exact version and attachment inspection.
The audit can inspect pages from the data footer when the metadata key is gone.
Otherwise it holds every page to the digest in the file's page directory, and so does the patch before it re-encodes one.
The planner retains its own routing prerequisite and view-specific cache.
It reads the retained-root register before the open fork edges to catch roots transferred from the register to an edge.

The single-log progress codec accepts only the current fact kinds and fields after verifying the named digest.
A later disposal pays from its own issuer job even when its member log ended before the original erase.
The seal binds both coordinates, so archive and adapter can reconstruct exactly the same regional obligations from the discharges.
The ordered issuer positions still name which progress records to include once across repeated uses.

The first family birth commissions local-only storage or the recovery bucket under the founder in this storage domain.
A child, moved writer or imported image reopens that binding before admission.
The sealing writer compares it again and freezes the exact name in the ledger.
The archive keeps it beyond ledger retirement, so a different bucket with an identical Replica line cannot replace it.
A name identifying one immutable physical medium remains a provider premise.
The pool signature attests the resulting surfaces and discharges, without exposing bucket names or certifying copies outside the domain.

The durable birth path in `put_birth_root` calls `record_child` or `record_loss` before publishing a dependent birth object.
Each link helper calls `custody::register` before its live indexes.
A stopped link can leave an obligation, and no retry can publish a child while skipping registration.
Split verifies reserved forks against the source cut, movement keeps the UUID, and router detachment changes no custody identity.
A replacement founded in another Cell starts a local tree and cannot certify remote destruction.
The permanent register survives disposal of both manifests and removal of the floor hold.
The writer and erase plan walk those edges, so an already released parent still leads to its restored descendants.
Each completed scan depends on authentic linearizable tagged reads, conditional writes, permanent storage and SHA-256 binding of predecessor bytes.
A racing registration may also be seen, while later births owe the inherited mask and their own reviews.
The historical claim retains identities without images independently of catalog selection.
Until disposal admission, an interrupted birth without an image refuses this pass without permanently marking the child retired.
A settled member disposal still needs keeper time past its lease, and its log end remains distinct from the paying issuer position.

A settled cut cannot replace the custody index.
Compare a released child with no further registration to one with an interrupted registration under that child after the scan.
The old archive is identical, but the next writer must include the new ID and the worker owes its review.
A helper paused in `finish_child_edit` after reading the birth can repeat the custody write after disposal, before rechecking the child.
A changed parent cannot cancel the old route.
No atomic subtree seal against every helper exists.
Even a sealed subtree would need its exact per-root reachable IDs for future masks and audits, including negative membership queries.
Keeping the edges also leaves birth paths, restore cuts, old readers and disposal leases under their existing owners.

`ErasureRecords::state` lists the issuer first and the other log keys in ascending order.
`PurgeArchive::publish` checks the stored proposal against the entry and mounted medium before one CAS replaces it with `PublishedDelta`.
A stop leaves either the full invisible proposal or the compact winner.
A losing publisher reopens the winner and compares the entry again.
The member map already supplies every discharged ID, but two receipts with identical discharges can differ by a loss predecessor requiring only log review.
Retain precisely those extra IDs and the original Log line, whose count and digest are checked against the reconstructed order.
For R reviewed databases and D member discharges, the published list shrinks from R to R−D identities.
Reopening merges the ordered extra reviews and map keys backwards in the expanded vector, skipping the issuer key and reserving slot zero for it.
The gap between unread extras and unwritten output is one plus the number of unmerged nonissuer keys.
Equal keys are emitted twice so receipt validation still rejects overlap.
Expansion costs O(R) time with constant scratch beyond the resized vector.
Including receipt validation, publication and reopening still use O(R log(R+1)) time and O(R) temporary space.
The archive still needs O(R) identity and discharge state, plus the other receipt evidence.
Ordered removal still requires current review, including later sources and reader deadlines.

The permanent register at `lineage/<parent>/history/head` holds up to 128 distinct children in registration order and a monotone version floor.
An empty first page requires a positive floor.
A frame has a format byte, parent UUID, big-endian u64 ordinal, 32-byte predecessor digest (zero at ordinal zero), a big-endian u64 floor and packed UUIDs, at most 2113 bytes.
A registration attempt reads the parent head and searches older pages for an existing child, at most max(1, ceil(d/128)) tagged reads for d existing children.
A positive floor adds a child head read and at most one successful child floor write per attempt.
A new child costs one create or conditional replacement plus one identical-byte publication at `history/<ordinal>` when rolling a full head.
Immutable pages encode zero for the floor so concurrent helpers freeze identical bytes across a floor advance.
A new branch installs the observed floor in the child before appending under the parent tag.
A lost race may leave a stricter child floor but cannot publish a stale cut.
Filtered projection acquires the identity before writing any child file and the link checks the floor again.
The permanent append precedes the helpable link edit, so interruption can leave an outstanding identity without a readable image.
Only an installed matching link bypasses fresh admission, and disposal retains custody independently.
A lost CAS reply leaves the new edge discoverable if it landed, and retry searches again without deleting anything.
Building d children can cost quadratic work and contention can force unbounded retries.
A never-created head means no registrations only under the provider's durable, non-rollback contract.

The passive `custody::scope` future walks each parent newest first, rejecting duplicates within a parent while allowing aliases and cycles across parents.
It follows the next lower ordinal with the digest supplied by the successor, including across yields.
After discovery it rereads every head, including absent leaves, and refuses a changed generation.
Each matching interval contains the end of discovery, so the accepted closure is exact there.
Before the final retirement scan, each inheriting head closes the reviewed prefix by CAS.
The issuer closes through its erase position and a descendant through at most its shared ancestry cut.
Branches off a declared-loss predecessor intersect the cuts along both paths to their common origin.
This costs one ancestry walk per reviewed member and at most one successful floor write per member, apart from contention.
An earlier acquisition survives in the scan or prevents agreement with the reviewed names.
A later first acquisition must pass the floor and still inherits the family mask.
A partial fence grants no payment, and repeated arrivals can postpone retirement indefinitely.

A filtered retry can name the same child as an earlier review while owing a different native upload.
The hosted path arms cleanup and records Writing before selection.
`Forks::filtered_birth` checks the supplied attempt before permanent acquisition, so an already closed or foreign attempt leaves no new child.
An abort after that read can still strand a permanent name and cannot cancel another owner's pin.
A stale cut must read the parent before its floor advances or fail even on a duplicate name.
After the matching rescan, `retire_erases` therefore asks `fork_uploads_in_flight` for every member, including those with cached image evidence.
An old-cut attempt still owing a transfer at the end of its scan was continuously represented throughout it.
This relies on complete listing of continuously present keys and the same domain and child at both ends.
The scan adds one listing per member plus one read per returned attempt, in pages of at most 128 with cursor history per scan.
It establishes physical transfer settlement only.
Claims, reachable contents, regional key retirement, reader leases and the archive remain independent obligations.

`NodePoolDueWork::collect_fork_staging` drains one reserved handle per visit and retains the timer on logical closure with physical debt.
An allocation whose token was never recorded stands in no row. Its writer cancels it, and after a crash only the provider ends the empty upload, by its own expiry.
On a fixed drained family with H unpaid handles, one exact outstanding payment landing in each W service steps suffices within H × W steps.
A provider timeout, repeated interruption before payment or perpetual unrelated Writing rows give no such bound on a successful scan.
`resume_archive` arms Collect on Reviewed only with retirement windows enabled, and a pending Collect returns NotYet.
Default host configuration supplies no retirement authority.
Even enabled collection needs every earlier candidate to clear, a matching archive, keeper time, responsive stores and an uninterrupted final publication opportunity.
A new permanent child missing from the immutable settlement can block this prefix forever.
Status delivery needs a further successful exact read of the journal and archive.

Only the complete sorted vector excluding the root escapes to the writer or loss-aware worker.
Cancellation destroys the continuation.
The committed notice supplies the issuer and position independently of which ledger keys a listing happens to return.
Under the commissioned medium, `EraseLedger::scope_to_seal` opens that exact key between retirement checks.
Before entry creation, even a completed graph walk or landed subject pages leave replacement owing a full pass.
After creation, including a lost reply, the winner fixes the original scope and a replacement spends zero traversal reads on that proposal.
An unreadable or retired entry refuses, and racing creators still adopt the first seal.
Arming, key publication, marking and the acknowledgement deadline remain separate obligations.
The worker always walks from the current loss root.
For example a new edge below a previously reached child leaves the frozen entry unchanged but adds a discharge to the next claim.

For N reached identities and outdegrees d(p), a successful pass issues zero LISTs and exactly R = 2N + Σ max(0, ceil(d(p)/128) − 1) UnitStore tagged reads.
Provider retries and physical transport requests remain external.
A cooperative turn issues at most 128 reads and decodes at most 16384 children.
For fixed returning reads and resumed polling the pass needs ceil(R/128) such batches, independent of I/O suspensions.
For example 524287 leaves need 4096 root pages and 524287 leaf probes before validation, exceeding the former 524288-call limit.
The identity ceiling remains 524288 including the root, with one transient map key per identity across pending and observed, plus one generation per observed parent.
A visit number starts at one and strictly increases with the observed count.
Each identity stores the last visit that named it, initially zero for the root.
Equality detects a repeated edge across pages, while an older stamp admits a cycle or shared child without scheduling it twice.
This replaces a duplicate tree of up to N extra keys with one machine word per identity, trading space on narrow walks for less peak storage at high fan-out.
Page scratch is bounded independently of N and total scratch remains O(N) plus provider tag bytes.
For E distinct edges the local cost is O((N + E) log(N + 1)), including ordered result construction, with E at most N squared.
Permanent registrations retain O(E) edge data because a later walk can start at any parent.
Two histories with identical issuer closure but different immediate parents can disagree on a descendant-issued erase.
The entry retains only one CBOR byte string of 16N payload bytes for the scope, replacing nested arrays of individually encoded octets.
The issuer precedes the sorted descendants, so scope order and every individual discharge obligation survive packing.
Opening that entry still costs linear scope bytes, in addition to its other fields, and publication still opens its subject pages.
Skipping an absent leaf probe on a fresh walk would miss a first registration there.
A limit refusal, failed read or concurrent change yields no scope.
Permanent stalls, repeated changes or cancellations have no cumulative completion bound.
Selection and completed discovery cannot settle a disposal, replace a lease review or acknowledge an erase.
A backup count comes from the captured head's pre-erase pins and never substitutes for the dated image review.
A positive sweep or puncture base needs the exact logged sibling even when a listing loses the base.
Loss links add reviewed logs independently of the member discharges.
Ordered retirement reopens later contributing jobs for current regional deadlines and complete reviews without arming additional work in the exact invitation.

Native, wire and archived purge reports share `PurgeEvidence::report_at`.
Each decoder checks strictly increasing member IDs, shredded positions and complete kept-total identities before building collections.
A kept total binds a nonzero database, a typed table and declared index name, a positive generation and the projection digest.
A request can precede or coincide with its erase. Observation bounds every dated witness, including an open log hold.
The archive stores the original receipt. A later retirement preserves the original evidence and adds a floor strictly above the erase position.

Hosted EraseStatus archives the first complete R53 receipt at the issuer's erase cut.
The archive requires the committed family-mask digest, the issuer's durable settlement and every surface settled.
The first complete proposal reserves the evidence and its original observation time across repeated requests.
The same register advances once from prepared to published after an issuer and position specific AfterErase invitation is armed.
An early fire may publish that proposal itself.
Once the receipt is published, status answers with it, before and after retirement.
Until then an erase that settled is still pending, so nobody is told that an erase is purged without a stored receipt.
A database also answers for an erase of an ancestor, because that one can have ended (`inherited_erase`). It reads the published receipt first, which outlives its issuer, and then the issuer's ledger, which stays while a child is linked to it.
The answer names the issuer in `erased`, and `issuer_lineage` carries the signed births that lead from the database that was asked to it. `ReplyVerifier::pending_erase` and `purged_erase` check each birth under a writer that the cell certified for its child, and refuse every other name (Verus area `erase_ancestry`).
A receipt that is read this way does not say that its ledger entry was retired. A pending answer has no `holds` there: a legal hold and an ordinary wait look the same.
A receipt is made only from the issuer's ledger and progress, and the disposal of the issuer deletes both. So before that each open erase gets its last word (`collection/last_word.rs`, Verus area `erase_last_word`). The pass publishes the receipt of every erase that settled. For another it waits while something of the issuer can still be read, a decision about legal holds on its loss is open, or no operator stated the storage of a lost region destroyed that the family was imported from. No time ends these waits.
Once everything is gone, a line that waits for the ended issuer itself never comes, because the issuer's records go before its disposal settles. Without a relative no pass over the family runs either. Then the pass stores at once that the erase can not be proved. For any other open line it waits until the legal deadline at the latest.
But while a relative still reads the ledger and a line is open about what relatives store, nobody can say that the content is destroyed. Then the erase stays pending past the deadline too, and an operator is told of the late erase.
The record (`erase-unproven/<domain>/<issuer>/<position>`, `rtdb_erase_ledger::unproven`) names each missing line. EraseStatus answers with it as `EraseUnproven`: destroyed but for the copies under legal holds that its `held` counts, and not provable. It is no receipt, and `ReplyVerifier::unproven_erase` gives it apart from one. The pass gives the receipt up at the receipt's own register first (`PurgeArchive::give_up`), so an erase is told one of the two for good.
A relative that lives on can publish a root over files of an older mask, with the erase job only armed. It stores that fact and then counts it at the same register (`PurgeArchive::owe`) before the root is published. The pass reads the count before it reads what is missing, and the receipt is given up only over that count. So no last word lands that did not know of the root.
A receipt is proposed over the same count, read before its evidence (`receipt_step::proposing`), and it is not published while a relative owes a root.
A root that is owed after the last word is told beside it (`EraseUnproven.may_remain`, with the database and the time). While it names a database, nobody says that the content is destroyed. It names none once an audit judged the roots or the database is gone. A pass for an ended issuer goes over its living relatives (`erase_among_relatives`): it rewrites and audits what they read, as while the issuer lived, and so it settles that debt.
If the pass stopped after it gave the receipt up and before it stored the record, a root that is owed since keeps the erase pending in the same way.
Everything else of the ended database is swept while the ledger waits. The disposal settles later by that wait, without such a relative at most until the legal deadline, and so does an erase of an ancestor that needs the settled disposal.
A damaged record of an erase keeps its ledger until the bytes are restored, and an operator is told. So does a record whose key is lost, and one that this build does not decode. The other erases of the issuer get their last word meanwhile, and everything else of the database is swept. `RtdbErasureLedgerShort` names the position, the object and the way out: a node of a build that knows the format, or the object and its keyring put back from a version of the bucket or from the recovery copy. Where no copy opens, no act ends the wait. The erase then stays pending and its ledger and progress stay, because nobody can say what it named. An operator must not remove them. A ledger whose masking mark is lost gets no last word.
A regional replacement answers for its source too, although the source's ledger went with its region. The certified image names each erase at or below its cut that had no receipt yet (`rtdb_erase_ledger::carried`): the position, the times, the operations, and what the erase took from the holds. No unit, no name, no asker and no hold's id is in it: a hold is a digest (`HeldLosses.holds_digested`), and so is the set of its units. A digest confirms an id that somebody guesses. For the holds this is accepted. The digest of the units ends with the image and is not in the record that the import keeps. An image that cannot name them all is not made.
The image also names, by issuer and position, each other open erase whose rows an entry of the source names (Verus area `image_names`): one that the source resolved, one that it has resolved in part so far, and one of its own that came with a native transaction and so has no operation. The import keeps no record of those. It only has to mask them.
An erase of whole rows closes no unit, so no import accepts an image that names one, also where it came with a native transaction. The database is shown as not covered until that erase has its receipt.
The import refuses the image unless the replacement is born masked under every one of them with every unit (`image_export::answered_erases`). Otherwise its own files would hold the erased rows. So no file of the replacement holds them, and the import keeps each erase at `erase-carried/<domain>/<issuer>/<position>`. The receipt rests on the statements that the lost regions are destroyed (`settlement/carried.rs`). Until each is on record the erase stays pending and names those regions.
Such a receipt states no key home, so a verifier that accepts attested key homes alone refuses it.
`ErasureIssuedByAncestor` is left for a position for which nothing kept speaks, and for an ancestry of which a birth record is gone. In the embedded engine that is `rtdb.adapter/erase-issued-by-ancestor`.

The receipt states where its keys lay (`PurgeReceipt.key_home`): in two attested buckets or in local files.
A purge over local files proves nothing, because nothing shows that a deleted key left no readable copy on the disk.
The kind comes from the opened key home (`rtdb_keys::keyrings::PublicationKeyHome::kind`) and not from the deployment's configuration.
The home reads the settings of its own two buckets before it says attested. The versioning alone does not tell them apart: Logkeeper's file bucket also answers that it was never versioned.
It says what was found when the store opened, not what somebody changed later, and it does not speak for the key home of a lost region.
`rtdb_adapter_api::evidence::purge::verify` refuses every other kind and a receipt that states none. `verify_accepting` with `AcceptedKeyHomes::Any` is for development over local files.
The field is a section of its own in the sealed content, written only where the kind is stated. So an older receipt keeps its digest, and a verifier that does not know the field refuses a receipt that states it.

Beside a pending erase the status names what can hold it (`EraseStatusReply.holds`, `rtdb-database::standing_holds`), so an app whose reaction always fails hears of it at its first question and not from an alert near the deadline.
It is a bounded look at the head of the issuer: a wake on an erased place, by its enrollment, and a census counter or group that names an erased row or place without a live row.
**No signature covers it.** The signed pending statement is a message of its own, and a new field in it would break older clients.
It says what stands now and can hold the erase. What does hold it, the review of the images decides later, once every kept root reflects the erase. So an empty list never says that nothing holds the erase.
The look leaves out what no bounded read of the head finds: a wake that is settled and that only an older checkpoint still keeps, a kept root, an upload, a key lease, a log frame, and everything of another member of the family.
A wake ends in the head with the `Advance` that consumes it, also one that names lost history (`lost`), or with the withdrawal of its enrollment.
The checkpoint of an older kept root holds the erase until that root has left. The next root comes with the next flush, a minute after the write at the default age (`flush_max_age`). After it the older root leaves with the log that needs it, collection runs every ten minutes, and the review comes back every hour.

Status used to read the live settlement again even after publication, and that could turn a purged erase back to pending: a swap of a pass that was already running changes the set of keyrings, and the successor of a member that is lost later joins the members without evidence of its own.
Neither brings content back, and whoever was told that their data is gone must not hear the opposite later.
A reader without a reporter publishes too, and arms no review. An interrupted publication is completed by the next status.
No restore makes the receipt wrong.
The erase ledger is no part of a restored head, a read admits the closure of every erase before it opens a row, and the receipt waited for each root that the restore window or a fork keeps.
A writer that opens after the restore reads its own ledger afresh before it serves, and a restore to or below a retired erase is refused. In a fork that also holds for an erase of an ancestor, from the version at which the fork took it over.
Only a bucket that somebody sets back outside RTDB can bring content back.
Only an erase whose newest audit passed is published.
A failed audit is recorded under its pass, and each pass that registers a swap or rewrites a file owes an audit too.
Only a pass that read these records before it began and whose audit passed answers them, in its own `Settled` record.
The order comes from what that pass read and never from a time, so an audit that began before a failure answers nothing.
Until then the erase is pending, no member counts as covered, and the next pass walks and audits every member again.
A failed audit also withdraws a proposal that is not published yet, after its own record is durable.
A publisher reads the records once more between its proposal and the publication, so it sees the failure, meets the withdrawal, or was published before the pass looked.
Each failed audit raises `rtdb_erasure_audit_failed_total`.
A pass whose audit still reaches a row after publication raises `rtdb_erasure_reached_after_purge_total` as well, for an operator.
The answer stays, the job rewrites and audits again until an audit passes, and the ledger entry is kept until then.
A root, page, upload or frame that is still held after publication raises the incidents of the deadline, as before it.
The archive preserves a historical observation and bars further swap admission at that position, except while a failed audit is unanswered.
A successful review leaves one paced occurrence for this live archived cut until retirement or settled disposal.
The next visit rereads late registrations and loss links even when no new progress record names the added predecessor.
Each winning ReviewArchive claim increments a wrapping 64-bit turn in the existing issuer and position payload.
The claim CAS publishes the next turn before work begins, including when a later timeout, error or takeover strands that attempt.
A single selection can starve a sibling if every odd claim crashes and every even claim stalls on the same member.
The hosted collector selects the current and preceding wrapping claim turns modulo the freshly sorted missing frame or image set.
It joins up to two distinct DestroyFrames arms, each of which drives both reviews independently.
A wrap collision still leaves a second distinct offer when one exists.
A changed inventory can put a different member at either index.
No member identity, payment or cursor is carried by the turn.
Collection without a reporter reviews one outstanding image directly.
The caller joins this work with the regional barrier, so a failed ring cannot repeatedly suppress a member with the same turn.
The same rule puts two rings first in the regional walk.
Each pair of closes runs concurrently on the caller's task and both finish before the walk inspects either result.
A successful sibling follow survives interruption even if the other path never answers.
A retry obtains fresh scoped receipts for all rings.
Every live confirmation reads the primary after the last close.
Monotone revisions cover that common barrier even if a maintenance edit advances a path after its individual confirmation.
The review makes no simultaneous latest-revision claim at return.
All maxima must close before confirmation, including on an unchanged digest.
The prior witnessed wait remains applicable because an ordinary later revision preserves the floor and every earlier puncture.
A new attempt changes the digest even on the same ring.
A later follow does not reveal the outcome of an ambiguous send.
The final review independently requires regional confirmation, reader expiry, frame destruction and image retirement.
Every [segment retirement](reclamation.md#pending-segment-attempts) lacking a settled deadline can hold a frame, including a terminal operation awaiting regional confirmation.
The shared subject index handles claims, backoff and moves, while the existing shard summaries and queue supply restart discovery.
No restart pass lists receipts, issuers or ledgers.
An exact visit reads one committed cut and reviews its current digest and covered and lost members, even behind a blocked retirement prefix or with removal disabled.
A normal Pending answer keeps the invitation and requests ordinary cleanup.
ReviewArchive and DestroyFrames each have one escalation ceiling of executor service before yielding pending.
This is cooperative cancellation, so it assumes responsive polling and claim renewal I/O.
A stable set of M missing members gets a full rotation within M claims, or at most 2M across wrap.
Each such slot is selected again on the next winning claim.
With service for a slot on at least one of every two adjacent opportunities, that slot can therefore make progress within 2M+1 claims.
The same reasoning applies to the leading closes on a stable ring set.
Recurrent inventory changes, consecutive lost opportunities or a permanently unavailable service can prevent progress.
Each member still needs its own successful service, while the complete cut must fit a final visit.
With C retained cuts, there are C recurring obligations plus separate outstanding member and ordinary cleanup items.
One hosted review folds the cut progress at most three times, traverses the covered loss graph at most twice and offers at most two members.
With R distinct registered rings it holds up to R scoped closures for at most R closes followed by at most R confirmations.
The progress size includes every outstanding swap registration and its target list.
The graph cost includes enumerating each visited loss index and validating its children.
The per-issuer timer register, provider calls, retries, ordered retirement, and each member's own log, root, claim and lease inventories are separate costs.
Erase retries skip rebuilding that position and join the same closure and image review as collection.
Ordered retirement independently stops at the first held candidate.
Each pass tells `PendingRetirements` which candidate that is, and the node exports how many databases wait and the oldest age.
The age runs from `Windows::due`, the later of the policy's windows and the deadline of the erase, so an ordinary wait reads as none.
Each retirement commits the issuer, erase cut, family mask and sorted closed-unit digests to a SHA-256 chain.
A create-only record and a compare-and-swap on the issuer's retirement head precede deletion of the ledger entry and its selector pages.
Exact reads distinguish retirement from absence even before a retried collector finishes deletion.

Single-owner collection takes the minimum floor from checkpoint-verified published roots of the whole lineage, including recursive forks and loss successors until their disposals settle.
A member awaiting its first checked root holds the family minimum.
An in-progress disposal retains a separate family edge after unlink so it still constrains the floor until the disposal receipt lands.
The open erase register keeps at most 1024 entries.
When full, the newest span retains its first key, minimum legal deadline and final position.
A reader at 1024 can miss erase 1025 even when both share one deadline entry.
An erase leaves the register once its deadline has passed.
One that was late at its commit stays for the longest in-flight bound, a day, or the next erase would refuse every read that was open before it.
An individual admission can no longer be reconstructed for that span, so delivery below its end refuses and closure retires through its end.
A reader at or above the endpoint still owes the ledger check.
The checkpoint records either an admission time or a strictly later endpoint, and the continuation digest includes each observation even after an earlier closure.
`check_erased_since` sends the database cut and last restore marker captured by `EraseBasis::erase_head`.
`WriterControl::EraseInflight` refreshes even for fixed and followed row sources and rejects a fenced refresh or recovery in progress.
`HeadState::erases_since` requires the same database, sufficient folded version and unchanged restore marker before asking the bounded register for its suffix.
The fold and `taints` use the transaction receipt version and system time, so `recorded_deadline` reads only that version and compares the time.
A missing entry, including an effect with no notice, requires reopening the read.
A neighboring entry or a later policy increase cannot extend the window.
The writer returns the minimum only after every lookup succeeds, together with the same metadata for ancestor retirement checks.
Equal ledger frontiers do not replace boundary comparison, and a missed coordinate without a recorded deadline refuses.
Beyond replay and fresh mask acquisition, one release visits at most 1024 open entries and checks retirement for each ancestor.
For M mask contributions and D recorded times, comparing ordered masks and scanning overlapping deadline ranges costs up to O(M log(M + 1) + M D) time and O(M) temporary ranges, in addition to the held catalog, masks and provider work.
The independent mask deadline participates even for an empty suffix.
A nonempty minimum requires a fresh keeper upper bound strictly before the cutoff less the delivery margin.

Collection judges the witness window, decision lease plus skew and recorded in-flight bound against the keepers' witnessed lower bound.
It preserves the joined protection-generation floors when retiring exact-generation evidence.
For each protection, `GenerationFloors::of_arm` takes the maximum successor of the selected erase generations.
An application entry and an owner share both carry the recorded request and the submit frame.
The recorded request (`family/request/recorded.rs`) keeps the arm the answer applied, or the arm a bound had no room for, and a commitment to every other part.
A refusal by the window or a fence, a native write and an arm that was not selected leave only commitments, so a frame after an erase carries no content of the closed unit.
A full bound keeps the arm it denied while its units are open, and a later erase of one of them bounds that frame by position (`frame_bound::BoundingRoot::judge`), whatever the frame holds.
Its receipt depends on the same units (`Submit::denied_units`), in the hosted and the embedded engine, so that erase redacts it.
`Submit.blinding` is an optional value of 32 bytes. Each part is committed to under a value derived from it, and only the value of a kept arm is in the record.
The value must be one that nobody can compute from what the log and the receipts hold: a random one that the requester deletes, or a keyed hash of the retry key under a secret that is never in the log.
The blinding holds only if the retry key is not itself computable from the content, because RTDB keeps the key in the frame and a digest of it in the receipt.
A Submit without the value, a Publish, a native write and a SQL write keep the weaker claim: whoever holds the frame or the receipt can test a guess of the whole request against it.
A frame's commitment ends when its segment is dropped, and a receipt's when it expires or is redacted.
The receipt of a refusal by the window or a fence depends on no unit, so no erase redacts it, and under a perpetual key it stays.
An expiry sweep, a reclaim of bound rows and a seed of a bound carry no blinding value, and their retry keys are drawn and not derived from the page (`WriterCore::page_key`).
Their fingerprint is a plain digest of the page. The copy in the receipt ends at the redaction, or with the row: 60 seconds after the page no retry reads it, and the next compaction past the retry floor drops it.
The copy in the log frame ends when the segment is dropped, the one in a checkpoint with the checkpoint, and the one in a backup with the backup.
`TransactionRecord::decode` derives the transient map from the applied branch when the frame names erases.
Replay checks the ordered fingerprint, seat, branch, exact ordinals and whole map before adoption, including an empty map.
A missing ordinal therefore cannot suppress a close.
The raw register fold cannot decode that source and refuses batches.
After absorption the selected checkpoint and its complete ordered suffix supply the register, independently of receipt disclosure.
An unavailable page, missing prefix or substituted root supplies no initial value.
A close of generation four on protection P and the same close on Q yield different admission for P even behind identical visibility masks.
A paid notice and an unpaid one can have the same maximum, so recovery also retains issuer, position and exact debt until settlement.
The checkpoint cannot stand in for the family ledger of another owner or authorize a fresh retry.

For P distinct raised protections the omitted protobuf body saved 36 bytes per exhausted protection and 37 plus the minimum's varint length per finite one, plus framing.
An erase-bearing applied record costs another recorded request decode and arm scan before independent replay validation.
For B request bytes and U erase units this costs O(B + U log(P + 2)) time and O(B + P) temporary space.
A checkpoint still stores one such entry per fenced protection and a changed shared map can require a full copy.
No scan of older requests is needed at reopen.

`db_writer::stage_over` applies the ordered series edits before `InstantSeriesManifest::close_at` rewrites samples and feed events.
The exact set comes from `record_effect::closed_by` over marker puts and the family resolution bound to its issuer and position.
A replacement closing unit A preserves the prior retraction, while closing B can leave that replacement visible under the same generation floor.
An inherited resolution has no adapter frame and needs no series metadata.
This removes 34 bytes per distinct digest from the series delta and all section framing on a closure-only turn.
For E effects and U emitted digests the projection costs O(E + U log(U + 2)) plus marker key decoding, with O(U) temporary space.
Rewriting still scans the retained series blocks and feed, checks each attachment against the set and may copy the whole manifest.
A failed rewrite leaves the prior head installed.
The independent family ledger, markers and checkpointed retraction bits survive for their own observers.

`GenerationFloors::purged` projects the arm before joining the predecessor, so a preceding close at 9 cannot turn this arm's close at 4 into a notice for 9.
Exhaustion projects to the largest generation and an absent entry contributes nothing.
Checkpoint, capped fork and restore retain the joined minimum even when the visible rows coincide.
An old live lease for generation zero distinguishes an empty register from a close at zero.
Keep this fence while a delayed write or restored owner can name the protection.
Reusing the identity after dropping the fence can authorize an old wrapping, and reusing it with the fence can deny a new one.
Exact unit digests, held copies and unpaid notices have separate observers and retirement conditions.
A missing checkpoint or an unreadable suffix gives no authority to initialize a register.

### The setting that shortens a ledger

`domainStorage.eraseRetirement` is off, and it can't be switched on yet: a start whose configuration sets it is refused, and the refusal names the conditions that are open (`OPEN_CONDITIONS` in `rtdb_erase_ledger::retirement`). A condition leaves that list only by the commit that closes it. The rest of this section says what holds then.
The `domainStorage.eraseRetirement` policy supplies `witnessWindow`, `decisionLease` and `skew` as ISO 8601 durations.
Retirement is opt-in and `EnabledRetirement::authorize` issues its authority only when the policy declares both `typed.family-subject-scan` and `typed.unit-binding-adoption` in `producers`.
Startup returns `rtdb/format-unsupported` when either capability is missing.
The conditions that a retirement rests on, each with its check, stand at `EnabledRetirement`.
The units that an entry closed outlive it. It leaves only once the [runs of closed units](#closed-units-beside-the-ledger) hold it and each of its units is found there (`HeldBy::ClosedUnits`).
Both retirement setters and the retirement eligibility check require the checked authority.
Retirement relies on landing adoption that proves unit liveness and a root erase-by-name scan that includes bindings issued in descendant databases.
An enabled domain also requires producers to mint an unrepeatable incarnation and require a live-incarnation witness before using an existing unit.
A retired closure survives in the marker row of the database that ordered the erase, and in the runs. A fork cut before the erase, or a database restored to a cut before it, has no such row and asks the runs.
There a write that names such a unit waits while the writer reads its page between two turns, and so does one whose free unit a filter admits by mistake, about one in a hundred for each run. A recovery image knows only its own closures and asks no run. The rights and the guards of the write are judged before.
An erase that names a held unit names its own unit beside it, so both are in one marker decision and one ledger entry, and no database forgets the unit before its held unit.
The deployment bounds must cover every witness and lease that could still reference a candidate erase, including those admitted under earlier settings.

Once an erase retires, EraseStatus returns the family purge receipt with the minimum signed lineage floor and a digest committing to the retired ledger entries and closed-unit digests.
The pool signature covers both values.
Receipts issued before retirement retain their existing canonical encoding.
A retired entry no longer names the rows it erased, so no feed can tell a reader of them.
Every feed cursor before the newest retired erase therefore expires, for every table, since the frontier names no table either.
A follower that falls behind by more than the witness window has to read its tables again.
A guard whose basis lies before that erase is refused as `BasisRetired`, and a witness or a recorded answer from before it as an invalid witness, also for every table.
The refusal records nothing, so the client reads again and submits with the new basis.
A guard whose basis is younger than the longest of the windows below never meets it, and neither does any guard of a domain without retirement.

An entry retires only after its purge has settled and once it is older than each window that a reader can hold: the witness window, the decision lease with its clock skew, and the bound of a request in flight.
A follower that lags by less than the longest of them never expires for this reason.
One that lags by more expires for every table that it follows, if any erase after its cursor has retired, also where that erase touched none of its tables.
To expire only the feeds of the tables that an erase touched, the retirement head needs one more fact: for each table, the position of its last retired entry.
`retire_through` already holds the subjects of an entry when it retires it, so the fact costs no further read. It takes about 40 bytes for each table with a retired erase (an estimate).
An erase of an instant series, and a head that an earlier build wrote, name no table there and must count for every table.
This changes the stored format `rtdb/erase-retirement-head/v1`, so it is not done.
A deployment with followers that lag for long can set a longer `witnessWindow` instead, and keeps more ledger entries for it.

What the erase took from the holds stands beside the receipt, outside its seal, and the stored receipt keeps it after retirement.
An operation that requires retired erase evidence receives the retryable `EraseRetired` conflict, which asks the caller to re-plan at a current basis.

## How large an erase ledger may grow

A database holds the masks of its own ledger and of each ancestor's in memory, because no read can go without one.
They cost 192 bytes for each subject (`SUBJECT_BYTES`), with every copy of them included. `rtdb_fold_core::erasure::Held` counts the subjects, for what the readers hold and for what a new erase would add.
A whole row and a unit posting are two subjects each, one more version is two, and the first version of a row is three.
So a row of one version with one posting costs 960 bytes.
The entry of an erase is one subject more. An erase that closes units has one for its place in the family, and two for each unit. So an erase of one unit that carried one such row costs 1,728 bytes, and one that reached no row costs 768.

New erases may fill `domainStorage.eraseLedgerBytes`, by default 256 MiB, or a quarter of the node's execution memory where that is less.
The default holds about 150,000 erases of a unit of its own with one row of one version, 280,000 such rows under units that are closed once, or 700,000 more versions of rows it already holds, over every erase the database and its ancestors ever recorded.

- Above half of the setting, `rtdb_erase_ledger_filling_total` rises at each growth and with each new writer.
- An erase that would lead above it is refused as `rtdb/overloaded-erase` before it is recorded, and `rtdb_erase_ledger_full_total` rises. Nothing is erased, and a repeat changes nothing. An erase that writes copies under a hold ahead of its record needs room for their removal too, and is refused before the first of them. The refusal states the bytes to set. The operator raises the setting on every node, up to half of the execution memory, and gives the nodes more memory above that.
- Reads, new writers and the resolution of a family erase are never refused for room. A fork can neither refuse nor foresee what its ancestors erase, so it reads on above the setting, and only its own new erases are refused. The operator is told all the same.

The ledgers are charged to the memory of the whole node and not to the database's fair share of it, as the root pages that an opened head keeps are.
A node that has no room left serves the reads and holds the ledgers beyond its budget, and the count of growing ledgers says so.
Nothing shortens a ledger unless `eraseRetirement` is set.
A marker beside the ledger says through which erase it is settled, and which roots of the family hold nothing of those erases (`rtdb_erase_ledger::settled`). Each reviewed erase adds the next marker, and nothing is removed for it.
An opening from one of those roots leaves the rows of the settled erases in the bucket ([how](settled-erases-proposal.md#which-roots-count)).

### Closed units beside the ledger

`rtdb_erase_ledger::closed_units` keeps the units of the settled entries where they need no memory but a filter of about ten bits each.
A run holds every unit of a range of entries, in pages of about 1,024 units, below `erase-ledger/closed-pages/<database>/<run>/`. The digest of a unit chooses its page.
An empty marker below `erase-ledger/closed/<database>/` names a run with its entries. It is written last, after the pages, their keys and their copies for the recovery region. A crash before it leaves a run that does not count, and the next try takes another name.
A write is never decided by a filter alone, and no decision reads a page. The writer reads the pages of the units that a write lacks between two turns of that write, which keeps the answers until it is decided, and orders it again. Where no page can be read the refusal is `rtdb.erasure/erases-not-known`: try again. A write may look up 16,384 units, about one in a hundred of those it names. Beyond that it is refused with `rtdb.erasure/too-many-units` and has to be divided.

The runs that count are chosen from the markers without a gap (`runs::cover`). The review of settled erases writes a run once 1,024 settled entries stand behind the last one, or for each entry where `eraseRetirement` waits for it. Small runs at the end are joined into the new one, so few of them stand. Nothing is deleted until the disposal sweeps the ledger.
Before it writes anything, the review asks the recovery region to take the last of the entries again, so a region that is away leaves no new objects at each try.
Whoever asks the runs says on how many entries it relies: those that were retired, or that it left out of memory. Where the runs end before the last of them, the marker of a run is lost. Then nothing is answered (`rtdb.erasure/closed-units-short`), since a unit behind the gap would look like one that no erase closed. The review of the next erase raises `RtdbErasureClosedUnitsShort`, and an operator puts the marker back from its recovery copy.
A lookup reads one page of each run whose filter admits the unit. A page or a filter that cannot be read is an error and never "not closed".
Verus area `closed_units` proves that a unit of a run is always found, that no entry lies between two runs, that more markers never answer for less, that a lost marker refuses and that an unread page never admits.
No opening leaves a unit out of memory yet.

## The key of an erased row in the embedded engine

`rtdb-typed-memory` takes the content of an erased row at once and keeps its key until the retained floor reaches the commit of the erase.
The erase is pending until then, and `reclaim` settles it without a further commit (`memory/ended_rows.rs`, spec/erasure.allium, embedded purge).
The other way was to answer purged at once and to put a stand-in without the key into each retained cut. It was not taken:

- The key spells the place and the id, and both can name a person. So a stand-in can only name the position and the table.
- A read at an old cut would answer the same as today.
- A cursor below the erase would get `ErasedAddress` for each event of the row. Every reader of the table would then read the table again, whatever place he follows, and a reader of labels would lose his feed.
- No keyed lane could claim such an event. Either each lane of the table loses its history, or the event keeps a digest of the key, and with it the receipts that hosts hold. The secret for the digest stands in clear in the same checkpoint, so whoever has the file can test a guessed key.
- Each `Unchanged` guard of the table from before the erase would be refused once.
- The digests need a new form of the snapshot.

The price of the floor is time: a fork, a pin or a reaction lane with a pending wake that stays below the erase delays the purge until it moves on or ends.
Bijection's embedded store reclaims to its head at each checkpoint, and an erase asks for a checkpoint, so its long history window does not count there.

## What an address still tells

Each commit signs the address of every row that it wrote, and the address stays after the row is erased.
It names the table, the storage id of the row, the digest of its place, and a hash of 32 bits for the id and for each declared column. All but the table are made with a key of the lineage.
It also has the receipt of the change. It has no key, no value and no label (`PurgeDurableAddressesRetainNoErasableMaterial`).
So a feed can tell its readers of an erase that lies behind them, and whoever reads the head can count the changes of a row without knowing which row it was.
Only a raised history floor drops an address. If [older addresses move into pages](row-address-pages-proposal.md), the same holds for the pages.

## An erase of more rows than one record names

No append carries more than 4 MiB of a record after compression, and an erase names every version it ends.
A batch with an erase by unit that would take more than about 4 MiB before compression (`rtdb_typed::erase::parts`) is recorded in parts.

1. The first record closes the units and leaves rows to later ones (`Effect::RowsOwed`). It holds every other operation of the batch, its conditions and its whole answer. A closed unit hides every row that carries it and refuses every new one, so nothing of the unit is readable from here on. Its ledger entry has `rows_owed`. The caller gets its answer now.
2. Each later record names some of the rows (`Effect::FamilyErase` with `more`). Its entry has `part_of`, and to its own ledger it is an erase of exact versions like any other.
3. The last record names the rest, and its entry resolves the erase (`Entry.resolves`).

A reader of a feed can pass the version of the first record before a later one names his row.
So a typed feed gives one event there that names the table alone (`AdapterChange::ErasedUnnamed`, an `erased_address` with `rows_named_later` on the wire), and the reader reads the table again.
The event is no write, so whoever counts writes passes it by.
Until the last part every table is told, since no record says yet which tables have a row of the unit; after it, only those with a named row.
A reader of labels is ended there, as at any erase that cannot name its row to him.
The later records still give their markers.

The units close first because the other order has two holes: the rows that no record names yet would stay readable, and new rows could still arrive.

The writer goes on by itself after the answer (`resolve_family_erase`), and the database takes no write until the last part.
After a crash the next open, write, flush or job result finds the erase owed in the ledger and goes on after the last entry.
A failed attempt raises `rtdb_erase_parts_stalled_total` with the database, the erase and the error code, also where no record names a row yet: a fork that fails there refuses its writes in the same way.
While the database serves, its due report asks for `held_copies` as long as an erase owes names, so an attempt is made every minute and the alert stays until one succeeds.
A parked database takes no write, so nothing wakes it for this.
The same metric counts failed attempts to publish an erase that its writer could not publish at its commit.
Its rows still stand in the writer's masks, so the writer refuses every fresh write with `rtdb/erase-unfinished` (`ErasureWork::mask_own_erase`) and shows no exact mirror and no speculative head until an attempt succeeds.
It repeats the attempt by itself, with a pause that doubles from 1 to 32 seconds.
What readers elsewhere see meanwhile stands in [`read.md`](read.md#followed-reads).
What an operator does for each code stands beside the alert in `monitoring/README.adoc`.

- **Deadline.** Every part takes the legal deadline of the first record. A part that lands later is due at once.
- **Purged.** The erase is purged only once the entry of each part is purged, and its receipt is dated by the latest. The entries with which forks resolve it count too ([below](#when-a-fork-has-resolved-an-erase)).
- **Holds.** The first record decides. It keeps the copies of its own hold, and a hold ordered before it is honoured. A later one finds the units closed. Copies that do not fit lie [before it](#copies-that-one-record-does-not-carry).
- **Forks.** A fork that has too many rows of its own resolves in the same way. It names the rows it inherited itself where the issuer has not named them yet.
- **Room.** The first record asks for the ledger room of all of them, so no part is refused for room.

Until a part names its rows, the scores of a text index still count them, as in a fork that has not resolved an erase yet.
The receipt lists no row deadline that a later part cancels.
Each part reads the unit postings that are left into memory, so the time grows with the square of the number of parts.

### The rest of the batch

A caller can close units and write that it did, and what it owes for it, in one transaction. A crash leaves all of that or nothing.
Only the names of rows can wait, because the closed units already hide those rows. Everything else is decided and answered in the first record, as if the rows were gone:

- A write under a unit that the same batch closes is refused as `Erased`, before or after the erase in the batch, and nothing of the batch lands. So is an add, before the erase, to a row that carries the unit.
- An operation after the erase finds no row at the key of an erased row, so an add starts a new one. The first record names a row that another operation puts or deletes itself, because what the batch does to it depends on the erase. A total that keeps erased rows must go on counting the version that a put replaces.
- A condition that a value is unique does not count an erased row.
- A bound gives back what the other erased rows were charged only when a later record names them. A put that needs this room is refused for capacity, or takes the alternative of its batch.

Two batches cannot be recorded in this way. They are refused as `rtdb/log-record-too-large`, and nothing is erased:

- **The other operations do not fit.** Taken apart, they would no longer land whole. The same holds for the names of the rows that they change, which only a very long history of one row makes large.
- **The erase names rows and not units.** No closed unit hides the rows that the first record leaves out, so they would stay readable, and a crash would leave a part of the erase.

### Which versions a hold copies

An erase under a hold names the units that the hold is `on` (`rtdb_typed::submit::Hold::on`).
Of the versions that the erase closes, those that carry one of these units are copied. Every other one goes without a copy, in the same commit.
So the erase of a person of whom one record is held keeps that record and nothing else of them.

- **Several holds.** Send several erases of the same units in one batch, each with its own hold. A version is filed under each hold that it carries a unit of.
- **Versions from before the unit.** A version that was written before its row had a unit of its own carries none that says which record it is of. The hold names such a record by table and id (`Hold::rows`), and each version of it that the erase closes is copied, whatever units it carries. The caller names a record in a table only if no other record had that id there. No unit tells that such a version is gone, so the status does not say that none was found.
- **Derived units.** A row with too many units carries one derived unit in their place, and RTDB cannot tell it from any other. The caller names in `on` every derived unit that has a held unit among its members, and every one whose members it does not know. In doubt a version is copied, because a copy too few is evidence lost.
- **A unit that must be there.** The caller marks a unit as standing (`HeldUnit::Stands`) where it read a live version that the erase closes and that carries the unit. If no closed version carries it at the position of the erase, the erase is refused as `HoldUnfound`, and nothing is copied or closed. What the caller read has changed, or it named a wrong unit. It reads again and sends the erase anew. If a fresh read is refused too, a person has to look.
- **A unit that can be gone.** An unmarked unit that no closed version carries does not stop the erase. An attachment that the person is not on is such a unit, and a row that an earlier erase took.
- **What the status tells.** `HeldLosses` counts the copies and the versions without one (`outside`). It names the units that were found nowhere by their places in the ascending order of `on`, not by the units, because it outlives the rows. So the caller keeps the `on` that it sent.

The copies written ahead of an erase and the count at its decision ask the same question, `Hold::covers`.
The capture still reads every version that the erase closes, whatever the hold is on.

### Copies that one record does not carry

The copies under a hold cannot come after the record that closes the units. A held row would be hidden by then and not yet be in the hold, and a reader of the hold could not tell that copies are missing.
So they go first (`rtdb_writer::pipeline::erasure::held_copies`).

1. The writer opens the family's fence and captures every version that the erase reaches, as for any erase under a hold.
2. It judges the erase record as if the copies stood, and appends nothing of that. A guard or hold that already fails, or a record that does not fit, is answered here.
3. It asks for room in the erase ledger, for the erase record and for the removal of every copy together. Without that room nothing is written.
4. It arms the due `held_copies`. Where that fails, nothing is written. The record of every erase arms the same due again before it is sent, with copies or without.
5. It writes the copies in records of their own, about 2 MiB of them in each. Every copy carries a unit that names this preparation.
6. The erase record closes the units. It says in `Effect::HeldCopies` how many copies stand, and it judges the guards of the request. Until here nothing is erased.

The head has a register of these preparations, folded from the log and stored in the root with it (`rtdb_fold_persisted::history::held_copies`).
With the erase record in the log the copies are final. Without it they go: the next write, flush, job result or open removes them before it does anything else.
A crash in the middle of the removal leaves the same register with a higher part number, and the next writer goes on from there.
The due `held_copies` wakes a database for it that nobody asks for, also a suspended one, and comes back every minute at the latest until the copies are gone. It is the due of every unfinished erase: it also tells the forks of an erase whose writer stopped right behind the record. It is not done while a record that a writer sent can still land, nor before the due that destroys the keys is armed. A head that holds copies without an erase record names this due with its others, so a fork or a restore has it too.
A log or root that cannot be read opens no writer, so it never counts as an answer.

- **Readers.** A head that serves reads masks the unit of an open preparation (`HeadState::for_readers`). Nobody who reads `sys.held` has to know about it. The change feed waits below the first copy, and a cursor from between the records reads the table again.
- **A read at an older position.** Once the erase has closed, a position between its first copy and its record holds some of the copies. A read there is shown none of them (`HeadState::read_at`), as nobody was who read it before the erase closed. From the erase record on it is shown all of them. No read is refused, because a refusal would tell the custodian of one hold that somebody else's hold just took copies. The rows of the erase are hidden at every position, so a read of the hold there does not show that content at all. That is so at every position before the first copy too. Whoever has to see everything that a hold keeps reads it at a new position, never at an old one.
- **What still tells of it.** A guard on `sys.held` whose basis lies there conflicts at the erase record, and a change feed of `sys.held` waits below the first copy and then has its reader read the table again. Both are for the whole table, whatever hold they are about.
- **The answer.** The erase answers success only when its record is durable, and from then on all its copies are readable. No answer says that copies follow. An error or a lost answer says nothing of the copies, and the same request under the same retry key settles it.
- **Positions.** A copy keeps the position of the record that wrote it. That is below the position of the erase, and above every commit that was answered before the request was sent. To find the copies of an erase, compare with such a commit, for example a mark written first, and not with the position of the erase.
- **Forks and restores.** A fork that is cut between the records has no erase record in its own log, so its first writer removes the copies. An in-place restore keeps the copies of an erase that closed, and those alone.
- **Retry.** A repeat of a request that did not close copies everything again.
- **The count.** The erase record stores the number of copies, each counted once. `EraseStatus` and the purge receipt read it there, also when the batch itself was collected.
- **Refusals.** `rtdb.adapter/held-copies-unfinished` is retryable. It says that the copies ahead of the erase were not the ones it keeps, so it closed nothing.
- **A failed removal** raises `rtdb_erase_parts_stalled_total`. The due repeats it, so the alert stays until a removal succeeds.

Three limits stay:

- **Memory.** All captured versions are in memory until the erase closes. They are charged to the memory for reads (`rtdb_budget::memory::DEFAULT_EXECUTION_MEMORY_BYTES`, 512 MiB, unless the node sets another). An erase whose versions do not fit is refused as `rtdb/memory-budget-exceeded`. Nothing is copied or closed, and a repeat succeeds only with more free memory.
- **A second arm.** A batch with an alternative carries its copies in its own record and is refused as `rtdb/log-record-too-large` where they do not fit.
- **A guard on `sys.held`.** Copies ahead of the erase would change what such a guard read. So this batch carries its copies in its own record too, and is refused as `rtdb/log-record-too-large` where they do not fit.

## Two ways to misuse a hold

The first gives no error. The second is refused in its usual form.

- **One batch closes a unit and erases under a hold, and the unit is on the versions to be copied.**
  The usual case is a key generation. The erase under the hold leaves only that unit out of the copy and still writes the copy, with its content wrapped under the old key.
  Once the key is destroyed, the hold keeps a copy that nobody can read.
  Close the generation in a later batch, after the copies are wrapped again. While a hold stands anywhere in the family, close no old generation at all: an erase that comes later no longer sees the versions that the closed unit hides, so it makes no copy of them and counts no loss.
- **A guard asks whether a unit is absent from `sys.held`.**
  In that table a filter on `_units` sees only the unit of the hold and the unit of the record (`row_units`), not the units that the copy brought with it.
  So `Absent` with a filter for any other unit would always hold, although copies carry that unit.
  Such a guard is refused as `InvalidPredicate` where the test is the whole filter or a term of its top conjunction (`Unmet::HeldUnit`).
  Inside an `Or` it is not refused, and there it still tests nothing. A read with such a filter answers no rows.
  To look for the copies of one record, read by its unit (`rtdb_value::key_id::held_source` of the record's id). A `UnitRows` page serves every place and every hold at once, and one that names places reads the entries of those places alone.
  To look for the copies of a person, read the table and compare their images.

**A possible design, not planned: a floor for copies.**
A mutation would raise the lowest key generation that a copy may carry, for each protection.
An erase under a hold would make no copy of an older version, count it as a loss and go on, and a put to `sys.held` below the floor would be refused.
It costs one stored form in the head, one mutation, probably one more kind of loss, and additive fields on the wire.
It treats the symptom: an old version is unreadable because its key is gone, whether or not it is copied.

## When a fork has resolved an erase

A fork ends the rows it wrote itself with a resolution, and only the ledger entry of that resolution names them.
The erase job of the issuer visits the files that its own entry names. It proves that every root of the fork is past the resolution, and says nothing of the fork's own files.
So `purged` waits for the entry of each resolution too (`ErasureRecords::resolutions_settled`). Without this the receipt could say that the rows are gone while the fork still stores them, though no read shows them.
A fork that is gone holds nothing, and its disposal answers for it.

The deadline of a resolution is that of the erase, or its own where that is earlier. A fork that sleeps past it resolves late, and its entry is due at once.
Writes are held back only a day after such a late entry lands (`Entry::removal_due`), so a fork that wakes is not stopped by it.

## Chains of successors

Each erase that reaches a file adds one link to the chain from the file as published to the view its readers end at.
A reader refuses more than 64 links as corrupt, so the erase job folds a chain of 32 links or more before it adds its own (`passes/erasure/fold.rs`).
This needs no maintenance job, because a file of an older retained root or of a dropped table may never be rewritten.

A fold changes only the keyring of the first leaf.
For each scope that the erase covers, the leaf then names the last patch of that scope's readers.
Readers take the nearest scope that they follow, so one link for each scope gives every reader, and every fork born later, the end it had.
The first link that a fold replaces stays under a scope that nobody follows.
Collection, audits and the search for the erases that condemned a file walk through it as before.

The chain that a reader follows is short after a fold, but the whole history of a file still grows by one patch for each erase that reached it, until the file is rewritten or its last root goes.
An audit walks that history and refuses more than 4,096 links.

## Rows written into new files

Every path that writes rows into files of its own follows one rule, because no erase job has seen those files.

1. It masks the rows under every erase the lineage chain's ledgers acknowledged, up to a mark it keeps.
2. It reads the ledgers afresh after the files are stored and publishes no root over them once an entry has landed past that mark.
3. It makes sure the chain's erase jobs run after the new root can be found, since a job that ran earlier passed it over.
4. It publishes nothing when a ledger cannot be read.

| Path | How it follows the rule |
| --- | --- |
| Flush and checkpoint | Resolves family erases, checks `root_erasure_current` before `RootPublish` and arms the jobs after it (`cover_unrooted`) |
| Compaction and other derived files | Plan under each ancestor's ledger through its masking mark, as reads do. `publish_derived` first resolves every pending family erase, because a file built under the masks leaves out the closed rows and their units, and a later resolution would name none of them. It refuses `rtdb/publish-ledger-overtaken` when that is no longer exactly what counts, and the next root covers the entry |
| Writer opening over a log tail | Where the tail published files no root names, owes the chain's jobs past the mark that these files state to its next root |
| Writerless boundary root | Masks all but the rows that a pending family erase still has to name, registers the root pending, checks `masking_current`, writes the object, arms the jobs or runs them, then publishes |
| Filtered fork | Masks, checks `masking_current`, and arms the jobs once the birth object is listed and before the child's head is adopted |
| Regional import | Projects the certified image and carries the erases applied to it as `ImportedRoot::owed`, which every reader of the birth root masks by, as readers of a recovered root do by `RootRef::owed` |
| Shared fork and loss successor | Write no row files, so the erase reaches the parent's |
| Recovery export | Copies sealed objects and records as they are; the import above owes their erases |

Each publication in the log states the mark that its files were masked under (`Publication.masked`). The writer also keeps the oldest one in memory until a root names the files.
A job that ran in between passed those files over.
The next writer sees such a publication when it replays the log, and runs the erases past that mark over the root that names it. A file that says nothing owes every erase, and so does the first root after a drop of sketches.
No entry is ever added to a ledger at or below its masking mark, so a mark that a writer read holds for each later reader of that ledger. Entries are numbered and the mark rises over them in order. A restore in place keeps the id, and its positions go on. The successor of a loss, a fork and a regional replacement have an id and a ledger of their own. A lost mark is put back only over the same numbered entries.

The position of a root and the history it reflects say nothing about the masks its files were written under, so three questions ask one fact, whether an audit judged that root:

| Who asks | Where | What it does with a root that is pending or owed and not judged |
| --- | --- | --- |
| The erase pass | `PassCoverage::due`, verified `joins::pass_due` | Rewrites and audits the database again, although it covered its newest published root |
| The purge receipt | `EraseEvidence::owes_a_root` and `images_through` | Waits. A receipt is final, so a later audit could not take it back |
| A fork that joined the scope | `walks::Joins`, verified `joins::tells_later` | Does not take a birth root at or above it as clean by its position |

A root is pending in the register from before its append until its `RootCovered`.
In between the writer records the root in the progress of each erase that it owes (`EraseProgress::RootOwed`) and then arms the job of the issuer. Only after both may the root be covered. Commits wait for the writer, so it runs a job itself only where no control plane exists, or where the control plane refused the due for good. An operator is told of that refusal, and of every root that is withheld because an answer is unknown (`rtdb_erase_job_unarmed_total`).
An error to arming says neither that the due stands nor that it does not. The root then stays withheld and the next root asks again. Before a park and for a boundary root no commit waits, so such a job runs here (Verus area `cover_step`).
Readers hide the rows by their masks from the acknowledgement of the erase on, whenever the job runs. The armed job is the pass of the erase's own due, so it judges the deadline of the ledger entry and tells the operator of a late one.
If the record cannot be written, the root stays withheld as well: the log is not trimmed and the database does not park until the root is recorded and the job armed, or the job ran.
A successor that opens the database drops the pending root of the writer before it from the register, finishes the same cut, and can register the same root again.
A pass therefore names as judged (`RootsJudged`) only the roots that each reading of its audit opened, or that a published root at or above them replaced (`AuditedRoots`, verified `joins::audit_judged`), and never the list its plan read.
What an audit proved is recorded only with a witnessed time read after it (`RootsJudged` and `Settled`). A pass that no keeper witnesses then fails with `rtdb/log-unavailable`, records nothing of its audit, and its due runs it again.
A receipt asks the pending roots of the reading that its claims passed by as well as those of a later one, and for the first it takes only what was judged before that reading.
The settled disposal of the database ends its debt, and for the issuer itself `Collector::discharge_issuer` records that disposal.
An erase that already has its receipt is not told, because that receipt found every upload that could lack its mask settled. A root that a database publishes later names no row of the erase (Verus area `final_receipt`).
The law is `RTDB.Erase.PendingRoot`, with a control for each question and for each way in which the files arrive, and `RTDB.Erase.DroppedRoot` for a takeover between two readings.
A publication the opened root already holds owes nothing, so most failovers run no job for this.

**The search by unit needs a root past the erase.**
The audit does not trust the unit index: it reads the files of the issuer's roots by unit and fails on a row that no ledger entry names.
Only a root at or past the erase can show such a miss, and the pass that runs right after the erase finds none, since the next root comes with the next flush.
That pass is neither passed nor failed (`EraseOutcome::unsearched`). Its rewrite counts, and the due of the erase stays without counting as a failure.
The first audit that passes and that read such a root records `EraseProgress::Searched`. The receipt, the review of a published receipt and through it the record of settled erases ask for that fact (`EraseEvidence::owes_search`, verified `searched_step::search_owed`).
A resolution entry of a fork and the last entry of an erase in parts are asked at their own positions. The settled disposal of the issuer ends the search, since no file is left.
An issuer that ended need not wait for that. A normal drop parks the database first, so its last root covers every erase of its log, and the usual search finds it. A lost database has no such root, nor has one that was dropped in quarantine or that no writer could park, and the roots of any ended database can leave before a pass ran.
Then `EraseProgress::NothingLeftToSearch` ends the search. It asks for four things (`ended_issuer.rs`, verified `searched_step::{issuer_is_over, nothing_left}`): the issuer ended, none of its roots is listed or pinned, its writers can claim no upload and none is open, and each relative that can still read its files had them searched.
The relatives are read again after the last of them was judged. A fork can be born during the search on a root that its parent loses right after, and only the second reading names it. A declared loss keeps its claims open until the decision about its legal holds, so its search waits for that.
A fork that resolved the erase counts by the search of its own entry. A fork that was born behind the erase and the successor of a lost database owe no such entry, so the pass searches their files under the entry of the issuer.
Near the deadline a search that is still owed pages like any other open erase.
A page whose key is destroyed counts as clean. So the fact says that no reader opens a missed row, and not that the row is absent.
A receipt or a record of settled erases from before this rule proves nothing about the search. An installation that has some is reset.

**The unit postings go last.**
A member finds its own rows by the unit postings when it resolves an erase, and one posting stands for every version of its row. The entry of the issuer names only the versions of the issuer's own history, but it takes the posting whole.
A member can hold others: it wrote the row again after it was forked, or a restore in place undid versions in the issuer that the member keeps. So a pass leaves the postings until each living member below the issuer shows the erase resolved in its newest root (`posting_wait.rs`, verified `taken_step::may_take`).
Rows, index sections and sketches are rewritten at once. Until the last member resolved, the pass records no coverage and ends with `rtdb.multi/erase-member-unresolved`, so no receipt is issued, and its due runs it again. A posting holds digests of units and no value.
The pass looks at the members before it plans and again right before it writes, so a member that was born, restored or woken in between counts.
The content of a version never waits for a sleeping member. A pass can therefore empty a version that no entry names yet: a restore in place took it back in the issuer, and a fork that sleeps or is still under way shows it. What is left keeps its place, its id and its time and lists no unit (verified `carried_step::takes`). The posting still leads to the row, so the fork names the version by what is left, and its guards hear that the row ended.
Two things are gone with the content. The fork's bounds stay charged for the row, as they do for every row that an entry of its parent names, and an expiry that the row had is not carried into a total. Keeping them would mean to keep the group, the amount or the expiry of the person's row, so nothing is kept.
A fork that is born after the second look needs no wait. It writes no version of its own before it has resolved the erase, and what it inherits is named by an entry of its parent. The one exception is a version that a restore of the parent took back before the erase, which a cut from before that restore still shows. So the pass reads the open fork edges before the members, and it waits for a fork under way whose parent was ever restored. A fork whose edge opens later judges its parent behind it and is refused at such a cut (`rtdb/cut-undone`). An attempt ends within minutes, so this wait is short.
A member that ended is not waited for, nor is a lost database whose declared successor has a root. A member without any posting table has none to find.
Each such pass logs how many members it waits for and names them. From the deadline margin on it raises `rtdb_erasure_postings_held_late_total` with the names, seven days before the deadline.
The members are woken for the erase as before, within 13 hours.

The writerless boundary root does not wait for a family erase to be resolved, because it has no writer to resolve it.
Its files keep the database's own versions that carry such a unit (`LineageErasures::before_resolution`), and every reader hides them by the family mask.
Whoever writes next resolves the erase and names them: the database's own writer if the loss is refused, the successor's writer if it is declared.
A feed that resumes on either learns of the erase from that resolution, and so does a reaction lane that passes the successor's birth.
The issuer's erase job waits for the resolution, as it does for any fork that sleeps (`ImagesHeld::Root`).
A writer records an inherited mask only after the resolution, so a mask in the root's fold never comes before it (`apply_lineage_masks`).
An erase committed at or below the sealed end whose masking mark never rose is finished by the recovery itself (`finish_sealed_erasure`).
The evidence is the quorum-sealed record, whose replay folds the ledger entry it owes.
The recovery publishes that entry and mark through the writer's own steps, and raises no mark once the head has left the hot segment it observed.
If the entry, the family fence or the mark cannot be written, the recovery refuses and publishes no root.
It first retires the staged payload keys that writers below the hot segment claimed and the sealed root does not hold, and leaves any the hot segment's own writer claimed.

A family erase still owed from an imported birth root stays owed, because resolving it appends a record and only a writer appends.
The projection hides its units, and the recovered root carries the debt as `RootRef::owed`.
A declared-loss successor or a fork born on that root inherits it as `ForkRoot::owed`, holds it from its first read, and resolves it before it serves.
A restore of a parked database seats no writer, so the root it cuts carries the debt of the root it opened.
A read that loads a parked root without a seat holds its debt too.
On a clean wake `SeatLifecycle::open_writer` installs the opening obligations before starting the parallel ledger read.
This preload can be the only refresh before genesis.
`ErasureReader::owe_from_birth` folds the borrowed closures before taking the cache lock and invalidates the merged capture on a change to the full birth mask.
An invalid closure leaves the previous capture intact and fails opening.
The root codec requires strict issuer and position order, so no additional queue ordinal is needed.
`WriterCore::unresolved_birth_erases` still filters the opening root's debt in its original order, preserving individual deadlines even where the mask records only a minimum.
The first mask closes the units even if the writer stops there.
After a local resolution the mask still closes them, and the obligation stays outstanding at every cut below `first_resolution` (`owed_step::outstanding`).
A writer can cut a root below its own resolution: the boundary cut is the first record of a segment, and the resolution comes after it.
That boundary root carries the debt too, by the same function.
A root cut above the resolution owes nothing.
A child states the debt of the root that it is born on, and a cold fork is born on its parent's newest root, however low its cut is.
So a child that is forked after the resolution states no debt, also at a cut below it, and never records that resolution as its own.
The same holds for a boundary root of a build before `38c0416b0d`, which states no debt, and for a child that was forked there.
Such a child still hides the units, because the entry of the resolution in its parent's ledger closes them for every descendant, whatever cut it was forked at.
An erase that its parent records later closes the units for the child in the same way, and the child resolves it itself.

Two kinds of object are stored before a root names them and hold no row file.

- **Staged payloads.** The job finds them through their custody records, which no root needs to name, and a Stage uploads only after a ledger read that follows those records ([writer](writer.md)).
- **Census pages.** No erase job visits them, whether a root names them or not.
  A census page holds row ids, sizes, version coordinates, the valid times at which a row's slices change, and the value of a declared counter.
  It holds no key and no other column.
  The erase removes its rows from the live census, so roots published after it do not count them.
  An older page goes only when collection removes the last root or log-tail claim that protects it.
  The receipt's Objects, Backups and Replica lines stay `Pending` until that has happened in every covered database.

The evidence is the `ImagesRetired` progress record of each covered database, written by `Collector::review_images`.
The review reads the database's catalog pages, upload claims, roots and retirement records in the order an object moves through them.
It records the fact only when all of these hold:

- Every root the database keeps reflects the erase, fork-edge pins and an inherited birth root included.
  A fork reflects an erase by unit of its parent only once it has both recorded the mask and resolved the erase.
  The mask hides the inherited rows, and only the resolution ends the fork's own rows.
  A resolution that an ancestor made at or before the fork counts too.
- No retirement record at or below the oldest kept root is still pending.
- Every upload no root names is proved clean.
  A writer's claim names the version its content was taken from, so an upload from at or past the erase is clean and a live writer keeps it.
- No stored catalog page lacks a root, a claim and a retirement record.

The review runs with the frame review, from the same follow-up, and deletes nothing.
A cold member does its share of an erase in a wake, early enough for the purge target of 24 hours:

- **When.** Each member has two instants a day, 12 hours apart, at a phase that its id gives (`wake_instant`).
  The share starts at the first one that is at least an hour after the erase, so within 13 hours.
  The members of a family therefore wake at different times, and an hour is left for the issuer's pass to rewrite the files first.
  This is the start of the reviews too, for a member that is awake as well as for the issuer. Until a member's first review nothing proves its share, so the receipt comes 1 to 13 hours after the erase at the earliest, and then with one of the hourly reviews.
  Writes do not wait for it: a fork that is awake resolves an erase of its ancestor before its next write.
  **For tests only:** an erase whose `requested_at` lies 22 to 23 days before its commit makes the share of every member due at once, with the default bound of 30 days, because a share starts 8 days before the deadline at the latest. From 23 days on the late alerts fire. The receipt shows that old time, and the reviews still come every hour, so such a test takes hours and not minutes. No setting shortens the wait.
- **How often.** All erases that a member owes at an instant share one wake.
  The follow-up wakes it only while its newest root does not show the erase (`Collector::awaits_writer`), and the root that the wake leaves shows all of them.
  A filtered fork keeps its selection, which names rows, in its birth root under the key of its birth record. A fork that never woke holds the erase as `Unpublished` and is woken too, because its first writer turns the selection into that record. Where the fork ended or a later root replaced its birth root, the review destroys the key itself.
  That is at most two wakes a day while the wakes succeed, however many erases the family has.
  If the reviews of two erases run on two nodes at the same moment, one instant can cost a second wake.
- **What a wake costs.** One admission and one seat, the replay of what the member's root does not hold, one record for each erase it resolves, a flush with its root, and the park with its seal.
  The collection of the older segments and roots follows without a writer.
- **When it fails.** The next hourly review tries again. An incident is raised from the deadline margin on.

A member that is awake flushes and drops through a maintenance due, which its hourly reviews arm.
A suspended member is woken for this too, and stays suspended.
If the issuer lives in another pool, its reviews ask the member's pool for a maintenance pass.
A maintenance pass of a suspended member does nothing but this: it looks for an erase whose share is due (`Collector::writer_due`), wakes the member for the erase alone, and looks again an hour later. The rest of the pass waits for the resume.
From a day before the deadline margin the follow-up drives the member at every review, whatever holds the erase.
Inside the margin it does the same, and raises `rtdb_erasure_images_held_late_total` for what is still held.
The issuer's follow-up also reviews the regions that the family was lost from ([storage](storage.md)), and stays armed until each has a recorded destruction.

A drop ends the retention of the dropped database itself.
Its own backup pins keep nothing once it is dropped: disposal waits only for a retention hold on the End, for living forks and open fork edges, and for a legal hold where a range is uncertified.
A recovery image is a copy, so a finished one needs nothing of the source.
An export that is still running fails when an object, a key or a log record it needs is gone.
It is never short: `export_image` reads the whole closure and every record to exactly the cut before it returns anything, and a certificate is published only over that result.

The evidence separates four distinct states and keeps its limits explicit:
- **Logical masking** (`family_masked`, logged `Punctured` records, live head index mask) hides erased rows at commit and proves nothing destroyed.
- **Inaccessible ciphertext** (`Log`, `Objects`, `Backups`, `Replica` settling as `Punctured`) requires two-region key tombstones or punctures plus a keeper-witnessed wait of `L_KEY + KEY_WATCH` (30 s and 5 s) (`FramesDestroyed`, `ImagesRetired` with `RetiredKeyLeases`, and regional recovery settlement).
  The key of a log segment has the same wait, counted from its retirement in both regions (`WitnessedDeadline::after_segment_key`).
  A copy is unusable after 30 s, and gone from memory by 35 s where the task that clears it runs.
  A suspended host or a stalled task keeps the bytes until it runs again, which no wait covers. It uses none of them then.
  These times are about the 32-byte key. The cipher states that a seal or an open derives from it are freed after use and not overwritten, so a trace of them can stay in the freed memory of the process, which X-6 covers.
  Every process that has a segment key, a replaced writer that is cut off included, uses it for at most `L_KEY` after a proof that it was live ([law](../../verification/rtdb/RTDB/Erase/SegmentKeyCopies.lean)).
- **Rewritten/deleted live surfaces** (`Pages`, `Derived`, `IndexSections`, `IndexRouters` settling as `Deleted`) replace the live files; superseded copies are accounted for under `Objects` as `Punctured` plus best-effort object deletion.
- **Provider limits** (provider object versions on data buckets, provider backups, keeper-local ciphertext retention, and unconfirmed physical media destruction) remain outside store evidence.

### Completed fork uploads at selector retirement

A retry of a known child can finish after the archived review and leave the same names and no outstanding handles.
For both parked and serving parents, `Forks::birth_uploads` gives the child epoch-zero claims before transfer.
The aligned child version does not prove which rows were selected from the parent.
Collection transfers custody to a retained root or records an unbounded key lease before releasing an orphan claim.
`ErasureRecords::sources_current` returns the logs of each contributing job, including loss predecessors.
After fencing shared cuts, `Reclamation::retire_erases` calls `Collector::images_through` directly for each source and member, then rereads permanent scope.
Each call checks staging before the inventory, even for terminal disposal.
An untraced branch without settled disposal or a cold member without sufficient image evidence keeps the selector.
A later higher floor cannot reopen the fenced prefix.
`RTDB.Erase.Ledger.retry_material` depends on complete owner reads, ordered claim handoff and truthful keeper and provider evidence.
The ordered pass can remain pending indefinitely while inventories change, a source is unavailable or cleanup stalls.
It adds one live image walk per distinct source and log pair, retaining their identities and one walk's working set.

Late fenced uploads, live-epoch reclamation, disposal retries, and large lineage closure follow these rules:
- When collection retires an absent or emptied upload-claim keyring it tombstones and settles it in both key-home buckets (`KeyringRegions::Retired`) before releasing the claim, and runs best-effort deletion of any late-landed object before releasing claims, so a stalled fenced writer's late create refuses `Punctured` (X08-3).
- A missing sealed upload whose upload keyring is still live (another stored object or claim names it) keeps its claim and holds `ImagesHeld::Upload` until that keyring opens the upload no more. An upload that the keyring names is punctured at once. One without a name waits for the other claims on the keyring, and then every ordinal without a name is punctured.
- A late-completed ciphertext catalog page under `catalog/<db_hex>/` whose publication keyring is confirmed `KeyringRegions::Retired` in both regions does not deadlock `review_images` on `ImagesHeld::Unregistered` (it remains bound by `RetiredKeyLeases` -> `ImagesHeld::KeyLease`) and is swept by collection (`sweep_retired_catalog_pages`) only after reachability confirms `RemovalDecision::Delete`.
  Before probing seals, the collector forms the set of listed catalog keys outside the claim and retirement records.
  Every live family root removes the keys it reaches, so the set retains at most one key per distinct candidate and never stores unrelated live pages.
  An empty set ends the sweep and an unreadable walk withholds every remaining candidate.
  The [family proof](../../verification/verus/page_reach/visits.rs) derives a finite task bound from the directory roles and row key width, including repeated references across roots.
  Fetch time and allocation success remain outside this bound.
  A completed walk probes the survivors once each in key order.
  Each still needs the regional keyring verdict, a new check of claims and reachability, a stable seal and the retirement lease.
- Every collection, disposal, writer staged-payload retirement (`retire_unheld_payloads`), `admit_loss`/`delete_root_register`, and `EraseSwap::{discard, try_settle_partial_swap}` path that punctures or retires an upload, image, or staged-payload keyring records a keeper-witnessed `L_KEY` deadline in `collection/retired-key-leases/<db>` both before the first destructive puncture/delete and monotonically after the final tombstone (`F13-Q13`); `Collector::review_images` holds `ImagesHeld::KeyLease` until that deadline is past.
- `WitnessedDeadline::after_key_lease` adds the true-time wait for a slow boot clock and timer precision to the post-retirement upper bound.
  The puncture incident threshold reserves the same interval before the erase deadline.
  Equality at the bare local duration can still leave a reader active.
- A file record (`CatalogPublish`) is appended only from `FileRecords`, which encodes a record beside the names of the objects stored for it and refuses any other name (`rtdb.catalog/record-names-unstored`).
  A flush records a name once its put was confirmed.
  For a record a maintenance worker built, the writer looks for each named object at the provider before it takes the log-tail claim, and a missing one is refused `ROOT_OVERTAKEN`, so the job is planned again.
  A cold manifest that the record installs, by offload or by succession, is one of these objects, and is also read back and compared.
  The records then pass the lease check below as one `Stored` value.
  Every other append refuses a file record, and a root record, which only `append_root_record` appends.
  No cloud provider reports a SHA-256 digest with its presence answer, so the writer checks an object's length and not its digest.
  The uploader compares the digest its upload hashed with the one its receipt states, while the inputs still exist.
  A page damaged later fails its authentication when it is read (`rtdb.storage/corrupt-unit`), and its inputs may be gone by then.
- Live-epoch writer uploads (flush cuts, checkpoints, root objects, and domain maintenance jobs via `JobRoot::upload_expires`) carry a keeper-witnessed upload lease (`WRITER_UPLOAD_LEASE = 15 min`); writers enforce an `UPLOAD_COMMIT_MARGIN = 5 min` pre-append fence before appending `Publish` or `RootPublish` (derived publications write the physical tail claim before the final lease and ledger checks), while lapsed live-epoch claims reconcile in collection without waiting for the writer epoch to end. A lapsed claim also waits for a published root that covers what its file can hold ([reclamation](reclamation.md)), and the erase waits with it. An erase needs a root past its own position anyway. A file that names no version waits for a root cut after its lease, or for one over the whole tenure of its writer.
  A running job renews its claims every 5 minutes (`UploadLease`, `Renewals`): the builder writes a claim with the later end for each upload so far, and the writer counts on that end only if the former one still has its commit margin after that.
  A renewal is refused once an erase was committed after the job was planned, so the claims of such a job hold up a purge for at most one lease.
  They are not deleted when the job stops, because an upload whose answer is still open could land without a claim.
- Census snapshots (`persist_census_snapshot`) hand off from a temporary tracked `WriterEpoch` claim to `Claimant::LogTail { position, projected }` carrying the publication keyring; once the naming record commits (`apply_lineage_masks`, `edit_census_register`, hot and parked `restore`), `claim_committed_census` promotes `projected` to the committed version so post-erase `review_images` passes while collection reclaims superseded snapshots in the live epoch once `rooted_through >= position`.
- Disposal retries are idempotent and monotone: `write_disposal_ready` CAS-merges `lease_deadline` monotonically instead of conflicting when `RetiredKeyLeases` changes between retries; `DeclaredLoss` prepares `DisposalReady` -> `DisposalSettled` once its lost log settles; and parent collection prunes settled `disposing-children` holds left by a crash between tombstone deletion and parent release.
- An ancestor's erase job claims its patches of a fork's files under the ancestor, so the review reads those claims and ancestor unbounded retired-key leases too.
- Every upload of an erase job is claimed before it is written, its patch files under `data/<domain>/patches/` included, with a keeper-witnessed attempt lease (`ERASE_ATTEMPT_LEASE`, checked with `SWAP_LEASE_MARGIN` before each swap).
- A rewrite that takes longer than its lease moves the end while it works. Every 5 minutes, as it comes to the next file or edit, it gives each of its uploads a claim with the later end, and then checks by keeper time that the former end was still ahead. If it was not, the attempt is spent. It comes to each file and edit once, so it moves the end a finite number of times, and an attempt that hangs lets its claims end. After the intent is stored the end stays, because the intent names it (`Hold`, Verus area `swap_hold`).
- A single file or read that takes longer than the lease of 15 minutes spends the attempt. The next attempt of the pass has 4 hours for each file (`LONG_ATTEMPT_LEASE`), because every pass meets the same file and the erase would otherwise repeat without end. If that attempt dies, a disposal waits up to 4 hours for its claims and swaps. That ends by itself.
- If one file takes more than 4 hours, the second attempt is spent as well. The pass fails with `rtdb.multi/erase-outlasts-lease`, and the error and a log line name the last file or edit that the rewrite came to. The erase stays owed and its due runs the pass again without end, but the next pass meets the same file. So it ends only when that file is read faster, or when a merge replaced it and the older roots that name it have left. `RtdbDueOverdue` tells of it after an hour, and within 7 days of the deadline each failed pass raises `PassFailedNearDeadline` with that code. The masks hide the rows all the while.
- After key publication, `published_dependencies` checks each immutable metadata record against the digest of its encoding before decoding the names for cleanup.
  A union of names cannot detect two exchanged records.
  `RingSwap::ordered` consumes each record once, refuses retained names selected for destruction and keeps merged links ahead of deferred removals.
  Both sides of a cycle publish before either deferred puncture.
  A serving-only publisher needs regional follow before crossing that boundary.
- Each send contributes its own dependencies to landed or uncertain names.
  An uncertain reference wins over a landed one when releasing claims.
  Interruption leaves the durable intent and claims for closure and fresh reach, while a later pass reconstructs dropped sections by comparing adjacent descriptors in `ErasureAudit::replaced_by`.
  Even a previously confirmed digest is reread before audit.
  A mismatch or incomplete follow leaves coverage and settlement pending.
- Once a keeper witness passes an interrupted erase attempt's lease (`lapsed`), collection reads the published swap intents, fences all expired generations at their keyrings, and only then checks fresh family and erase reachability.
- An attempt stores its intent, then asks whether its erase is retired or the erases of its issuer ended (`EndMark::Erases`), and sends its first swap only where neither is so. The disposal comes to the end of the erases once each is retired or no relative is left. It closes the swaps of every stored intent, asks whether a relative still reads a patch, writes the mark where none does, and closes the intents once more. So whichever comes second sees the other. No swap lands after the disposal passed, and no relative comes back once none was found. While a relative reads the files there is no mark, and a swap for an erase that is not retired stays possible. Neither waits for the other: the disposal closes the swaps of a dead attempt through the time that its intent carries. `send_run` and `end_run` hold the order, and Verus area `swap_or_mark` proves it over every order of their steps, with a stop after each.
  Live patches that landed keep their bytes and release their claims, while unlanded uploads are punctured, lease-recorded, deleted, and released, breaking mutual ancestor/fork wait deadlocks without manual intervention (F13-6).
- An erase's own stopped unaudited upload (`at == position`) never counts as clean; only a strictly later erase's upload (`at > position`) of the same issuer does, and only when no audit of the erase in question ever failed (`AuditFailed`, durable and never withdrawn).
- A dropped or unsealed-fork database whose disposal is admitted (retention hold elapsed and tombstone written) blocks read entry points (`sealed_reader_at_head`, `ended_member_reader`, family member reads) and retires its own dropped log segments during `Sweep` without waiting for `Gone`, while preserving patches and lineage links that live forks still read (F13-9).
- After a declared loss whose successor is live, and once the decision about legal holds is recorded, collection retires unheld hot-epoch `StagedPayloadKey` custody records not reached by any other live member's staging root while preserving inherited payloads, and `staged_holding` fails closed (`ERASE_STAGING_HELD`) while any lost-predecessor staged payload carrying a closed unit remains unretired.
- Large lineage closure streams paginated birth and child listings (`live_birth_catalogs_page`, `children_page`) with per-candidate `CatalogRoot` probe deduplication whenever fan-out or depth exceeds the `REACH_ENTRIES` (`16,384`) fast-path workspace, up to the fail-closed `MAX_CLOSURE_MEMBERS` (`262,144`) ceiling with zero silent truncation; a walk whose family was born into or ended in each of 256 rounds (`MAX_ROUNDS`) fails with `ResourceExhausted` and logs a database that had to be read again, so its pass fails and runs again; unreadable descendants or cap overflows fail closed per candidate/patch without stalling unrelated safe reclamation or skipping keyring punctures.
Object versions and backups kept by the storage provider remain outside store evidence.

## Rows that no live table shows

A drop, a new definition and a restore in place hide rows and delete none of them. An erase by unit must still reach them.

- **A dropped table and an earlier generation.** Their unit index entries stay stored, so the decision finds the rows by one seek for each unit and table and reads only those rows. No table is scanned. The ledger entry names each version, and the purge visits the table's files. An erase of an earlier build named only the rows of the table that stood and took the whole entry that both rows of one key share, so a later erase of the unit cannot find the earlier row by a seek. The pass therefore also searches by unit the files with rows below the version from which the table shows rows (`DbHead::shown_now`, `Erased::unnamed_files`), and the audit reads the same files. It leaves a later row in such a file to the decision of its own database. Until compaction leaves those rows out ([compaction](compaction.md#rows-of-a-dropped-table)), only an erase takes them.
- **A version that a restore undid.** No decision reads it, so no entry names it. The erase pass searches for it by unit (`Erased::unnamed_files`), in the newest root where the restore's cap lies below the rows of a file, and in an older root where the file overlaps an undone interval. For a table's rows the unit filter of each file excludes most files. A file of unit index entries has no such filter, so each of its pages is read.
  That ends: compaction rewrites each capped file of unit index entries before its ordinary work, at most 16 files of a table in one plan (`DbHead::uncaps_first`), and the rewritten file keeps no undone version, so no later erase reads it for one. An older root names the old file until the root is collected.
- **A row with a unit in a table outside `app` and `sys`.** Only an earlier build let a native write attach one: `Appendable::after` refuses a new record that has a unit where `posts_units` says that no index holds it, and a record of the log still replays. The unit index has no entry for it, so the erase hides the row at once and names it nowhere: no ledger entry, no feed. The erase pass searches the files of such tables by unit (`Erased::unposted_tables`), and the audit reads the same files, so the receipt covers the row. The column sketches of the table go too (`TableCatalog::unnamed_sketches`): the writer drops them before its next root, once for each erase, and the pass punctures the pages that older roots name. The sketches that hold a version a restore undid go in the same way, once for each restore, and those of a table whose name an earlier table had once for each erase. No merge sketches the row again: the writer publishes only a merge that applied every erase its ledgers count at the publish (`ledger_overtaken`), and such a merge redacts each row that carries a closed unit before it sketches its output (`mask_page_for_compaction`). The unit filter excludes the files without the unit, and a file without a filter is read.

A database that was never restored, with no table that was dropped, pays one look at its lineage and its definitions for each pass. For another one the search ends once compaction has rewritten the capped files and the older roots are collected. The writer does none of this work.

## Expiry is not an erase

Neither kind of expiry removes data for good, and neither gives a receipt.

- When `_expires` of a typed row passes, no present read shows the row, and a sweep then writes an ordinary delete (`sweep_expired`).
- A table TTL only ends the valid time of a row.

The versions stay in the history, with their values and their index entries, sealed only under the keys that a reader of the history has.
After a delete they go when the history floor has passed it and a merge has run. A database that keeps its history for 100 years keeps them for 100 years.
After a table TTL alone no merge takes them.
Whoever needs a value gone by a date has to send an erase of its unit, and wait for `purged`.

## A unit covers the versions that carry it

An erase by unit takes each version that carries the unit, and no other version of the row.
If a row was written first without the unit and later with it, the first version stays readable in the history, and its index entries stay too.
A later write cannot add a unit to a version that is stored.
So give a row its units with its first write. A typed table takes no erase by row id, so nothing else reaches such a version alone.

### Reaching the versions from before the unit (a proposal, not built)

For a person the row is one record, whichever version named the unit first.
RTDB cannot tell that from a row that passed from one person to another.

| Way | What it takes | What speaks against it |
|---|---|---|
| (a) An erase by unit, and an erase by row id of the rows that carry it | An erase by row id takes every version up to its commit, with or without a unit, and their index entries | It exists for SQL tables, whose rows carry no unit. A typed table refuses it, so no client can do this today. It would need a new typed operation, and the client would have to find the ids through the unit index before the erase |
| (b1) An option on the order: the whole row | Every version of each row that carries the unit | A row that passed from one person to another loses the versions of the other person |
| (b2) An option on the order: the versions without any unit | Each version of such a row that carries no unit and lies before the first that carries the erased one. It stops at a version that carries another unit | Versions of an earlier person who had no unit are still lost |
| (c) One of these as the default | The same, for every erase | A caller who relies on today's rule loses data and gets no error. Nothing brings it back |

The dangers are the same for (b) and (c), and (c) gives nobody the choice.

- A version of another person is destroyed without an order of that person or of the one who answers for it.
- A hold may cover the earlier versions. An erase under a hold would have to copy them as well, and one without a hold would have to say how many versions without the unit it took.
- Forks and restored cuts find the rows of an erase through the unit. They would have to know the option, so the record of the erase needs a new stored field. That is the owner's decision.

Recommendation: none of them. It is better that the state does not arise: a table could declare that each of its rows carries a unit, and a put without one would be refused.
That is a new field of the definition, and so the owner's decision too (row 66 of [the format changes](format-changes-before-first-data.md)). Bijection prefers it, and does not need the option.
If the option is ever wanted, take (b2), off by default, with the number of the additional versions in the answer.
Where databases are created anew, units with the first write are enough.

## The value of an ordered index

The key of an index entry holds the place, the indexed values and the id of a row.
An erase takes the entry wherever it takes the row. This is known by reading the code, not from a test for each line.

| Where the value lies | What an erase does | Does `purged` wait for it? |
|---|---|---|
| Head | Its entries are masked with the row and left out of the flush (`masking_erased`) | Yes, through the files |
| Log | An entry is never logged. The value lies in the frame that wrote the row, and the key of that frame is destroyed | Yes (`frames_destroyed`) |
| Index files, hot and archived | Written again without the entries and retractions of the erased versions. The key of the old object is destroyed (`Patcher::patch_file`) | Yes (`ContentAudit::index_sections`) |
| Index files that a later build made | Dropped, and their keys destroyed (`Erased::held`, `ArtefactLocator`) | Yes |
| The retraction of A after A became B | The same, also beside another file than that of the row | Yes, if version A is erased |
| Least and greatest values | An index file has none, and the catalog names none. The zone map of a page holds salted bits and times. The metadata of a rewritten page is built again | Yes, with the file |
| Files that a fork and its parent share | The pass visits every retained root of the issuer and its descendants. A database outside them keeps the original | Yes, for those databases |
| A recorded answer | Retired if it read the unit or the row | Yes |
| The bounds of a requested range | A guard is kept as a digest. A dedicated turn stores its key ranges until it lapses | Yes, for the turn |
| Decoded index files in the memory of a node | Dropped when the lease of their key ends, at most 36 seconds after it was given (`leaseCache` in `RTDB.Erase.PlaintextPlaces`) | No |
| The disk cache of a node | It holds sealed bytes only. Once the key is destroyed nobody opens them, and they leave as the cache needs room | No |
| A copy under a hold | It keeps the whole row until the hold is lifted | No. The receipt counts the copies |
| An exported image | It keeps the sealed objects as they were. Its import owes the erases | No |
| The position of a client in an ordered read | The client forms it from the last row (`Keyset`), so it holds the values and the id in clear. The token of a section scan is sealed | No |

`purged` speaks of what is stored: the log, files, derived files, recorded answers and their keys.
It does not speak of the memory of running processes. `RTDB.Erase.PlaintextPlaces` gives the bound there: 15 minutes past the in-flight deadline of the erase, except for freed memory, which the host has to bound.
It does not speak of anything that a client or an export holds.

A total that keeps erased rows keeps its place and its group in clear, by declaration.

A settled purge is not opened again. Builds before 7928d78fa4 and a345e34b4e could settle an erase by unit while an index entry stayed, after a restore in place, the drop or new definition of a table, or a fork at a valid time.

## Values in a computed form

A search of the stored bytes for an erased value does not find a value that only a computed form holds.
This is what an erase does with each form, and what of the row can be computed from what stays.

- **One-bit codes of vectors.** They are the payload of index section entries. The pass writes each section again without the entries and retractions of the erased versions, and the result has the bytes of a section that never held them. Nothing stays. RTDB stores no trained codebook.
- **The learned model of a vector router.** Each split stores `right - left` for two normalized training vectors, and the projection of one training vector as its boundary. A reader of the model who has one of the two vectors computes the other. This is the one form found here that gives a value of a row back.
  An erase by unit taints the generation and erases the model if the unit is among the units of its samples.
  An erase of a row by its id takes the model of each place where the row stood, because a model does not name the rows of its samples (`decide::router::erased_row_places`).
  A model that a fork trained before it knew of such an erase in its parent goes by an erase of the fork (`WriterCore::apply_lineage_masks`, `router_maintenance::models_under`). The fork writes it before the record that says that it knows the erase, and keeps the parent's deadline.
  The parent's receipt waits for it. Each review of a member's images looks, last of all, for an earlier erase of the lineage that names a model which the member still stores (`stored_model`), and says `Model` with the database and the position of that erase. A fork without such a model has no such erase, so it writes nothing and holds nothing up.
  To let the receipt go on, let the erase that is named finish, or drop the fork. A suspended fork is woken for its part, as for every erase in an ancestor.
  The review reads the ledger entries of all unfinished erases before this one in the lineage of the member. Only an erase that nothing else holds gets that far.
  A row that is deleted or expires is not erased, and its bytes stay until the history floor passes its removal.
  A table TTL is no removal: it ends the valid time of a row, and the bytes stay without limit ([transaction](transaction.md)).
  A model whose table was written since its training goes once the floor has passed that training, by the same function, so it does not outlast those bytes.
  The place is trained again after a pause of 15 minutes (`RETRAIN_PAUSE_MICROS`).
- **Column sketches.** A register cannot forget a value, so the erase drops all sketches of the table before the next root, and the pass punctures the sketch pages of older roots. A merge redacts the erased rows before it sketches. The row count stays and gives no value.
- **Filters and page statistics.** The pass computes the Bloom filters and the least and greatest values of each page that it patches again from the rows that stay. It drops the salted zone maps of the file. The key filter of a page keeps the row id of the slot, as the slot does.
- **Unit filter and unit set of a file.** The pass drops and punctures the unit set of a file that it reaches. The unit filter stays until a merge. It lies under a key and answers only a guess of the unit's name.
- **Text statistics.** The erase subtracts the counts of the erased versions from each retained sample. A term whose live count falls to zero leaves the live counts. The history of a term exists only for one that 4,096 rows held.
- **Totals.** An ordinary total is computed from the entries that stay. A total that keeps erased rows keeps their contribution by declaration: if one row was erased, the total less the sum of the rows that stay is the measure of that row. The admission of such a total allows no measure that an erased unit covers.
- **Census.** The erase takes the row out of the live count, the summed sizes and the counter of its group, for every later cut. The rows of the census pages hold sizes, a counter value and coordinates by row id, and the erase removes those of the row.
  The moment of a group is the sum of each change times its commit time. An erase enters it as a delete does, so it keeps the size of the row times the time that it was stored.
  The size of an erased row follows from it and the two times, if nothing else in the group changed in between. The size gives no value.
  A counter has a moment too, and there the value of the counter field follows. An erase that reaches the row of a counter keeps its purge open until the operator replaces the declaration without that counter (`ImagesHeld::CensusKey`), and the new aggregate has no moment for it.
  The names of groups and counters are configuration and stay.
- **Bit-packed and delta-coded columns.** The pass decodes a page or a block of samples, takes the erased values out and encodes the rest again, so no neighbour holds a difference to an erased value. A block of samples has no slot for the erased one.
  A patched Arrow page keeps the slot and the exact length of the page before the erase. The padding thus gives the summed size of the erased values in the page to a holder of the key, until a merge writes the file again.

## A dropped database with an unread range

A dropped database is normally destroyed only once every generation through its end is certified.
Part of a log can be lost for good, and then that never happens.
`kernel_step::unread_step` is the one decision that lets such a database go, and `disposal_verdict` reaches it through `disposal_step`.
It needs all of these:

- The stored drop order carries a decision about legal holds, which its owner read from a complete list.
  The End must have selected that exact record.
  RTDB cannot check that the list was complete, and it does not read the holds again.
  A hold placed after the order does not stop the disposal of a certified database, so whoever orders a drop must keep such a hold from being promised over the dropped data.
- No hold placed after that decision can cover the database (`kernel_step::later_holds_step`).
  This rests on a premise about the owner of the holds.
  The read saw every hold committed before it that covers the dropped database.
  No hold that covers that database can be committed after the read, unless no attempt of this drop order is ever sent.
  Bijection meets it in two ways: it freezes the writer when an installation retires, and it writes the closing record for the members of a lost ledger's lineage.
  The proof assumes the premise, RTDB cannot check it, and nothing here depends on which of the two carries it.
  Every order names the writer epoch that was frozen before the holds were read (`DropOrigin::scope_epoch`), and an order without one is refused at once (`rtdb.cell/drop-writer`).
  Whoever orders the drop of an original does three things in this order: suspend the database, look at the holds, then order the drop with the suspended epoch.
  Bijection does so when an installation retires, and an operator's `Drop` and `DeleteDatabase` need the same.
  `drop_selected` refuses the drop if that epoch has moved (`kernel_step::drop_writer_step`).
  A decision that read a list of holds also carries the version of the suspension's fence (`HoldDecision`), and the drop is refused if another suspension stands (`kernel_step::drop_fence_step`).
  Without it a decision from an earlier suspension would pass if its order named the new epoch.
  The holds of an installation are read in its custody ledger, whose positions say nothing about this fence, so RTDB compares the version of the read only when it was read in the dropped database.
  An issuer that reads the holds first and copies the fence afterwards still passes, and only the right to order a drop stops it.
  A suspension parks the head, and an erase seats it again for a moment, so the head's own epoch moves while the writer stays frozen.
  The drop therefore compares its epoch with the one the suspension names.
  A database that is only parked is not frozen, because a wake can commit a hold, so a drop that names its head's epoch is refused.
  A suspension may name an older epoch than the head's until a resume retires it, and it freezes the head as it is then, serving or parked (`kernel_step::suspend_writer_step`).
  A drop parks a serving database before it compares, so an order that names a serving writer is refused.
  After a resume the frozen epoch is gone, and the holds have to be looked at again.
  A quarantined database has no writer to suspend, and its order names the epoch of its head. So does the order for a head that has no version left for a park.
  The epoch and the fence do not show the premise: a hold can commit after the read and before the suspension, and RTDB cannot see that order of events.
  A branch needs more, because a hold placed on its original can cover it.
  Two things settle it.
  The first is an order that carries `HoldDecision::ParentEnd`: the original recorded the end of the branch before the drop was sent, and a hold placed after that record does not cover the branch.
  `LaterHolds::BranchEndedFirst` excuses the wait for later holds, so the safety of that drop rests on the end that Bijection recorded.
  The order must name this branch, and as original the parent in the branch's own lineage.
  A database that continues the branch after a declared loss is dropped by the same end: the order names that database, and as original the parent of the first database of its line (`lineage::forked_from`).
  Whoever orders the drop suspends that database first, as for an original. It has no hold of its own, because what continues a lost branch refuses one.
  This is a premise too, which Bijection states as its law `BranchEnd.order`.
  The second is the drop of its original (`LaterHolds::OriginalDroppedFirst`), which is how an installation goes that deletes itself with its branches.
  RTDB reads that drop in its own records: the End of the original selected the stored order, and the order names the frozen writer epoch and the fence of its suspension.
  Nothing can commit in the original after it, so no later hold can stand there.
  The original must be the founder of the family and forked from nothing, and the branch, or the first database of its line after losses, must be its direct child.
  Both orders must carry the same decision: no hold stood at one position of one ledger, or one signed release.
  A drop that an earlier version of RTDB recorded counts, and so does the drop of an original that was restored in place, because a restore keeps the id, the birth record and the lineage.
  The record of that drop cannot disappear too early: the disposal of the original waits for every linked child, and a branch is unlinked only after its own disposal was admitted.
  That the drop of the original settles the branch rests on premises about Bijection, which RTDB cannot check:
  every hold over an installation or its branches is a commit of the original;
  a branch, and what continues a lost branch, refuses holds of its own (`admit_retain_hold` in Bijection), so the rows of holds in it are copies of the original's as of the fork;
  the decision is taken after the original was frozen, over its whole list of holds;
  a release is signed over exactly the holds that still stood;
  the branches are dropped after the original and carry its decision unchanged.
  The equality of the two decisions is there for the Copy, which is the original of another installation and takes holds of its own, but was made by an ordinary fork.
  Its order was decided over its own ledger, so it never equals that of its source.
  A branch with any other decision waits (`LaterHolds::Possible`), and so does a database that its birth record does not prove to be the founder of its family.
  The successor of a lost branch continues that branch, also after a second loss, so the drop of the original settles it too (`lineage::forked_from`).
  RTDB cannot see for itself whether a database took a hold of its own.
  A hold of Bijection is an ordinary row, which RTDB does not interpret.
  A fence instance stands only while an erase copies versions under a hold, and is removed after it; the family's `gating_gen` counts every instance of the family and names no issuer.
  So no recorded fact can catch a wrong premise here, and only the owner of the holds keeps it.
  A branch of a branch, a branch of a Copy, of a successor of a lost original or of an imported family waits too, and so does one whose original was quarantined, declared lost, sealed or split instead of dropped over a suspension.
  A repeated order keeps the first decision and the first epoch, so the wait ends by certified coverage or by the drop of the original.
  A Copy itself has no such way out: its source is its parent, so one range that nothing certifies keeps it for ever.
  To repair that, RTDB would need a readable proof that the Copy takes holds of its own and that no hold of its source covers it, for example a purpose recorded beside its birth record when it is made.
  Its order could then be judged as that of an original.
  The birth terms are no such proof, because RTDB keeps only their digest.
  One limit remains when the original is restored.
  The drop of a branch can be admitted, and the original then restored in place to a position below its record of the branch's end.
  The restored original has no such record, so a hold placed after the restore can cover the branch again.
  The admitted drop still finishes under that hold, because its decision is stored and RTDB does not read the holds again.
- `MaskingMarkRegisters::close` closed the masking mark after the End, so no erase of the database can still be published.
  The section below says what has to happen first.
- The database is closed to new readers, no fork of it is under way, and the family's permanent register names every relative. The section below has the order of these reads.
- If a relative lives, `DatabaseLog::account_uncovered` settled every uncertified position: it opens now and owes no erase, or it is lost for good.
- Without a living relative it settled only the positions of the last segment.
  In both cases a last segment that opens keeps the database: this pass failed to certify it, and the next one can.
- `DisposedUnread` is stored, after a copy for each living relative where part of the range is lost.

A range is lost for good if the segment's key is tombstoned, or if every store that the segment's genesis named says itself that it stores nothing.
A lost segment held the chain's only link to the older ones, and proves nothing about them.
The installed-keepers record names their members, so each older segment is opened, or proven lost itself, or the disposal waits for it.
That answer is a `SignedDrop`, which names the store.
A keeper that restarted on another volume runs another store, so its answer leaves the lost store silent.
A silent keeper keeps the disposal waiting, because it can come back with the frames.

`rtdb_erasure_disposal_waits_total` counts each pass that waits.
A pass also waits while uploads of the database are not settled (`UnreadWait::Uploads`). That ends with the lease of the upload and the leases of its keys, normally within about 15 minutes of the drop, so an alert on this reason alone has to look for one that lasts longer.
The purge receipt of an erase waits in the same way for each upload that began before it and did not end, so a crash of the writer can delay it by up to about 15 minutes.
Its incident names the segment, the silent keepers with their stores, and what ends the wait.
It also says when nothing in RTDB can end the wait: the database lost its mark, which also leaves a standing fence instance unsettled, or it lost its birth record, so nobody knows its family and lineage key.
Only if that exact store no longer exists, an operator records it with `rtdb destroyed-keeper-store`.
A keeper that refused its disk moved the store's data to `refused-<number>` in its data directory, so the operator deletes that first.
The statement is copied into the incident.
Until the retirement is written, a keeper that answers again outranks the statement.
After it, a returning keeper can serve nothing: the log has ended, and the key sweep tombstones every key of the log, including those of segments that no keeper described.

An operator repeats an erase on a flagged relative from the record at `lineage/<relative>/unread-relatives/<dropped>`.
It names the lost range, the last erase the dropped database published (`erased_through`) and its last masking record (`last_masking`).
The content of a lost erase is lost with the range.
In the record, `uncertified` does not mean lost.
Only `unreadable` is proven lost, and nobody tried to read `not_asked`.

### A dropped database without its birth record

`family/<database>` in the storage bucket names the fork family of a database.
It is written before the first root and before the log head, and it is deleted only after a disposal is admitted or a birth is refused.
A database without it cannot derive its lineage secret, so no writer ever opened one.
By reading, a crash or an older build therefore leaves no born database without the record; it was lost, or somebody deleted it.
One order of events could still do it: the same id is used at the same time for a new database and for a fork. Ids must never be reused.

The disposal keeps such a database (`UnreadWait::Birth`) and says so on each pass.
The person who gets the alert looks for the object, for what deleted it, and for other missing objects.
Putting back the same bytes from a bucket version or a backup ends the wait. RTDB has no order that does.

**Proposed, not built:** an order `rtdb restore-birth-record --database <id> --founder <id> --statement <text>`.
RTDB checks the stated founder before it believes it: the newest stored root of the database must open under the lineage key of that founder, and where the database's register names a parent, that parent must belong to the same family.
Then it writes the ordinary birth record, stores the signed statement beside it, and the disposal goes on unchanged.
Without a root that opens, nothing confirms the statement. A second flag would then release the disposal without the record: the incident names what stays behind, the lineage key and the fence instances of an unknown family.
The birth record keeps its form. The stored statement is a new one, so the owner decides.

## A masking mark that was lost

No step of RTDB deletes a masking mark, so only something outside it loses one: a deleted object, or a store restored to an older state.
`erase-ledger/src/masking_mark/ledger.rs` compares the mark with the listed and the retired entries. Verus area `ledger_marks` states that a mark put back counts every one of them.
A reader sees the loss as a missing mark under a ledger with entries, or as a mark at no position over two entries or a retired one.
It refuses with `rtdb.erasure/masking-mark-missing`, because an older answer could show erased rows.
If the mark and every entry are gone, the ledger alone reads as one that never erased.
The writer compares it with the head when it opens (`ErasureView::put_silent_mark_back`), as the next section says.

Nobody notices the loss of the whole ledger in these cases:

- Every erase of the database closed units and reached no row. The catalog does not name it.
- A descendant reads the ledger without the head of its ancestor. It is safe again only once a writer of the ancestor has met the loss and the entry is back.

### A ledger that reads as empty

The catalog of the head can name an erase of a row below the newest root while the ledger holds no entry and no mark. There are two explanations:

- The ledger was lost, with its mark. Then a descendant can show the erased row.
- An older build stopped between the erase and its entry, and its next root covered the erase. Before 2026-12-22 no rule prevented that. Then the entry never existed, and the database is as whole as before.

Nothing in the database tells the two apart, so nothing is refused.
A head states the schemas that its database admitted, and `db9b5d302f` of 2026-12-23 changed one that each opening admits. A database that a writer opened with an older build does not open at all ([schema admission](schema-admission-proposal.md)).
By reading, then, no database that opens can have the second explanation, and the ledger was lost. Once a real build has shown that, the writer can refuse such a ledger, and the incident ends.

**What tells an operator.** The alert is `RtdbErasedRowsCanShow`.
Each writer that opens stores the incident as `undecided` and counts it once (`rtdb_erase_ledger_silent_total`). It also arms a pass of collection.
Each such pass counts it again (`rtdb_erasure_ledger_silent_total`) and asks for the next one ten minutes later, also when the database is parked or suspended.
Both log lines name the database, the position of the erase, the number of living descendants and the first 32 of them.
If the descendants cannot be listed, for example because there are too many, the line says so and is raised all the same. `ListForks` then lists them, one parent at a time.
An erase that is entered later does not end the alert, because the descendants still miss the older one.

**Which reads show the rows.** This is read in the code and not tried.

| Read | Shows the erased rows |
| --- | --- |
| The database itself, at any cut, on a state that includes the erase | No. The erase stands in its own files and applies at every cut. |
| The database itself, on a state from before the erase: a replica that is behind, or an older root | Yes, until it reaches the erase |
| A descendant that was born at or above the erase | No. It inherits the erase with the files. |
| A descendant that was born below the erase, in a process that read the ledger before the loss | No. It hides them until its lease on the ledger ends, and then it refuses with `rtdb.erasure/masking-mark-missing`. |
| Such a descendant in a process that opened it after the loss | **Yes, in every kind of read:** present, as of an earlier time, followed, feed, analytical and export |
| The same, for a row that the descendant wrote itself and whose erase it had already resolved | No. That stands in its own ledger. |
| The same, for a file that the erase job had already rewritten | No. The rows are gone. |
| The same, for an erase that a regional import carried as a birth mask | No. The mask stands in the birth root of the imported database. |
| The same, for a child whose birth root states no debt: one forked after the imported database resolved the erase, or by a build before `38c0416b0d` | No. The import rewrites every file and leaves out the rows of a unit that its image had erased, so no file of the family holds them. |

A flush or a compaction of such a descendant can copy the rows into files of its own, and its forks inherit them.

**What to do, in this order.**

1. End the reads of each named descendant now. RTDB has no command for one database that does it.
   Tell the service that issues the grants to issue none for the descendant, and stop its callers. A grant that is out works until it expires. `RemoveGrantRoot` ends every grant of its root, and with them the reads of every other database that the root covers.
   **A suspension does not end them.** It stops commits, and it refuses reads that name a writer epoch. It serves every other read, as [`Suspend`](../../rust/proto/cell/lifecycle.proto) promises.
   Suspend the descendant as well, so that no flush copies the rows into new files.
2. Look below `data/<domain>/erase-ledger/<database>/` in an older version of the bucket and in the recovery copy. If there is an entry, put it back with its pages.
   This is also the quickest way to end the reads: from then on the ledger holds an entry without a mark, so every fresh read of a descendant is refused. Then wake the database: its next writer puts the mark back, the reads work and hide the rows, and the alert ends.
   If a later erase was entered meanwhile, do not put them back: its entry took the first number, the mark counts one entry, and every reader would refuse. RTDB has no command that joins the two.
3. If there is no copy, repeat the erase in each named descendant that still shows the rows. A suspended database takes an erase. Its forks need the same.
   Then remove the object `lineage/<database>/lost-mark`, which ends the alert. While the ledger still holds no entry, the next writer stores it again.
4. Resume the descendants, and give the read rights back.

Do not drop the database for it.

A regional replacement whose birth root retired is not compared, because nothing shows any more which erases are its own.

### What the writer repairs

The writer that owns the head repairs it when it next opens, finishes an erase or refreshes its masks (`ErasureView::put_mark_back`).
It stores the incident at `lineage/<database>/lost-mark` first, publishes the newest erase it folded, and puts the mark back there.
A descendant cannot repair its ancestor's mark. It refuses until the ancestor's own writer has done it, and nothing wakes that writer.

### When the writer cannot decide

The incident has the outcome `undecided` where an entry of the ledger is gone too, or where the ledger holds an entry that the log does not explain.
No mark goes back then. An operator sees:

- `rtdb_masking_mark_lost_total` rises once for each writer that meets the loss, and the alert `RtdbMaskingMarkLost` stays for a day after the last rise. The log line names the database.
  One writer can stay for longer than a day, and a parked database has none, so the end of the alert does not mean that the loss is repaired. The refusals below go on, and so does `RtdbErasureLedgerShort`, which each collection pass raises.
- The incident record says how far the log shows that the mark had come (`told_through`), the newest erase that the writer folded (`owed`), the newest entry that is left (`newest_entry`) and how far the ledger retired its entries (`retired`).
  The log line names the erase whose entry is gone, and where the entry belongs.
  An erase the head names at or below `told_through`, without an entry and above `retired`, is the one whose entry is gone.

What still works, as read in the code and not tried:

- A writer that is already seated decides ordinary writes from its state in memory, which its own log masks. That lasts until its next flush cut or root, which refuse. The unflushed log then grows until its limit refuses writes.
- Nothing is lost from the log or the files.

What refuses, in the database and in every descendant that has it as an ancestor:

- Opening a writer or a read-only copy, and every refresh of one.
- A read at an earlier version, a followed read, and a confirmed read.
- A new root, a fork and an erase. The status of an erase that owes its mark stays pending.
- Closing the mark when the database is dropped. The disposal then treats the mark as proven lost, as the next section says.

The ways out are these, as read in the code and not tried:

1. An entry is gone. Put it back from a version of the bucket or from its recovery copy, with its pages, as the next section says.
   Nothing remembers that the loss was undecided. The next writer that opens reads the ledger again, finds the entry, and puts the mark back by itself. No other step is needed.
2. No copy of the entry exists, or the ledger holds an entry that the log does not explain. Then only a drop of the database and its descendants ends the state. The next section says which databases can still be dropped, and what that means for the customer.

Do not write a mark by hand, and do not put an older version of one back. A mark that is too low shows erased rows in every descendant, and one that is too high hides that an entry is missing.

## An owed erase that its ledger refuses

A writer stores the pages of an erase first, then its entry, and then raises the mark.
The next writer finishes what a stopped one left, before it opens:

- Pages without an entry belong to nobody. If this program forms the same pages it takes them. Otherwise it stores its own under the next set of names (`Entry::page_set`) and leaves the others, which go when the erase is retired.
- An entry or a page that was sent to the recovery bucket and then lost here is put back from that copy, with the same bytes. A new seal gives other bytes, and the copy refuses them.
- A lost page without such a copy is put back from the log, if this program forms the pages as the entry's writer did.
- An entry that stands is compared with the log by what it says, never by its bytes. The mark rises only if they agree.

What is left is refused with `rtdb.multi/erase-ledger` or with the code of the object's own fault: a recovery copy with other bytes or without its key, a damaged entry or page, one that says something else than the log, an entry with a field that this program does not know, or a lost page that this program would form in another way.
Then no writer opens the database, and each attempt counts `rtdb_owed_erase_refused_total`. The alert is `RtdbOwedEraseRefused`, and the log line names the database, the position and the fault.
No row comes back meanwhile: the mark stands below the erase, so the erase is not acknowledged, and no reader takes its entry.

An operator does this, as read in the code and not tried:

1. If a newer version of RTDB ran before, start that version again. It can read what it wrote, and it finishes the erase.
2. If an object is lost or damaged, put it back from a version of the bucket or from its recovery copy, under the same name and with the same bytes. The next attempt finishes the erase.
3. Otherwise suspend the attempts, so that no node opens the database, and read its masking mark. **If the mark is at the position of the erase or above it, stop here:** readers use the entry, and the section "An erase ledger that lost an entry" applies.
   If it is at no position and the entry cannot be read, the mark itself may have been lost: the section "A first entry that cannot be read" says how to tell. Remove nothing before.
   Otherwise, if it is below, no reader has used the entry. Keep a copy of the object `data/<domain>/erase-ledger/<database>/<position>`, with the position in 16 hexadecimal digits, and remove that object. Leave its pages.
   Then let a node with an empty read cache open the database. It writes the entry again from the log.
   If the recovery bucket has a copy of the entry, the node puts that copy back instead. A copy is sent only after its writer compared it with the log, so a program that refuses it is older than that writer, and step 1 applies.

Report the fault in each case but the first: no step of RTDB writes an entry that differs from the log.

### A first entry that cannot be read

A ledger can hold one entry while its masking mark is at no position. Then one of two things happened, and only the number in the entry tells which:

- A writer stored the first entry and stopped before it raised the mark. The erase is not acknowledged.
- The mark was lost and was opened again at no position. The erase may be acknowledged, and a reader that takes the ledger as empty can show the erased rows.

If the entry cannot be read, nobody knows which it is. So every reader of the ledger refuses with the code of the fault that the entry gave: the database, and each descendant that has it as an ancestor.
A wake refuses before it seals the head `Hot`, so a parked database stays parked, and the owed erase is not reached: `RtdbOwedEraseRefused` is not raised. `RtdbOpenRefused` is, with a line that names the database, the position and this section.
Nobody opens the ledger, so the writer's record `lineage/<database>/lost-mark` and the alert `RtdbMaskingMarkLost` do not appear either, also if the mark was lost.
A collection pass that meets a damaged entry raises `RtdbErasureLedgerShort` and keeps what an erase job of the database claimed.
Nothing else is lost by it. The log, the files and the entry stay as they are, and a read that is answered again ends the refusal by itself.

An operator does this, as read in the code and not tried:

1. Look at the fault in the line. A key home that is damaged, denied or down is repaired there, and the ledger opens again. The entry has no fault then.
2. If the entry is damaged, put `data/<domain>/erase-ledger/<database>/<position>` back from a version of the bucket or from its recovery copy, under the same name and with the same bytes.
3. If no copy exists, look for an older version of the masking mark that names a position, for the object `lineage/<database>/lost-mark`, and for an earlier alert `RtdbMaskingMarkLost` of this database.
   If one of them is there, the mark was lost. If the bucket keeps no versions, nothing proves that the mark was never raised. Treat it as lost.
   A lost mark whose entry is gone too has no way back. Drop the database and each descendant that has it as an ancestor. Read their erases first, as step 6 says.
4. Only if older versions show that the mark never named a position, keep a copy of the entry and remove it, as step 3 of the section above says. The next writer writes it again from the log.
5. After step 2 or 4, wake the database itself. Only its own writer publishes the erase or puts the mark back. Its descendants refuse until it has, and nothing wakes it for them.
6. To drop the database instead: a damaged entry ends it without more. If the entry can only not be read now, the drop is refused, and names `owed_counters_abandoned`. An order with that statement ends the database.
   The disposal still reads the ledger. It waits, with its files, until the entry can be read or is removed. An entry that is removed hides its erase from the descendants for good. So repeat the erase in each of them that shows the rows before you remove it.

If the database has ended already, nobody can wake it. Its disposal does the work of step 5: with the entry back it publishes the erase that the log owes, or flags the living relatives, and closes the mark. The descendants refuse until then.
If the disposal finds that the mark was lost, it flags the relatives, and they refuse for good. Then they are dropped too.
The same holds under a restore that hides the head. The drop ends the database there and takes the restore with it.

## An erase ledger that lost an entry

No step of RTDB deletes a ledger entry before it is retired, except the disposal of its database.
So an entry that is missing below the masking mark was lost outside RTDB: a deleted object, or a store restored to an older state.
The mark counts the entries, so every reader refuses such a ledger with `rtdb.multi/erase-ledger`.

Collection does not read the rows. It takes an erase that the ledger does not name as finished, and frees what its job claimed.
So it checks the count too (`ErasureStorage::active_erases`). Where an entry or the mark is missing:

- It keeps each file that an erase job of that database claimed above the retirement frontier. All other files are collected as before.
- It counts `rtdb_erasure_ledger_short_total` and logs the database as `issuer`. Each collection pass of a database checks its ledger, also when it holds no claim. The alert is `RtdbErasureLedgerShort`.
- Its own retirement of erases stops, a cold file is not settled, and a purge is not reported.

A disposal deletes the entries under a mark that stays, so a missing entry is no loss once its sweep may have begun.
That is once the disposal is admitted and the lineage register is closed with nothing linked to it, or once the id is spent.
All of these stay, so a sweep that stopped halfway goes on without an alert.
`closed` alone does not say it, because `close_to_readers` sets it while relatives still read the ledger.
`RTDB.Erase.LedgerCount` has the proof, and one counterexample for each flag alone.

An operator does this:

1. Read the log line. With the code `rtdb.erasure/masking-mark-missing` the mark is lost, and the section above applies. Its repair also ends this alert.
   A dropped database has no writer that repairs it. Then the files stay, and the alert goes on, until the last relative that reads the ledger has ended.
2. Otherwise list `data/<domain>/erase-ledger/<database>/`. The last part of each name is the log position of an erase in 16 hexadecimal digits.
   The head at `lineage/<database>/erase-retirement/<domain>/head` says how far the ledger was retired. The missing entry is above that.
3. Put the lost object back from a version of the bucket or from its recovery copy, under the same name and with the same bytes. Its pages are under `data/<domain>/erase-ledger/pages/<database>/<position>/`.
   The next pass then finds the count right and collects what it kept. Nothing else has to be done.
4. If no copy exists, RTDB has no command that ends this state, and time does not end it.

For the customer, a lost entry without a copy means:

- The database and its descendants refuse each reader and writer that opens after the loss. A writer that read the entry before goes on until it stops or the next erase is published.
- The files that erase jobs claimed above the frontier stay. They can hold rows that an erase named.
- No purge of this database is reported complete, the lost one and every later one included, so their deadlines can pass. Tell the customer that these erases are not proven complete, and keep the log and the files: they show what the lost entry covered.

Dropping the database and all its descendants ends the state. Drop the descendants first. The drop does not read what the entry said:

- A parked database is suspended and then dropped, as always. No wake makes it hot: a wake checks the ledgers first and refuses with `rtdb.multi/erase-ledger` before it changes the head.
- A serving database can be suspended and then dropped while its writer still holds the lost entry in memory. Do not restart that writer, and send no other erase first.
- A database whose head is hot and that no writer can open cannot be suspended. This happens when its writer stops after the loss. Order the drop with the writer epoch of the head and a hold decision without a fence. It can be refused with `writer-epoch-stale`, which tells another epoch: read the holds again and order the drop with that one. The drop waits until the writer is proven gone. [How it ends the head](control-plane.md#drop-at-the-last-head-versions).

- A committed restore that is not finished hides the parked head, and only a writer can finish it. The drop ends the database under it. Without a suspension the order names the writer epoch of the parked head and a hold decision without a fence. The restore ends with the database: a retry of it is told that the database ended.

These cases still have no way out, unless a copy of the entry is found:

- A resume had begun when the entry was lost. Only its own seat finishes it.
- The keepers of the last segment have no quorum. Then only a declared loss ends the database.
- The drop decided on `TargetOnly`, and frames that no root covers are unread. Its disposal waits.

The rebuild of a lost fence register suspends an installation before it drops it, so it cannot drop such a database. Order that drop directly.

The drop settles no erase. The outstanding erases stay pending until the disposal has destroyed the keys and files of the database.

### Where the legal deadline starts

The deadline is a promise to the person who asked, so it runs from the request where the submit names one (`EraseUnits.requested_at`), and from the commit otherwise.

- The earliest request of a batch counts for the whole batch, because a batch has one ledger entry and one deadline.
- A deadline that has passed at the commit is accepted and stated as it is. The work starts at once and raises the incidents of a late erase. A refusal would leave the data in place.
- A time after the commit is refused, or an erase could buy itself a longer deadline.
- The status and the receipt give the request, the commit and the deadline. RTDB cannot know when somebody asked: the first is the caller's word and the second is RTDB's.
- Writes are never held back for a time before the erase existed. The throttle of a removal that falls behind counts such an erase from 24 hours after its commit (`Entry::removal_due`), or one late request would stop every write of its database.
- `target` stays 24 hours from the commit, because it is an aim for work that cannot start earlier.

### An erase that passes its deadline

A lost entry can hold an erase past its deadline. This is what is told and recorded, here and for every other cause:

- The operator of the cell is told, from seven days before the deadline on. An erase whose own entry is lost pages at once, because its deadline cannot be read. `RtdbErasureNearDeadline` names the issuer and the position. With `rtdb.multi/erase-birth-under-way` it waits for the successor of a lost database: repeat the declaration, or let the id of the successor be spent. A drop whose disposal is late has `RtdbErasureDropUnreadableLate`.
- RTDB tells the customer nothing by itself. Their erase status stays `Pending` with its original `erase_by`. Whoever operates the cell has to tell them.
- A drop, a retry or a repaired entry moves no deadline.
- If the erase is purged later, the signed receipt carries `erase_by` and `observed`, and `observed` is the later one. No other field says that the deadline was missed, so compare the two.
- The status of an erase whose own entry is lost is refused with `rtdb.multi/erase-ledger`. It is neither `Purged` nor unknown.

Drop the descendants first: a living one keeps the ledger and its files, and the alert goes on.
The disposal then waits for a retention hold on the drop, as for every other database. Once it is admitted and nothing is linked to the database, the lost entry holds nothing any more, and the sweep takes the files.
A drop deletes all the customer's data in that database, so the customer decides it, and it does not make an earlier deadline met.

Do not lower the mark or its count, and do not write an entry by hand. Either one makes the ledger look whole, and the rows of the lost erase come back.

A successor of a declared loss that has ended is kept in the same way while a fork from before the loss lives.
If its mark is lost and not an entry, it is not kept for that: it has ended, so no writer puts the mark back, and its disposal flagged the relatives as the next section says.

## An erase that a dropped database still owes

A writer can stop after the commit of an erase and before its masking mark rises.
The next writer publishes that erase first, and so does every park and flush.
A drop of a quarantined or exhausted database ends the log without either, so the erase can stand in the last segment, unpublished, while a fork still reads.
Certified coverage does not show it: a certified frame was opened as sealed, and nothing looked at what it does.

So `Collector::settle_issuer` judges the log before it closes the mark, whatever the coverage says, and also while a retention hold keeps the database.
`kernel_step::owed_step` is the one decision:

- The mark closes if nobody else reads, or if no masking record stands above the newest stored root.
  "Nobody" is said only of a database that is closed to new readers, as below.
- Otherwise `DatabaseOpener::finish_ended_erasure` replays the log to its End and publishes the erase as a recovery would. Then the mark closes over it.
- If that fails, `account_uncovered` reads everything above the root. The mark closes if it opens whole and owes nothing.
- While the whole range opens, any refusal of the publication keeps the mark open, and the next pass tries again.
  A refusal that its caller must not repeat (`Retry::Never`) is no proof either: an object that is missing while a relative trims, a denied permission and a shutdown carry that kind, and all of them pass.
  A refusal that never passes keeps the database for ever, and `rtdb_erasure_disposal_waits_total` says why.
- The erase is lost to the relatives only if a part of that range or the mark itself is proven lost.
  Then every living relative carries the record `lineage/<relative>/owed-erases/<dropped>`, the incident `lineage/<dropped>/owed-erase` follows, and only then the mark closes.
  The family is read again before and after the flags are stored, so that a fork that was under way during a long attempt gets one too.
  A fork inherits the flags: `OwedErase::flagged` and `DisposedUnread::flagged` answer for the database, for each ancestor and for the incident of each ancestor. An ancestor's flags stay while a child is linked to it, also after its own disposal.
  `rtdb_erasure_owed_erase_total` counts it, and an operator repeats the erase on the flagged relatives.
  The record names every owed erase whose ledger entry was written: its erase ids, its row ids and the digests of its units, all without plaintext.
  An entry that is damaged for good names its erase by position, with the refusal in `unread`, and raises `RtdbErasureLedgerShort` for itself.
  An object of the ledger that opens and does not decode (`rtdb.multi/erase-ledger`) is not told as lost. The record is not written, the disposal waits, and the same alert is raised at each pass.
  For an entry the cause is a newer build, and a node of that build ends the wait. For the head of the retirement journal, which is stored in plain text, it can be damage: the message says that the journal is inconsistent.
  Then put `lineage/<database>/erase-retirement/<domain>/head` back from the bucket, in the last version that was whole. An older one says that fewer erases were retired, and every reader refuses if one of their entries is gone.
  A declared loss records the unnamed range on every relative, but it raises the incident only if an erase is known to be lost.
  The mark names a version and the End of the lost log a log position, so the mark is translated by the version line of the newest root. Without a root that opens, the mark excuses nothing and the incident is raised.
  An owed erase without an entry cannot be described any more. Its caller got no answer, and its erase id would start with a position in the lost range.
  The admin request `read_lost_erases` answers, for one living database, these records and those of disposed unread ranges.
- If the members of the family are unknown, nobody can be flagged, and such a database is kept.
  A fork whose edge or link stands counts as unknown: the erase is published for it, and an uncertified range waits for it.
- A process that opened the storage without masking marks can judge none of this, so it refuses the disposal.

Who else reads is asked in one order, in `disposal_evidence::relatives`:

1. `lineage::close_to_readers` sets `closed` in the database's lineage manifest, by one conditional write. The same register admits every fork.
   From then on no fork edge opens on the database, and a child links only while its own edge is open in the register that the link swaps.
   An attempt that was prepared earlier, or whose edge expired and was pruned, is refused, and its child id is spent.
2. `lineage::forks_of_closed` reads the live children, the open edges and the edit in progress from that manifest. An open edge or an edit makes the answer unknown. An ended child is closed and asked in the same way.
3. The family's permanent register is read last. A linked child that it does not name makes the answer unknown. A member that recorded an ended parent and never linked can never link, so its id is spent.

`RTDB.System.Compose.Lifecycle` proves that nobody new reads through a closed database, and that whoever is born later below it descends from a relative that the disposal named.
Each guard has its counterexample there.

While a retention hold keeps the database it stays open to forks, so nobody can say who will read it.
Then only a published erase, or a log that owes none, closes the mark. An erase that can never be published waits for the end of the hold.

A declared loss gives up the tail of the log, and an erase with it. Until the decision about legal holds the bytes of that tail stay on the keepers under a live key, so an erase that it may contain is not proven complete. Operators see the reason, and the person who asked for the erase sees only that it is not complete.
So `record_lost_erases` closes the lost database in the same way before its release, and flags every living relative, an older fork as well as the successor.
Its record names the erases that the ledger still describes past the mark, and the range past the surviving position as `declared_lost`: nobody can name what stood there, and a caller may have got its answer.
The release waits while a fork of the lost database is under way.

A lost database can stop in the middle of a publication, and its instance in the family's fence slot then gates every write of its descendants, the successor's first of all.
So `settle_lost_issuer` runs at the start of each collection pass over a lost database, before anything that the release waits for: it flags the relatives with `record_lost_erases`, closes the masking mark, and only then removes the instances and queue places of the lost database.
Each step is stored, so a pass that stops between two of them is continued by the next. The settlement closes the slot for the ended database by the same write that looks for its instances (`SlotRecord.closed`). So a delayed writer of it either placed its hold before, and the settlement finds it, or it is refused with `rtdb/fence-issuer-ended` before it tells anybody anything (`drain_step::enters` and `settled`, laws GATE-10 and GATE-11). The same goes for its publications and its restores, and no other database of the family is concerned. The closing stays for as long as the slot does, because nothing bounds how long a process can stall. It costs about 40 bytes for each ended database of the family, in the one object that every gate of the family reads. Until the mark is closed and the slot is settled, whoever meets an instance of the ended database judges it: a gate ignores it where a pass would remove it, and a hold or restore that finds the slot taken frees it (`settle_ended_issuer`).
The instance is the fence of one erase. The holds on rows and the decision about the log of the lost database stay as they are, and the log stays under its hold.

The instance of a hold can be the last trace of a hold that its caller was told of, because the loss can take the committed erase with it.
So `lineage/<ended>/unconfirmed-holds` (`UnconfirmedHolds`) is written before the mark closes. It says whether somebody may have been told: not where the lost segment was sealed at the end, and not after a drop of which no part is lost for good. If the record is missing or damaged, the answer is yes.
An instance of a hold is added to that record first and leaves the slot after that. It names the units by the digests under which the erase ledger closes them, also after its erase was committed: the log can be lost before the ledger names them (`HeldUnits::AllFor`). If nobody was told, it is dropped, and the entry says so.
Otherwise its units stay gated from the record: the successor and every fork refuse writes to exactly these units, and every restore, until the retention authority decides. For a loss that is `decide_loss_holds`, for a drop the hold decision in its order.
A pass can release a hold only with a `HoldRelease`, which nothing but a clear decision about this database gives, and only while no later hold can have followed what the decision saw (`drain_step::releases`, law GATE-9). It is bound to the version of the record that was read before, so an instance that is handed over meanwhile makes it void. No verdict about the disposal stands in for it: without such a decision the disposal waits, and the operator is told (`UnreadWait::HoldRelease`). Every pass asks again before it destroys anything, also after the tombstone stands, so a decision that comes later is applied. The slot is free for other holds meanwhile.
Each pass tells the operator which database left how many holds on how many units, which writes wait and who decides (`UnreadWait::UnconfirmedHolds`). A refused write of a fork that waits for more than a minute logs the same.
A record that can not be read keeps in the slot the holds that still stand there, and is told as `UnreadWait::UnconfirmedHoldsUnread`. Nobody knows then which units it named, so the successor and every fork refuse every write until the decision, which writes the record anew, or until the object is put back. The same goes for a record that is missing under a closed mark. The decision removes the digests from the record in the same step.
If the control record of the loss is damaged for good, the slot is freed all the same, on what the End says. Holds that somebody may have been told of then wait until that record can be read again, because no decision about the loss is taken before (`UnreadWait::LossStart`).
A lost database that also lost its masking mark can never close it. Its record is written all the same, so a loss that left no hold ends without a decision. An instance in the slot stays, the slot is not closed for the database, and `rtdb_erasure_disposal_waits_total` says so.

A seated gate remembers a publication that it saw and that is gone since. It opens in two cases only (`drain_step::drained`, Verus area `closed_mark_gate`).
Either the issuer's mark covers the erase, and the same renewal read what the erase closed.
Or the mark is closed below it and `lineage/<issuer>/owed-erase` is stored, which follows the flag of every living relative.
A database that was dropped over an unreadable tail closes its mark below an erase in the same way, and the same rule opens the gates of its forks.

A pass that waits can replay the whole log. So each deferred pass in a row doubles the wait before the next, from 30 seconds to at most 15 minutes.
Something that ends the wait, such as a keeper that answers again, is seen up to 15 minutes later.

A published erase is still owed until every relative purged it.
A child keeps the ledger of the dropped database through its lineage link.
A fork taken from a lost database before the loss is no child of the successor, although it reads the successor's erases.
So a dropped successor keeps its ledger and its link while such a fork lives and the ledger holds an entry above its retirement frontier (`Reclamation::owes_beside_loss`).
A ledger that lost an entry or its masking mark is no answer, so it keeps the successor too, and `rtdb_erasure_ledger_short_total` counts it in each pass.
Nobody can put the mark of an ended database back, and without it nobody can show that the files of such a fork were masked. So this wait ends with the last of these forks.
A ledger that was lost together with its mark, before the end, looks like one that never held an erase. Nothing that is stored tells them apart.

An end closes the masking mark before its disposal is admitted, also where no erase was ever issued and where the birth record is gone. So a publisher that was delayed adds no erase that the disposal did not judge. `require_ended_mark` holds every end to it: it refuses a mark that is still open, and tells an operator. Only a mark that was lost is let through, because nobody can close it, and the end flagged the relatives for it.

## Ordered unit bindings

The shared binding judgement takes positive liveness at the append's predecessor.
The caller seals the carrier under an exact unit and sends those same bytes as its proposal.
The unit encodes the big-endian R97 cell, the ASCII tag `RTDBIND2`, six big-endian bytes of Unix milliseconds and ten bytes of minter entropy.
Submit and Stage refuse an undated binding reference as `InvalidRequest` with `NotApplied`, regardless of intent.
Replay, binding storage and descendant evidence require the dated format.
Standalone units and units minted for Home rows use the big-endian `HOME_UNIT_PREFIX` published by the Data API.
A row with numeric cell `0xFFFF_FFFF_FFFF_FFFF` still routes by that cell, and a unit minted with its prefix anchors at Home through the cross-owner attachment path.
A vacancy creates the proposed unit, and a live match attaches idempotently.
A live mismatch in Submit or Publish returns the current unit, the selected mutation ordinal, and the zero-based index and exact value of the conflicting reference in that carrier's `PutBound.bindings`.
The caller can use those coordinates to reseal the affected unit when the carrier has several bindings.
An exact-match-only request refuses on vacancy.
Wrapping-generation attachments retain their separate domain and floor.
The create verdict requires a create-only live binding in the same decision as the carrier attachment.
`typed.ordered-unit-binding-proposals` advertises the proposed-unit contract for `Mutation.put_bound`.
`typed.ordered-unit-binding-adds` extends it to `BoundedAdd.bindings`. A bound add judges its bindings on every add and always writes its counter, so each premise names a put. A created counter carries the bound units. A live counter must already carry them, so its count is erased with the unit.
Conflict coordinates then index the add's `bindings`.
The database declares `sys.unit_bindings` with binary `unit` and `subject` columns, an integer `issued` column, key-place placement and `_place` visibility before its first bound put.
The create records the deciding position in `issued`.
The declaration indexes both `by_unit` and `by_subject_issued_unit`.
Family erase-by-name uses `Query.family_subjects` on the root with its original exact and family routes, opaque subject and `x-rtdb-require: typed.family-subject-hits`.
The serving node captures the recursive membership and a distinct intake cut for every member, then authenticates those cuts and the current scan position in the continuation.
Each member scans the `by_subject_issued_unit` index over bindings and lineage attachments at its intake cut under the current family mask.
The exclusive row keyset survives closure of the last row, and any internal section continuation stays at the held cut that issued it.
Pool members relay hot reads to the serving writer.
They open cold and ended reads from checked roots and settled suffixes through the read-only opener.
The pool signature attests the authenticated principal, presented grant chain, canonical Read digest, addressed member and deadline.
The member verifies its pool's signature with expiry slack, opens the chain under its own pool roots and checks its tenancy, audience and catalog visibility.
The root scan delegates same-pool members and sends cross-pool member steps through the original client's authenticated ingress call.
Ingress negotiates `typed.family-member-relay` on the target listener and binds the caller's original query and credentials to each remote step.
The target admits that chain against the routed TLS key under the cell's grant roots and verifies the root pool and name, descendant relationship, root and member readership, and local member state.
The remote exchange carries no pool delegation.
The root keeps the same ordered member cursor, original ceilings and exclusive keysets across pool routes.
A remote refusal fails the scan, including when a target lacks the relay capability.
The target's answer cutoff accompanies every remote page and bounds its delivery.
Each returned hit binds its unit to the authenticated logical member ID and the exact place and label from the admitted binding row.
The binding label is the full `_place` value, including any member suffix.
The logical member remains the hit's identity for inherited rows and rows read from a physical owner.
The direct embedded member-page API accepts a positive candidate budget and returns its examined count and exclusive member position.
It shares the hosted strict candidate reader, place selection, hit projection and transition from bindings to attachments.
The local directory seals a version 2 cursor over the fixed intake, member, request, scope and that position.
The producer gathers every page, resolves closure routes using the exact hit labels and places, and issues the existing root erase with the returned units.
Only the selected arm can read or create this point internally, under the write grant for its binding label.
The ordered judge checks every binding label in that arm before returning an expiry, point or closure judgment for any of its bindings.
The carrier receives the proposed bytes in its ordinary unit set alongside its exact wrapping generations.
The live binding row carries its own unit, so the existing R97 anchor registration and erase paths include it.
Stage checks and indexes the sealed proposal with the carrier's explicit attachments so a closure can refuse or retire those staged bytes.
The closed refusal reports the mutation ordinal and echoes the exact submitted reference at its zero-based index in the carrier.
An in-flight R97 freeze at the binding owner parks both intents in the writer, releasing the current ordering attempt.
A parked binding stays an internal replan even when materialization follows a conditional arm selection.
Local Stage checks the supplied proposals' anchor freezes before writing their bodies and again before installing the staging root.
It preserves the existing closed-unit refusal for supplied bytes after closure and leaves the binding-point judgement to Publish.
Home coordinates the install with the relevant anchor owners and the custodian.
Only the custodian's share carries the directory edit, and Stage answers once the custodian has installed it.
Unary and paged Publish enter the same ordered writer path and rejudge only the selected binding before settling the parts.
The judge reads the missing binding at the same predecessor using the selected carrier and its exact reference.
A unit closure during candidate execution returns to the judge only when it names a unit in the selected binding verdicts.
Commit or clear wakes the rejudgement at a current cut via applied-head progress or the poll interval.
The park ends with ordinary Busy after X8 plus one failover, with the same code used for other incomplete predecessor evidence.
Once the erase commits and masks the binding, the proposal for the closed unit refuses and a fresh proposal can create the next incarnation.
The marker row supplies closed-unit evidence after the live binding disappears.
The applied arm in the recorded request names each proposal and the applied batch records only carriers with those exact attachments.
Embedded derives the binding key's numeric cell from the fork-shared row IID key and supplies the same judge with its ordered row and family mask.
The carrier share records the exact binding point and create or existing verdict after its marker.

### Retained family subject scans

The root scan resumes bounded roster discovery and records each logical member's intake ceiling under its verified delegated or client grant.
The query's work budget counts directory steps and member exchanges separately from binding candidates.
[SubjectGrant](../../rust/crates/typed/src/erase/binding.rs) caps visits at 256, examined candidates at the section work bound, and returned hits at the lesser of the effective page size and candidate allowance.
The receiving adapter retains that grant independently of the untrusted reply.
Both profiles cap a page at the lesser of the caller's grant and 256 visits or 4096 candidates respectively.
The typed engine charges candidates before filtering and carries the unspent grant across member exchanges.
The embedded directory fixes the roster at an epoch in one step and looks up each member's ceiling at that epoch when visited.
An exhausted budget returns an incomplete page with an opaque continuation even when no hit was found.
The receiver checks the member grant, catalog visibility and live retention before reading under the current family mask.
The owner page receiver admits its own archived head under the mask after checking the physical database's live floor.
The cursor walks one table and logical place at a time and advances after the last examined candidate even when its row was filtered out.
It preserves that exclusive position until the current place is exhausted.
A refusal from any selected window aborts the scan.
Erase-by-name submits the units from the completed scan to the root's erase-by-digest path.
The carrier can reuse a premise with a marker for its own carrier place.
An erase copy removes its unit's premise as it folds the closure, so closure retirement cannot restore liveness.
CU1 checks every binding creation against the keeper-witnessed lower bound and applies the durable proposal horizon at the ordered Submit or Publish cut.
Embedded databases use the same check against their explicit time witness and apply the same proposal horizon when opened with a witness window and maximum skew.
Adopt first checks the descendant's witnessed birth and inherited ledger prefixes.
An older adoption uses the authorized member-read route to get the live binding's issuance version and applied erase-ledger marks.
The read checks member Write authority, member audience and write label, then opens the binding at the retained cut under the admitted family mask.
Submit and Publish re-enter the decision only after the entire probe proves Live or NotLive for every requested point.
Transport failure or incomplete coverage returns a typed refusal without publishing probe results.
A client-authenticated cross-pool point probe uses the same ingress scope and exact write-label checks.
The deciding writer rechecks those marks before attaching the unit and records the descendant with the carrier premise.

## Family-head proof preparation

**No shipped build runs this, because `EraseActivation` is closed.**

The planned family head orders closure, pins, destructive authorization, shipping freeze and certification through one founder-scoped witness.
The finite model has independent regional preparations and reads based on the witness journal.
It exercises exact retry after competition, post-expiry tenure fencing, restore invalidation and terminal recovery evidence.
It also models a version shared between a pinned unit and a closed unit, a read at a partitioned former leader, a stale election after voter disk loss, and shipment rollover between two recovery buckets.
E2 uses the recovery witness on a DynamoDB multi-Region strongly consistent global table ([storage.md](storage.md#recovery-witness)).
Its conditional single-item puts are the witness compares, its strongly consistent reads are the quorum-confirmed fresh reads without leader leases, and DynamoDB owns replica membership and the recovery of a lost region.
E2 and E4 activation require final-phase Lean results in `RTDB.Erase` and concrete E2 fault evidence as recorded in `VERIFY-DEBT.md`.

`Data.ReadRecoveryCertificate` uses the database's writer route and verifies the exact database and writer generation for a caller with unrestricted Read.
The serving writer revalidates the bound scope before answering.
While E2 is disabled the endpoint answers `recovery_certificate_unavailable`.
Only an activated authority can affirm that no eligible certificate exists or return a challenge-bound certificate attestation from the current pool signing slot.
The whole-Cell cut verified at the recovery witness yields each database's certificate through `VerifiedCellCut::certified`, which fixes the bucket end from the live class window and the witness time of the verifying view.
Control must build its per-database recovery certificates from that projection, never from a `CoveredCut` advertisement.

The passive key-home protocol settles each registered preparation against the witness entry at its original revision.
Each regional adapter fences late writers and releases that preparation's custody idempotently.
An object whose preparation epoch has closed can be reclaimed when the committed chain and all other protected custody exclude its digest.
Regional settlement is retried independently of the already recorded commit outcome.

The PC-D10 scenario shares the witness with source registration and closure retirement.
Fresh admission checks both the source and target scopes and retains the original mint expiry across a bound raise.
Historical verification can read the carried issuance proof after loss of the source suffix.
This scenario prepares the E4 proof and keeps the E1 dated-work activation separate.

No shipped build prepares or commits an erase seal, because `EraseActivation` always refuses.
An ordinary erase, also one that reaches the forks of a family, is owed through the issuer's ledger and masking mark and uses no family head.
The E4 erase seal opens the issuer's published ledger entry at its logical history position.
For an issuer's erase by unit, the first create-only ledger entry supplies the admission time, the time its files are due to be rewritten by, recorded in-flight bound and sorted unit digests.
The family transition appends that exact effect to the issuer's closure chain through `FamilyHeads`, together with any source registration prepared against the same predecessor.
Both regions stage the canonical `FamilyState` before the witness compares that predecessor.
The erase seal settles only after the witness records the closure's successor.
Retrying a retained preparation consults its original witness revision, and reconstructing an exact retry from the ledger returns the same committed seal even after the family head moves.
A group that was rebuilt at other log positions finds its erase by issuer, position and effect. It is judged at the present head, and its own closure does not refuse it.

## Instant series

The transaction fold applies closure to inline blocks and their retained changes before the head becomes publishable.
The closure comes from the ordered record so replicas rebuild identical slot positions.
A read additionally applies the current family ledger, including closures newer than its selected cut.
The retained edits lose an erased sample in the same rewrite: its put, and each edit that removed it (`InstantSeriesManifest::forget_edits`).
The place, the series id, the key and the label can each name a person, so none of them stays.
Such an edit keeps its position in its commit and its table (`Edit::erased`), so the commit is still named.
It keeps an address only where it ended a sample that stands, or one that its own commit had put before it, because the history check holds the end of that sample against the edit.
Its extent and its label are then those of the samples that stand.
A removal that hit no sample, such as a repeated delete, names the same person. It loses its address when an erase takes any sample of its series, unless it ended one that stands.
A fork with a valid-time cap inherits only the removals that ended a sample it holds (`capped_valid_time`). Any other would name a sample that no erase finds in the fork.
A removal of a series that holds no sample at all has nothing that leads an erase to it. That one goes only as the read floor passes a later series edit.
The units of a removal need no field of their own: a block keeps a removed sample with its units until an erase takes it, so the erase finds the removal through the sample.
An image is clean only when this rewrite changes nothing in it (`images::resolved`), so no receipt settles over a retained key that an erased sample still leads to.
One decision, `changes::edit_keeps`, says for both stores what such an edit keeps.
The embedded store does the same to its retained cuts (`SeriesInstants::forget`), because a snapshot stores their changes.
Its feed orders the edits of a series by the submission, not by the series, so no ordinal moves when an edit loses its address.
The feed has no key to tell such a change with, and no event stands at the version of the erase.
`InstantSeriesManifest::erased` marks each table that lost a sample with the version of each such erase instead, and names no place.
A table keeps at most 64 marks (`EraseMarks`). Above that the two oldest are joined into one span, which can end a page too much and hides no erase.
A feed whose page reaches a mark ends, in whatever place it reads, and the reader takes a new read.
A read taken at the newest erase or after it goes on from there. If erases of the table follow each other faster than a reader reads the table and its first page, its feed ends again each time.
A page that reads such an edit gives an `erased_address` in its place, which has the table and the receipt and no key (`names_series`).
An edit without a place can be of any place. So each unrestricted reader of the table is told of it, whatever part they follow, and the feed of a reader of labels ends there.
A removal with its key names its series beside an erase only while the history holds a sample that it removed.
A mark and the retained edits leave as the read floor rises, with an ordered `RaiseFloor` or without one (`InstantSeriesManifest::compact_below`).
The newest commit before the floor that edited a series becomes the floor of the series, and every edit and mark before it goes. That commit keeps its edits until a later one passes the floor.
So the edits of a sample that no erase reached also stay no longer than the history window and that one commit.
Every cut and cursor before it is retired already, because its time lies below the read floor. The feed also refuses a cursor below the floor of the series itself, and the firing gate names such a range as lost (`DbHead::series_line`).
The places that lost a sample go to the reactions in the fold of the erase itself (`LostSamples`) and are not stored.
A replacement's point retraction belongs to the older block and survives removal of the replacement.
The rewrite projects both the floor bitmap and each later bitmap through the surviving slots in order.
An interrupted writer can leave an older root, a claimed upload or an outstanding log frame.
Ordinary image and frame retirement still cover those copies.
The collector requires each retained head to be unchanged by the same closure projection before settling its images.
Replay opens the newly reflected issuer ranges against the predecessor once for both the census and the inline projection.
An index-only fold without the ledger cannot advance that mask over retained series.
The same control entry rewrites inherited samples even when the child accepts no application writes.

## Writer admission and recovery

`Work::batchable` and grant timing share `GuardedWrite::uses_erasure`.
Native Erase and ErasePlaced in either arm and typed Erase in ops or on_false exclude foreground bursts, pre-publication bursts, concurrent intake and fill.
A mixed request can have Write admission while still requiring serial resolution.
PutBound and binding references need admission checks but do not issue erases.
An exact retry must match the retained body, while a redacted key stays occupied and cannot supply an outcome.
A firing refusal commits no erase and an unselected arm creates no notice.

The committed fold supplies the exact owed position even after a stop before entry creation.
An empty listing at that cut looks identical to one with no erase.
The seated writer retries its fold on `ReclaimKeys` even with no unresolved ancestor.
A covering mark with a stale reader still requires refresh.
Sealed replay with a due reporter arms the entry before marking and repeats the invitation on a covered retry.
Fresh writes, writer recovery, local family resolution and sealed replay retire staged payload keys before ledger publication.
A recovered entry still requires the router invitation where applicable, the subtree publication fence, publication of its keys and a covering mark read before closing the fence.
Sealed replay additionally rechecks hot tenure.
A covered notice permits publication cleanup.
An adjacent record used to report timed inflight bounds cannot pay a different notice.
Fresh receipts follow ledger refresh and the acknowledgement bound, and answered or replayed erase receipts recheck the bound after finishing outstanding work.
An interrupted reply can leave the effect durable.
Due reporting can fail independently and needs later service.
Neither an invitation nor a receipt handle certifies physical disposal.

## Physical ownership across replacement

`EraseSwap::erase` joins each immutable header to the published name at its exact keyring ordinal before recording the intent.
A shared name cannot merge two seals.
When metadata lands first, `repair_link` compares the final visible page with the prior page at the metadata transition introducing the replacement.
It reuses the publisher's coordinates and waits for regional follow.
A foreign issuer, diverging chain or unavailable publisher leaves recovery outstanding.
For P visible pages with M mismatches, the fresh page walk costs at most 64P links and repair rereads at most 64 metadata records per mismatch, including each record's overlay.
Placement reads one name map per ring and one header per edit, retaining only the current map beyond the plan.

`Reclamation::retire_erases` brackets the archived source reviews with fresh historical family walks.
It retains the immutable winner and the selector when a new member lacks discharge.
A cleared member needs its own completed clear claim even if a restored sibling has the same coverage.
For D discharges the collector groups D entries and folds each source twice, retaining one source at a time.
Claim lookup may scan every pass per member.
A later registration after the last observation still requires writer-side fencing or independent custody.
The archive cannot be extended by a retry.

`ReplicaSettlement::for_erase` runs in no shipped build, because its gate is closed. It reopens the two registration namespaces around settlement and checks the freeze again.
For N registrations the two reads retain O(N) bodies plus their suffix bytes, with O(N log N) map operations and one settlement per distinct physical bucket.
Matching reads cannot detect two identical omissions or replace a working shipment fence.
Neither the ordinary recovery-medium line nor local Logkeeper cleanup authorizes disposal of an independent regional installation.

## A row whose units cannot be read

A cell of units that lists no units is damaged for good. `rtdb_value::unit_evidence` decides for a flush, an erase and a merge what follows: the file of the row is set aside by name, and everything beside it goes on. A read that gave no answer sets nothing aside and is made again.

- A flush stores the row as it is and tells the operator once, with table, file, column, page and id. The file's unit evidence rules out no unit, so every later erase and every hold counts it in.
- An erase by unit that searches the file rewrites everything else that it covers and stays open. `rtdb_erasure_units_unread_total` rises in the first pass that meets the row, long before the deadline. The later erases of the issuer have their turn.
- A merge refuses the file by name. The other files of the table merge on, and the file is tried again every hour. A removal that it owes stays owed and is told, and the database does not refuse writes for it, because no wait would end that.

An erase of the row by its id ends all of this. The rewrite that follows records evidence of its own rows, so the file can rule out units again. A process that plans anew reads the files that owe a removal before it judges a deadline that is close, up to 1 GiB in each pass, and sets those aside that no merge takes. A read that gives no answer sets nothing aside, and the file counts against the deadline.

A cell that no reader decodes, such as a period without an instant from an earlier build, is treated alike. The mask of the live rows asks only the header and the units of a row, so the cell stops no erase of another row. An erase of the row itself, by its id or by a unit, reads it without that cell, in the database that issues it and in each member. A bound whose group or amount the cell held stays charged for the row for good, since no amount and no group is guessed, and one incident for each erase names the table and the bound. A label that nobody can read counts as unknown, so only a writer without a scope may erase the row. Every other write that needs the row's stored image is refused, and only that write. A merge without an index copies the cell as it lies, under its own type alone, and one incident for each file and rewrite names the row and the column. Where another file gives the column another type, the merge is refused, and the file is rewritten alone, so an erase of its other rows still finishes. A merge that makes index entries refuses the file by name, with page, id and column, because a row without its entry would be missed by a search in silence. If the cell lies in another version of the row, outside the merge, the input that holds the row is set aside, and the refusal names the other file too.

`rtdb_value::row_fate` decides the same for every work over a whole table: a count of the census, a rebuild of a root, a fork, an index section. A row that an erase or the cut hides is passed over, whatever its cells hold. A row that is shown is never passed over: the work ends, and the log names file, page, id and column. An erase of the row by its id lets the work go on.

An erase always goes, whatever the cells of its row hold. It reads the row with such a cell left out, and concludes nothing from the gap. A label that cannot be read is told as an unknown one, so every scope hears of the erase, and only a writer without a scope may make it. A column that cannot be read signs no coordinate, so every lane hears of it.

A grouped constraint counts rows by a cell. If an erase takes a row whose group cannot be read, one of the counts is wrong and nobody knows which. The commit then writes a row for the constraint beside its counts, and from then on the constraint refuses each write that adds a row to one of its groups with `rtdb/group-count-unknown`. Erases, writes that only take rows away and writes that change no group go on. To end it, drop the constraint and declare it again, which counts the table anew.

## Failure during physical erasure

The hosted pass samples the masking mark before listing entry keys between equal retirement frontiers.
A ledger that lacks any entry through the mark refuses the pass, because the mark counts them.
A process without masking marks has nothing to purge, and it refuses a ledger that is not empty.
The pass initializes one ordered slot per position before opening the issuer.
An interrupted load leaves the deadline unread and a later error preserves the loaded deadline.
Audit, recovery, staging and disposal holds survive the final publish and share a single page per position.
On an ordered error, `resume_unread` reads each remaining header and offers existing swap closure or archive review.
Only a successful archive review finishes such a slot.
New patches wait for their ordered predecessor because later upload cleanliness relies on that audit order.
A returned error in one close pair does not skip another pair.
Confirmation starts only with all distinct receipts and visits every receipt.
A hung call or repeated crash before a slot supplies no bound.
The pass reports the original error and leaves durable work for a new enumeration.
The slots are transient and consume linear space.
A successful pass is separate from the durable receipt.

When a later eligible erase supplies a member disposal, its position joins the regional and log evidence read by family settlement.
Only actual rewrite passes add work.
The required `Swept.lost` bit keeps mixed work countable without turning a lost page into claim discharge.
An unresolved issuer needs its own settled disposal past witnessed expiry to end the pass. While relatives of it live, each pass still goes over them first (`erase_among_relatives`).
A missing erase entry cannot silently finish either member timer.
The issuer's exact retirement or settled disposal beyond its lease can end that work without writing a member fact.
A parent retains its disposing-child edge through missing lineage, absent preparation and loss of the reply until it reads that child's settled receipt.

Parent visits call `finish_disposal` for every listed child and retain pending markers across retries.
A child receipt permits unlinking, while physical discharge separately waits for its deadline.
For a segment, Logkeeper's conditional follow needs the original domain, database and segment.
A local tombstone can precede secondary repair.
RTDB reconciliation reobserves the pair, retires the recovery extent, samples the lease bound and settles the journal.
Only a covered extent past its lease advances frame destruction.
For a page ring, close and confirm instead preserve a generation floor and do not imply segment or database disposal.
