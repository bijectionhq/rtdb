# Transaction subsystem

The R77 place census seal uses the existing witnessed guard in Submit and Publish.
At the ordered predecessor the writer counts places whose first surviving put lies above the census cut.
Durable single-owner Submit and Publish and embedded Submit use the same premise admission and verdict in `rtdb_typed::place_census`.
Each supplies the occupancy count from its own admitted predecessor sections.
A nonzero count fails the assertion, while an additional version at a place already occupied at that cut leaves it true.
A changed erase state invalidates the witness because it could have removed a put made after the cut.
An R81 witness also binds the named hold's original enrollment and the individual page's passed key interval.
At publication the shared verdict checks for a first surviving put above the page cut only within that interval.
The deciding reader merges the first retained put for each place across its runs before testing for conflict.
At most 256 places in the interval occupied the page's cut, so the first 257 distinct places at the predecessor suffice to detect a newly occupied place.
The caller can take the existing reservation after a conflict on a passed range.

Spec: [transaction.allium](../../spec/transaction.allium) · Lean namespace: `RTDB.Transaction` · Crates: `rtdb-typed`, `rtdb-tx`, `rtdb-typed-memory`, `rtdb-session`, `rtdb-wire`, `rtdb-analytical-client`, `rtdb-client-api`, `rtdb-client`, `rtdb-adapter-api`, `rtdb-adapter-server`, `rtdb-flight-sql`, `rtdb-native-api`, `rtdb-pgwire`.

## Analytical client

`rtdb-analytical-client` exposes one exact-cut PrimaryRows request and the requirements for that page.
Its transport supplies the selected revision, authenticates the connection and verifies the final gRPC status before delivery.
The client and the adapter generate Data messages from the same schema with the same configuration.
Both check field membership before decoding and use the same cut, observation and footprint rules.
An admitted page carries Arrow bytes and a continuation or completion at that cut.
This is the authenticated reader contract and makes no claim to independent certificate verification.
An application that needs continuity across pages still checks its erasure basis and authority at delivery.

## Durable retry evidence

`System.Multi.DurableOutcome.recover_record` follows the direct Submit projection of `tx/proto/outcome.proto` through `transact/outcome.rs` and `transact/receipts.rs`.
The frame supplies applied evidence or a refusal cause to the transaction decoder.
Only applied evidence repeats the head, and the enclosing receipt supplies the recorded position for a refusal.
The row embeds that evidence and takes its anchor from the selected identity.
The model compares the scoped ledger key and namespace and checks both row event coordinates for direct answers.
An extension needs an installed boundary reader, then separate validation at the receipt position.
The aligned runtime rejects every present extension.

`retry_agrees` connects this projection to `Retained.compareBody` for one live comparison under pairwise agreement with the ordered fingerprint.
`substituted_fingerprint` explains why the authenticated producer binding remains necessary.
For aligned Submit, `checked_binding` derives the decoded fingerprint equality from the comparison and namespace gates in `adapter_resolve/replay.rs` (`check_typed_identity`).
`checked_recovery` carries it to the retained body.
A consistent replacement of both request and digest still requires independent authentication of the selected record.
The symbolic request and scoped key require faithful canonical opening and identity correspondence.
The model assumes leaf codecs, including fixed widths, validated refusal codes and details, frame digest and payload, ordered unit names and extension framing.
Database origin, replay selection, effects, erasure dependencies, disclosure, availability and byte integrity remain separate.
The registered recovery rule belongs to Bijection `llm-wiki/wiki/kernel/writes.md` and `llm-wiki/wiki/rulings.md` RG-215.

`System.Multi.OrderedOutcome.guarded` starts with a selected occurrence in `Record.Valid`.
The folded prefix supplies the last transaction for the read round, while the global predecessor counts intervening controls.
The judgment supplies the original result, ordered attachment names, admission sample and request used to produce the section.
For ordinary Submit, `Retained.submitFingerprint` takes the normalized Submit and lineage, then binds fence premises, custody stamp and client admission digest in that order.
The scoped key is checked separately.
The stamp used for comparison and the receipt units used for erasure are distinct.
`installed` derives directory admission from the same resumed turn and carries the decoded row through a possibly masking suffix.
The retained stamp survives even when the answer does not.
`no_second_section` excludes another same-slot record after any retained event suffix.

The native boundary starts with canonical round-trip validation in `family/request.rs` and typed encoding in `adapter/fingerprint.rs`.
A peer forwards the canonical request. The log keeps the recorded request, formed from it and its answer in `family/request/recorded.rs`.
`transact/adapter_resolve/judgment.rs` constructs the frame and receipt before staging finishes.
`transact/entry.rs` puts owner metadata, event admission and reaction retirements outside the payload from `transact/outcome.rs::encode_for_entry`.
The payload retains effects and receipt units, and its frame restores adapter evidence on decode.
`EntryBatch::read_with_trust_admission` rejoins owner sections before positioned replay and `adapter_resolve/replay.rs::check_record` checks the actual predecessor, identity and applicable lowered effects.
`transact/checked.rs::Checked` is the one door to that check, and a transaction state applies only a `Checked` record.
It reads the cut, the census floor and the folded state from one head.
In a promoted group that head is the one the frame before left, with its metadata and the placements it declared.
The rows of that head are those before the group, and no check reads a row.
The proof assumes faithful opening of those projections from one authenticated entry, including unit ordering, native normalization, the scoped key map and codec correspondence.
`first_member` shows why the receipt projection alone cannot establish the guarded arm even after checking the key and version.

For ordinary guarded writes, `plain_recovered` uses the receipt outcome directly, preserving the ordered failed guards on Otherwise and the normalized refusal pair.
This path takes the basis from the receipt without imposing the direct adapter event check.
`sample_erased` separates two admissible sample values for one projected decision, as in `distinct_native_admission_samples_can_encode_the_same_receipt_row`.
It makes no claim that the full guard evaluation is independent of the sample.

The frame header of a recorded typed decision signs a commitment to its outcome (`HeaderCommitment::Decision`).
The [commitment](../../rust/crates/typed/src/submit/decision.rs) covers the receipt key, the digest of the request and either the applied outcome or the class of the recorded refusal.
An applied outcome covers the chosen arm, batch digest, add results, row deadlines, erasure ids, fit denials, fences and write admission.
The cut and its time are header fields of their own.
The header outlives an erasure, so the commitment is salted with 32 random bytes that the writer draws per submission.
The salt lives only in the record's `DecisionBinding` section and the receipt row's `decision` column, and redacting the row removes it.
Replay recomputes the commitment from the opened record, and `agrees_with_header` refuses a header that differs from it, that lacks it or that carries one for another transaction.
Every Submit and Publish reply that states a commit carries its own frame under that frame's Exact seal, and the salt in `Applied.decision`.
There is no weaker form of that reply: a node without the proof answers a refusal whose effect is unsettled.
The caller supplies the rest of the opening: its receipt namespace, its retry key and the [digest of the request](../../rust/crates/adapter-api/src/evidence/request.rs) it sent.
That digest leaves out the fields a retry can change: the routing name, the writer epoch, the speculative generation, the queue turn, the lease, the expected epochs, the work report and the proof requirement.
A retry must repeat every other field, or its replayed reply does not verify.
The batch digest cannot stand in for it, since it covers the resolved frame and the caller cannot rebuild that from its request.
`rtdb_adapter_api::evidence::reply::ReplyVerifier::applied` rebuilds the outcome from the reply and checks the writer certificate, the seal, the frame, the cut and the commitment.
A stated part that differs from the recorded one, an added part and a missing part are all refused.
Each verified `Commitment` pairs its opening with the strongest checked evidence, including on recorded refusals and late erases.
`committed()` accepts either a certified writer's commit or votes from a keeper quorum.
`keeper_quorum()` requires the votes, which take precedence when both sources verify.
By default a signed replay without proof of commit returns `SignedOnly` and satisfies neither requirement.
Set `require_keeper_quorum` on a Submit or Publish request to require independent evidence for every recorded decision, including PublishPages.
Keep `DecisionRequest::submit` or `DecisionRequest::publish` from the exact request sent and supply it to `ReplyVerifier`.
The verifier rejects weaker evidence even if the request lost its flag in transit or the reply claims a replay.
An unavailable proof leaves the outcome unsettled.
Retry the same key to ask again, optionally with a different proof requirement.
A removed answer still returns `AnswerErased` and unrecorded outcomes still carry no proof.
A malformed proof fails verification regardless of the other evidence.
An erased answer keeps the same evidence on its optional signed frame, without tying it to a key.
A recorded refusal carries the same proof in `SubmitReply.refusal_evidence`, and `ReplyVerifier::refused` returns its signed class.
It settles only the send with that request digest as not applied.
The commitment does not cover the details of a recorded refusal beyond its class, so a caller trusts RTDB for those and for the refusal site.
A refusal whose evidence has retired with its cut is answered as one that may have applied, as an applied retry is.
A decision of an in-process caller has no wire request, so it signs no commitment.

RTDB writes no record for a refusal without a recorded cut, for `Validated` and for a raise of fences that already stand, so no signature can show them.
`ReplyVerifier::unrecorded` returns each as an `UnrecordedAnswer` named for what RTDB says, and refuses a reply that names or carries part of a record.
What a caller then trusts is one of these statements.
- `RtdbSaysNotApplied`: the writer compared the key's receipt, found none, and refused on its current state.
- `RtdbSaysNothingAppended`: this exchange sent no append of the request and none can follow.
- `RtdbSaysValidatedAt`: every guard held at the stated position and the request had nothing to write there.
- `RtdbSaysFencesStoodAt`: the fences the request raised already stood at the stated values at the stated position.

None of them closes the key.
A caller that needs evidence asks for a recorded decision.
A recorded refusal of the closing request shows that the earlier send was not applied, because a key has one decision.
A request that also writes a row is answered by an `Applied` with its proof in place of `Validated`.

## What the log holds of an append

These two statements are for a caller who builds on the log or on the change feed.
They differ, because the log keeps what was asked and the feed shows what changed.

**The log.** For each typed append that RTDB acknowledges as applied, the log of that database holds one record that decided its key for that principal and anchor.
The record keeps the operations of the applied arm, whole and in the submitted order, and names the arm.
For the primary arm it also keeps the adds of its condition, which write rows too.
Of the guards, the condition and the other arm it keeps only digests.
A retry in the same database adds no record while its key is known, and is refused once the key has expired.
This holds as long as no declared loss gave the position up.
A filtered fork is another database and can decide the key once itself.

- An append whose arm changes nothing is answered `Validated`. It has no record and leaves its key free, so a later request under the key is decided afresh. A `Publish` with such an arm does record its settlement.
- The alternative arm runs when its condition fails: a guard of the condition, a unique tuple, a scoped tuple or the fit of a bound. A failed guard of the request itself refuses the append and runs no arm.
- A refusal can have a record too. One for a full bound keeps the arm that had no room, and that arm never reads as applied. Such a record wrote none of the arm's operations. It can only move the ledger of a bound (Verus `write_licence`, `a_refusal_writes_no_operation`).
- A native or SQL write keeps a digest of its request, and its effects.
- RTDB drops the record with its segment, at some time after a checkpoint covers it. An erase of its content requires that drop. No client call returns the operations.
- The log also holds records that no append asked for, such as beacons, holds, parts of an erase, published roots and expiry sweeps. Their kind, their receipt namespace or their principal tells them apart.
- Beside the operations the record holds the row changes that they led to. An add is there with the whole resulting row. RTDB adds the ledger rows of bounds, unit bindings, copies for holds and ended expiries. Within a record nothing marks them. Replay asks that an operation names each other row change, or that the change lies in a table of RTDB's own.

`KeptOutcome.an_acknowledged_append_has_one_record` states this, and Verus `kept_arm` states the step that chooses the kept arm.
Neither says that each operation led to its row change. That is the judge's work, and no law states it.

**The change feed** of typed tables shows the row changes, not the operations.
Within its retained window and the scope of the reader, the events of a commit come in the order in which the writes were made.
Two writes to one row in one commit are two events, and an add shows the resulting row.
An operation that changed no row shows nothing, and neither does a deadline, a reaction or a fence.

- Rows that RTDB wrote on its own account appear under its own tables.
- An erase replaces the content of an earlier event with an erased event. A restore takes the undone interval out.
- An interest in the latest row alone leaves out the earlier events.
- The SQL and native feed differs: it reports each valid instant once, by the last write of the commit that covers it (`RTDB.Read.BatchOrder`).

The order rests on the event key, which starts with the ordinal of the write (`rtdb_format::event::change_event_key`). It is read and tested, and no law states it end to end.

## Ordered point decisions

The hosted and memory judges give the passive `AtCommit` one assigned time.
Its `slice` selects valid time and `live_row` discards expired rows before requiring the effective label.
Conditions read the opening once per key, while `Overlay` supplies ordered edits and local label declarations for mutations.
Governed fields and registered cells clear even absent addresses before lookup.
A missing field row refuses, whereas a missing counter starts at zero.
At the exact requested deadline a missing counter fails the condition, but a live counter with a later deadline retains it and may pass.
Only successful output images share extensions across cells.

`Transaction.ClaimPair` uses `Condition::Adds` with an empty alternative at one live point.
Each logical claim has a dedicated counter whose first increment reaches its ceiling.
Two requests can name different stock rows and still compete for that same counter.
The losing request leaves its stock unchanged, even though its own decrement fits.
The counter encoding requires a stable key per claim and no reset during the race.
It supplies no correspondence to secondary-index `RequireUnique` or to a registered procedure.
The signed range example projects only claim puts and holds payload and visibility fixed.

`relative_primary_iff` leaves the balance open, so every stock value of at least two works.
`submit_allocation_iff` fixes both put values and requires the declared guards at the ordered cut.
Subtract the two deltas from the proposed values to recover the required numeric openings.
Absence and a live zero agree for this arithmetic, though a separate absence guard can distinguish them.
At stock three, `shared_capacity_exchange` preserves both acquisitions and final rows while exchanging who sees balance two.
`sequence_iff` limits replacement by ordinary adds to successful acquisitions.
In `joint_retry` the same stock refill leaves identical rows, yet the empty original at four blocks the retry that can win at five after an unrecorded failure.
At floor fourteen only the latter answer remains live for that caller.
The comparison uses symbolic slots and complete operation lists, with admission and canonical request binding supplied externally.
This illustrates Bijection's request recovery rule (RG-215, `llm-wiki/wiki/kernel/writes.md`) without assigning a stock procedure to the notes route.

`guarded_exchange_iff` requires admission on both sides of the exchange for each guard list.
The row fold then agrees through any common replay suffix, but a reader whose basis splits the two turns can distinguish them.
In `crossed_claims` both requests win in the same order and the full row images agree, yet the first debit receives a different claim.
`System.Multi.Record.Valid.joint_opening` uses the actual anchored slot to recover one complete list and the final prefetch for all declared reads.
`Valid.arm_cut` counts an empty arm as one occurrence and an interruption before that original as zero.
This identifies any charge encoded in the selected operations with its original transaction and ordinal.
The mapping from logical reads to declared dependencies and the physical encoding of charges remain producer obligations.
In particular the R126 deciding-owner counter in `spec/transaction.allium` has its own metering address and cannot be inferred from a stock key or a receipt slot.

## Registered counter procedures

The passive registry retains a checked group and either bounds alone, a trusted metered adapter, or a finite transition table.
Its digest commits to the evaluator kind, entire artifact, ordered targets, signed deltas and limits.
The deployment owner authenticates the artifact and target and supplies the current writer epoch, database, principal and visibility.
`Registry::register_transition` fixes a single signed step on one bounded cell.
The installer supplies a nonempty opaque artifact identity and the decision at each signed predecessor in ascending order.
The registry charges one read and write, five fuel, the serialized plan, sixteen bytes of scratch, the length-prefixed identity and one byte per state before collecting answers.
The inclusive bounds cover at most 4096 states.
A missing answer or an enabled step leaving the interval aborts installation.
A bound call keeps its immutable plan even after registry loss.
A new bind requires registration and multiplier one, while a decoded request can only compare against an existing receipt.
The writer checks access before indexing the table by the live predecessor minus the lower bound.
A negative or unrepresentable offset and an offset beyond the table refuse the call.
A disabled point records the empty alternative even if both neighbors are enabled.
For example a step of two over the interval from minus three to one may be enabled only at minus three and minus one.
The condition opens a valid-time slice at the assigned instant and treats an absent, expired or null counter as zero.
Unreadable or erased inputs refuse before guest execution.
Fuel and byte limits charge each evaluation, excluding host row materialization, prefetch, retries, publication and physical storage.

The canonical request stores the digest and scaled adds without a callable adapter.
The positive amount is determined by any scaled nonzero registered delta and its plan.
An empty alternative needs a frame reason distinct from a reaction-only order.
Both become distinguishable on recovery from a malformed effect-free frame.
The writer and follower bind ordered condition results to their puts and retain read dependencies for redaction.
After restock, the same scoped key and body recover the denial while a different image conflicts within the comparison window.
Resolution requires the original durable record and its authenticated prefix.
Losing an answer, failing to read the slot or losing the registry never establishes a fresh turn.

## Scope and invariants

An indexed aggregate guard resolves each retained registry range under its original valid window and the reader scope before building the signed page ranges.
Both hosts union those places with explicit destinations and apply the original section cursor to the resulting ranges.
An empty resolved set contributes no ranges.
A count fragment compares cardinality and continuation, while a contributor read also depends on the admitted occurrences.
For staged text and shared fusion, the same admitted corpus inputs govern erasure custody and clock expiry even when the result filter excludes their rows.

SQL syntax admission refuses `GRANT` and `REVOKE` with `Unsupported` before binding or ordering any statement in the batch.
The query layer refuses `pg_user` and `pg_roles` until it can project the caller's admitted catalog.
`pg_auth_members` has a fixed empty descriptor and needs no system database or stored membership snapshot.
Scoped sessions refuse `SET AWAIT_TOKEN` and the progress forms of `SHOW` before loading a catalog or reading a raw basis.
Their own transaction floor stays private and only unrestricted sessions can import or export a progress floor.
The SQL metrics relations return database-labelled timers, gauges and counters only for the session's database.

A client can bind an erasure dependency stamp to an ordered decision.
The canonical request and retry fingerprint commit to the stamp.
The owner transaction writes a `CustodyEdep` section alongside its row effects, and replay checks it against the request and the effects.
The application batch has a field for dated unit mint evidence, for the gated retirement of `spec/erasure.allium`.
No writer fills it and no decision reads it yet.
Opening a batch that carries it checks it as follows.
Sealing and authenticated opening compare the receipt basis with the frame's database and aligned version.
The frame's R127 `system_time` binds the mint stamp, and reopening preserves the recorded expiry.

`rtdb-tx` and `rtdb-typed-memory` supply their respective predecessors to the shared typed commit judge in `rtdb-typed`.
On whole typed replay, `adapter_resolve::check_record` lowers the frame's writes at the applied cut in the same order as `Candidate::execute_adapter`.
Writer and whole replay use the same `typed_storage` and `dropped_storage` transitions and compare ordered declarations.
Widening preserves an existing table TTL and dropping resets it before a fresh declaration.
Writer and replay share `candidate::put_intervals`, which clips the live interval at expiry and deletes the remaining interval.
A put entirely beyond expiry emits only a delete.
A table TTL only ends the valid time of a row.
No sweep and no compaction removes the version afterwards: a merge drops a version when a newer one replaced it before the history floor, and not when its valid time ended.
Reads at the present valid time no longer return the row, and reads at an earlier valid time still do.
The bytes go with a delete that covers that valid time or a drop of the table, once the history floor has passed it, or with an erase.
The expiry of a typed row (`_expires`) is another thing: its sweep commits a removal.
Replay consumes application and index puts, closure markers and deletions in order with their exact intervals, keys, cells and written basis or carried units.
Replay follows placement changes in lowering order from the predecessor snapshot.
A Home or id-based deletion must address the logical key.
For another placement column, replay derives the physical row id from lineage keys and the lowered locality or expiring put cells before accepting `DeletePlaced`.
An exact erase consumes its version marks, routed iid and visible-end flag in order.
A remaining declaration, placement, put, delete or erase invalidates the record even when its key already appeared.
A sweep may skip stale nominations, but a row deletion requires exactly the corresponding group of expiry ends.
The one writer applies every record whole, so replay has no partial form.
This comparison checks the judge's output against the record without rerunning the judge on prior rows.
`rtdb_typed::fence::FenceRegister` is a passive fold value keyed by namespace, ledger lineage and slot.
It shares unchanged ledgers with retained heads, joins durable values and receipt floors, and compacts entries covered by half-open seals.
The tenure claim judge uses the ordered predecessor and requires open-time enrollment, current-incarnation confirmation and exact equality with the claimed nonzero value.
The ordered request binds fence claims and the expected incarnation in its retry fingerprint.
Staged part bytes bind their fence claims, which Publish joins into the common premises of its single decision.
`rtdb.fold.FenceEdits` carries home's ordered edit to the durable fold and gates subsequent grants until the other owners have it.
The edit installs issuer authority and the fence mutation in the same version.
A fence-only no-op answers with the recorded states from the committed head.
An uncommitted raise cannot supply its answer or `raised_at`.
The native adapter binds fence premises in Submit and staged admission, and exposes each point raise's committed value and last-change version in `Applied.fences`.
A fence-only no-op carries the committed cut and fence values without allocating a log position or providing a frame seal.
The embedded database is a Passive Object that owns its current state, receipts, retained history, fork and restore state and family erase ledger.
Its submit methods complete on the caller's task and use the caller's supplied time.

The passive `FamilyTurn` wraps a host's locked state.
Its immutable view incurs no publication, while acquiring a mutable view records the strongest of stationary, decision and directory edits.
Stationary edits include answer handles and clock observations even if the database position is unchanged.
The enclosing installation holds its lock through publication and must fence the entire directory on uncertain publication.
The result, including a lost reply, is opaque to this decision.
A standalone `LocalFamily::observe` uses a detached linked snapshot because reader APIs can retain answer handles internally.
To keep those handles, use `LocalFamily::transaction`, whose explicit error discards a detached candidate.
`FamilyState` provides typed membership, restore, submission and collection operations.
A host taking ownership of a recovered directory uses `into_parts` to install its projections once.

`Families::transact` binds a request to one database, retry identity, principal, clock and observed predecessor.
The retry branch compares precisely that body and the fresh branch consumes a single authority.
`FamilyIssuer` remains a trusted installation hook for the member's policy checks, clock folding, journal and evidence projection under the same lock.
A host cannot reconstruct the issued `LocalSubmission` from its public fields or substitute another body, stamp or policy after preparation.
Installation consumes that submission and rechecks its timed predecessor.
The hook must keep the original member installed and preserve the correspondence between its domain request and the native body it lowered.
A timed cut alone does not authenticate a replacement member with the same identity and head.

Each retained cut carries one 32-byte name of the log it descends from (`Ancestry`), derived under the token key from the name before it, the position, its time and what took the position.
A `DecidedSubmit` holds the name it was decided on, and `install_decided` refuses a record that names another log before it applies any of it.
The owner of a journal holds the order from the decision to the install. A record whose position something else took installs nowhere: the owner removes its bytes and decides again under the same key.
The record has no field names, so the shell `embedded-reservation` holds the digest of its types beside its form name and fails when they change under one name.
The embedded submission module reads a retained receipt under the family erase lock and calls the same SubmitJudge::compare_receipt as the hosted retry adapter.
The passive judge compares all 32 ordered bytes of the requested fingerprint against the retained body, stopping at the first difference.
Native receipt lookup uses the same comparison directly.
Publish supplies the retained publication intent instead, so an inline body with no intent conflicts even when its fingerprint equals the requested intent.
The Verus boundary starts at these operands and the recorded value.
Slot selection, retention, decoding, canonical request construction, digest collision resistance and durable ordering remain separate obligations.

For request recovery (RG-215, `llm-wiki/wiki/kernel/writes.md`), `ReceiptReplay.FirstPacket.packet_stored` starts with a separate claim and an ordinary two-member WAL ticket.
Each member opens into its logical frame and its own typed outcome fields under one authentication boundary.
In `tx/src/transact/entry.rs`, `encode_tx_entry` writes owner sections alongside `TxBatch`, and `EntryBatch::read_with_trust_admission` checks the reassembled metadata and qualifiers.
For an uncovered application record, `replay.rs` calls `apply_prefetched`, and `transact/state.rs` stages the row from `StoredReceipt::of` only on the owning route.
The example models direct adapter Submit with no extension or publication intent.
Its comparison function represents `adapter/fingerprint.rs` ordered submission premises, including the admission tag.
Ordinary native writes have a separate comparison and outcome encoding.
The example assumes the same-member opening, local route and ordered producer binding, independently of the typed decoder checks.
It projects the symbolic directory to stored comparison evidence without recovering canonical bytes from a fingerprint.

A matching comparison returns the borrowed `Recorded` in memory or the decoded `Receipt` in TX, including its original cut and selected results.
Only the winner is copied for delivery.
Only a vacant slot proceeds to reservation admission, family reflection and fresh predecessor validation.
The exclusive embedded turn keeps that vacancy stable and binds its predecessor view to the same principal and ticket.
Live procedure calls still require registry binding and routing authority.
A canonical retry already carrying the bound operation can recover a retained answer without invoking the guest or executing a field delta again.
The embedded read module captures the closed units and grouped carries under one family ledger lock.

`rtdb-session` owns connection state, transaction begin/buffer/commit/rollback, access mode (`read_only` | `read_write`), read basis, and prepared-statement caching.
A prepared SQL operation carries the parser's erasure classification with its source through the session buffer.
Staging and submission check current authority independently, so a simple pgwire insert avoids two extra parses.
Coalescing appends arguments only to identical SQL, and any unclassified operation requires inspecting the batch in order.
Resolution still binds against the writer-confirmed catalog and seals the claim at that cut.
A session's transaction is one `rtdb_session::session::TxnState` value (`Idle | Reading | Writing | Failed`), swapped whole: a failed transaction is its own phase holding no reads or writes and knows whether its client was told (`FailedBy`), there is no closed phase (`Session::close(self)` consumes the session; pgwire's `ProtocolSession::close(self)` consumes its frontend, and Flight's `ConnectionResource` and ffi's `SessionHandle` hold `Option<Session>`, taken on close), and only a writing transaction carries a client retry key, fixed before its first statement.
Its commit reaches the writer under that typed `RetryIdentity` (or, without one, a `Session` bounded identity minted for the commit call), whose lifetime class and optional horizon are enforced by `rtdb_value::retry_identity::RetryIdentity`, through one call-local `rtdb_session::txn::Submitting` loop that resubmits after retryable non-deciding replies or in-doubt sends within `min(statement deadline, the key's horizon)`.
`Submitting::send` arms doubt before polling and restores the previous standing only when the writer returns a reply to classify.
A dropped pending future leaves that doubt with the surviving caller.
The session cannot observe the exact enqueue point inside the writer.
The first poll can stop in claim verification, queue reservation or prefetch.
Only `send_boxed_work` transfers ownership.
For a fresh decision `admit` or `admit_prepared` reserves unpublished room and `Sequencer::grant` assigns the aligned version and time from the batch floor and predecessor.
The original decision records its admission sample separately from its assigned time.
`Prepared::acknowledge` checks packet coverage and settlement before `LoggedGroup::confirm` binds the FIFO interval.
`publish_staged_with_evidence` checks the sending writer allocation and settlement again across apply.
`applied_receipt` matches the original database, key and mapped position, and `Answer::acknowledged` requires that position inside the released group, before scope projection.
The ordered predecessor and staged transaction carry namespace and intent, which a receipt key alone cannot reconstruct.
Serial transactions, family resolutions and router decisions use the same test across the receipts of their single append.
Only one original may match.
A joined retry reads its own anchored slot.
An adapter lookup that fails in the prefetched comparison, memory admission or durable read retains prior-use uncertainty.
A successful comparison may still return an unrecorded refusal, which supplies no original stamp.
A missing receipt, failed disclosure or failure to construct the session result preserves the reason with prior use unknown.
Group acknowledgement, successful projection, delivery to the waiter and client observation are separate events.
`WriterHandle::order` can distinguish a closed queue from loss of the reply sender after ownership passes to the actor.
A closed receiver leaves the actor free to publish.
A recovering seat or fenced receipt refresh cannot turn its last local prefix into a current negative answer.
After replacement, compare the original principal, anchor, key and fingerprint at the installed cut before attributing an answer.
A replay carries the original basis and time even for a recorded refusal.
`Applied.replayed` tells an applied replay from the reply of the turn that committed it; it is an unsigned hint, which may choose whether a caller compares a watermark and never whether it accepts the commit.
A fresh append after an unanswered send dates only that new order.
An unrecorded conflict answers only its own send.
After a lost send, only a matching receipt or a definite key conflict resolved at the original anchor settles the operation.
A new process that repeats a durable key has no memory of a lost send, so an unrecorded refusal does not settle the operation for it either.
It settles the key with a closing request, a different body under the same key whose window ends before any recorded time.
The receipt comparison runs first and the window is judged before every fence, guard and mutation, so a vacant key records the late refusal and an occupied key returns `KeyConflict`.
An undecided end keeps `MAY_HAVE_APPLIED` through `CompletionUnknown` or the original diagnostic with `prior_use_unknown`, which pgwire reports as `40003`.
Native `Transact` and `TxStatus` (`rtdb.v1.RetryKey`), Data `Submit` and `PublicationTarget` (`rtdb.data.v1.RetryKey`), and portable session `ClientKey` (`horizon_micros`, `key_nonce`) carry the lifetime class explicitly on the wire and decode into `RetryIdentity` before routing or ordering.
Native and session keys always carry a horizon. A native key without one is refused as incorrect.
Before a native or session key reaches a register, the ledger or the log, `ClientKey` replaces its nonce by a digest under the same horizon, with a tag for the kind of submission.
The digest is plain and does not protect against guessing. It keeps clear text out of names, listings and logs until the horizon.
In canonical ledger bytes, `RetryIdentity::Perpetual` uses a leading `0x00` tag followed by 16 to 63 non-zero payload bytes (17 to 64 bytes total), while `RetryIdentity::Bounded` uses `(horizon_be | 0x80)` followed by 16 to 56 non-zero nonce bytes (24 to 64 bytes total).
Untagged bytes with a leading byte in `0x01..=0x7F`, negative horizons, all-zero payloads or nonces, and out-of-range lengths are refused with `INVALID_RETRY_IDENTITY` instead of silently reading as perpetual.
A bounded identity is refused `KeyExpired`, with prior use unknown, once the folded keeper-witnessed lower bound reaches its horizon, before its receipt row is read.
Compaction of `rtdb$receipts` then drops expired bounded rows (`CompactionJob::retry_floor`), while perpetual rows stay.
A perpetual key is therefore decided at most once for good, but its answer to an adapter retry lapses after the configured retention, at most 24 hours or the history window (`adapter_receipt_retention`), and from then on the retry is refused `KeyExpired`.
That refusal does not say whether the original was applied (`RTDB.Core.KeyHorizon.an_expired_key_hides_its_decision`).
Derived digest identities pass through `RetryIdentity::perpetual_digest` or `RetryIdentity::derived`, which preserves lifetime class and horizon without mutating or masking digest bits.
The loop returns the erase-invalidated decision and physical-removal throttle to the caller for re-planning or backoff, and returns a staging hold for retry through receipt status.
A session's settings are one `rtdb_session::settings::SessionSettings` value held by `SessionState` and replaced whole (charged to the node's memory budget before the old value is released) by every `SET`, `RESET`, `DISCARD ALL` and `rtdb.session.v1.Settings` message: typed database, time zone, search path, default access mode, `statement_timeout` (defaulted by the node's `statementTimeout`), pinned clock and application name, and opaque user GUCs; no name is reserved.
The open transaction holds the one value it began with (`Scope::before` in `session/state.rs`), and `SessionState::abandon` puts it back at every end but a commit that is known to have applied.
`SessionState::commit_tx` puts it back before it sends, so a commit whose future is dropped keeps no setting.
A pgwire session keeps the value it last told its client (`ToldSettings`) and tells the difference before ReadyForQuery.
The commit's statement deadline is `SessionSettings::statement_timeout`, carried to the writer call in `CommitKey`.
There it bounds how long an undecided commit is sent again.
In pgwire it also ends the statement: `SessionState::begin_statement` starts a `StatementTime`, which cancels the token `SessionState::work` when it runs out and waits for the statement to end by itself.
Flight SQL and native calls take the node's `statementTimeout` in `rtdb_grpc::deadline`, where `rtdb_value::ending::first_limit` picks the shorter of it and `grpc-timeout`.
`rtdb_value::ending::ended` says what a statement is told that was stopped.
`rtdb-value::claim::ClaimReads` accumulates the transaction's bounded read footprint across its base and staged overlays.
`SessionState` retains a funded `ReadFloor` keyed by database identity and advances it with the identity and position carried by the acknowledged submission.
`SessionState::image` carries the floor, settings and SQL PREPARE definitions in `SessionImage`, and restore takes the per-database maximum even for databases the node does not currently hold.
Each SQL PREPARE records its source, binding search path and timezone, and the receiving session can bind its logical plan on first use.
SQL EXECUTE resolves names in those definitions, while pgwire owns its named Parse registrations and projects result descriptors for the protocol.
SQL and Flight transaction inspection project the effective floor through the node's current attachments to produce the await token.
`PlacedWrite::capture` projects the session floor by the upgraded attachment's identity for preparation and execution.
`query_admission_in_placement` uses the unique partition's durable `ReadCut::require_floor` on both paths, including when a transaction has no token-issuing held read.
A control at 1025 can leave the data time at 1024 unchanged.
A floor of 1025 separates the two cuts even if an overlay already uses transaction key 1025.
The batch keeps its original claim basis and all recorded read dependencies.
A changed restore marker still invalidates staged extension, and a compacted erase through 1025 still blocks delivery from a held head at 1024.
No private key certifies progress, absence of conflict or erasure coverage.
The node's one `rtdb_session::host::SessionHost` holds the pool's `SessionStateKeyring`: the host stages its key through `rtdb_unit_store::crypt::session_state::SessionStateKeys` (a `pool_keys::PoolKeys` purpose beside the due-signing keys, wrapped under the domain KMS key in both key buckets), so every node of a pool seals and opens portable session state under the same key.
pgwire, Flight SQL (`ServerDriver::*(…, sessions: SessionHost, …)`, tickets sealed under the host's keyring) and native (`NativeService::new(sessions, …)`) are all built over that one `SessionHost`.
The C ABI uses the shared session ports for SQL classification, control execution, prepared updates, and document writes.
It preserves the one-bound-row rule for queries and `SET`, accepts argument batches for DML, and uses the ABI transaction actions for begin, commit and rollback.
`rtdb-tx` evaluates `HistoryWindow` (`not_before`, `before`) against assigned keeper-witnessed time (refusing `Outside(Early | Late)` terminally and returning retryable `NotYet` when `witnessed_lo < not_before`), checks generic `Guard::{Unchanged, Absent}` against `read`'s `QueryClaim` at the order point, and records keyed retry receipts under `(namespace, retry_key)`.
A deadline is judged on the assigned time, and nothing bounds how long after the assigned time a batch becomes final.
Where the append witnesses its own time, it carries the assigned time less the clock error as its keeper ceiling, so no keeper whose clock keeps its bounds takes the batch after its assigned time.
Where a time round comes first, nothing compares the age of that round with the append, so a writer that stands still in between can append much later.
On both paths a batch that one keeper took before its writer died can be completed by the recovery of a later successor, however late that is.
The answer states the assigned time alone, so a caller sees the lag only against its own clock.
Every surface (Native Transact and TxStatus, SQL commit, Data adapter submit) decides keys in the principal's receipt namespace, a function of its stable actor alone, so grant, label and credential changes of one actor keep its key space; the current reader scope governs only what a found receipt discloses.
Native Transact and SQL commit decide in one ledger slot shape, `(key, receipt namespace, anchor)`: SQL sends its kind-tagged `SubmissionKey::ledger_key` with the namespace as the slot's, at `Home`.
The ledger decides once for each slot, so on its own it lets one key commit under two anchors.
`ControlKeyBirths::bind` closes that in a cell, and `require_home` closes it on a node outside one.
Only a client names an anchor (`TransactRequest.anchor`), and no client in this repository does.
A retry repeats the body, the key, the anchor and the protocol; `spec/transaction.allium` lists which retries are safe.
Both bind a client key to the named database's current birth in Control before admission through the one `rtdb_session::key_births::KeyBirths` port the host hands the session `Node` (`ControlKeyBirths`); a key bound to another birth of the name is settled from the original slot (`settle_origin`): its receipt, `RetryBirthRebound` on a complete miss (MAY_HAVE_APPLIED while that birth can still take a write), `RetryHistoryLost` when the birth ended in a declared loss and its successor inherited no receipt, or indeterminate with prior use unknown.
While no Control replica answers, only a receipt that the named database decided itself for the same request answers a client key, and nothing is decided ([control outage](control-outage-proposal.md)).
The binding also records the anchor: a request that names another one is refused `RetryAnotherPlace`, and a node outside a cell, which has no bindings, takes no anchor.
The effective reader scope determines the projected receipt position on fresh decisions, exact retries and status, so a PublicOnly writer's raw label grant cannot advance that position.
SQL claim validation compares recorded write and erase versions with the claim's exact cut, including writes and erases at the same system time.
It compares valid-time boundaries with the read and decision times.
Every outcome is a typed per-family refusal or `Anomaly` carrying `rtdb-error-bin` and explicitly stating `NOT_APPLIED` or `MAY_HAVE_APPLIED`.
After the writer returns a native Transact receipt, Session reports a failed attachment check as `MAY_HAVE_APPLIED` with its typed reason.
An exact retry under the original key can then recover the stored disposition under current authority.
Existing count-range and grouped-count capacity conditions evaluate over the ordered candidate's overlay.
A failed condition returns `CapacityExceeded` with definite non-application and no automatic retry.
Both checks share one refusal, which carries no constraint name, key, bound or observed count.
The ordered candidate checks authority over all affected constraint domains before reporting capacity.
Range conditions over a governed table require whole-table clearance.
A grouped condition can prove a narrower domain through equality on the governed label.
A caller lacking clearance receives `ConstraintAboveWriter`.
The SQL resolver carries each update row's original IID into its mutation batch, then deletes that IID over the put's valid interval when the new locality gives the row a different IID.
The mutation columns stay in their original order when the resolver projects off the `RETURNING` columns, so response aliases cannot change the IID used for the move.
`rtdb-adapter-server` serves `rtdb.data.v1` and `rtdb.cell.v1` through its internal `protocol` module.
`rtdb-adapter-api` publishes both message families.
`rtdb.data.v1` serves typed tables (`rtdb_tx::typed`): declared columns over the system columns `_id`, `_place` and `_units`, native valid time, and an optional `_expires`.
Submit and publication ingress admit exact put attachments in `Put.generation_units` and refuse the retired `Put.generation_unit` field before Protobuf decoding discards it.

**Structural epochs at ordered Submit**

`DecodedSubmit::decode` carries the expectation outside the retry fingerprint through `submit_decided` and every ordered attempt.
`stage_batch` joins an in-flight key and `retry_transaction` compares the retained row before authorizing a fresh order.
`require_fresh_premises` compares the serving pipeline's last staged metadata, or its durable metadata when the suffix is empty.
A second epoch-bearing member cannot share a parallel wave's initial predecessor.
`MemoryDatabase::submit_ordered_with_epochs` checks the open family and the requested coordinates before admitting a ticket.
A failed check leaves the transaction slot unrecorded, subject to independent pin fences and key expiry.
A staged change may cause a conservative refusal even if its append later fails.
Only durable settlement supplies a replayable decision.
`RTDB.Read.EpochView.commit_predecessor` specializes `Retained.judge` for checked coordinates at that predecessor.
The correspondence assumes authenticated lookup and correct epoch production, including absent support for erasure on descendants.

A typed table is an ordinary table keyed by `_id`; its definition is a row of `sys._tables`, and a replacing definition drops the table to a new generation.
`rtdb_typed::judge::SubmitJudge` judges a typed submission at one ordered predecessor: predicate guards, puts with commit terms, deletes, bounded adds that refuse or clamp, and erases by unit.
`typed.arm-observations` adds `Mutation.observe` to the primary operations or `Alternative.on_false`, including in staged parts.
The shared judge first checks the common guards and determines the arm, then requires that arm's observations at the same predecessor and assigned time.
A conflict or missing evidence in a selected observation refuses the attempt.
The condition's reads remain dependencies even when the condition chooses the false arm.
The hosted resolver adds only the selected observations to the ordered read rounds, including predicate, witnessed and recorded-answer dependencies.
The selected dependency set is available as `Submit::decision_guards` for footprint construction.
A conflict in an observation points to the exact failed guard for hosted reservation redemption.
Embedded reservation overlap includes the common guards, the condition's guards and the selected arm's observations when an observation conflicts.
The guard index numbers the existing common and condition guards first, followed by the primary observations and then the false-arm observations.

A declared total bound clears no reader scopes: its retired `cleared_reader_scopes` and `cleared_reader_scope_column` fields are reserved.
Submit, Stage and Publish carry no reader-scope token: the retired `assert-reader-scope` right and token field are refused, and a decision's read scope is request-local, outside its canonical request and retry fingerprint.
A decision without bound write authority receives least bound clearance.
An uncleared debit that exceeds the bound commits using escrow debt and discloses no fit bit.
The database accounts live and reserved unpublished bytes under one memory budget U.
Escrow rows govern declared totals.
A cleared debit can settle against one owner's live escrow block without an application guard on the Total.
The fast path checks the selected arm's peak prefix and applies its net debit to the block without reading clearance evidence or the parent row.
An uncovered peak still uses the bound's common-cut headroom for first-crossing judgement.
A total can declare `IndexDef.Total.Bound.max = 0`, which gives its groups zero reclaimable headroom.
A positive spend then fails fit, a nonpositive spend fits, and a cleared refusal records zero headroom at the first positive prefix.
The judge uses the ordinary clearance, escrow and arm selection rules at zero, including if a redefine lowered the maximum to zero.
`Alternative.fits_bound` selects the primary arm only when every named bound group fits at the ordered cut.
Each target names the table, index and exact scope tuple.
Because the arm reveals fit, admission checks every target's clearance from committed definitions and the Total index before evaluating guards or reading balances.
An uncleared target causes the unrecorded `ConstraintAboveWriter` refusal at the condition site.
The primary arm preserves each tested declaration and table generation.
The judge collects all target verdicts at the normal ordering cut before choosing an arm.
If any target denies, the writer discards all proposed primary effects and judges the alternative from the same predecessor.
The receipt commits with the alternative's effects and lists its failed targets in request order, including for an effect-free denial arm.
Admission and the primary plan index the requested keys with the same function, which refuses a repeated key.
A crossed key outside that index refuses the decision as unavailable evidence.
Once all its crossings are known, the judge marks their positions and copies the corresponding submitted groups in one pass.
A repeated crossing of the same target still contributes one group, and an empty or out-of-range list cannot produce the alternative's receipt.
Replay walks the submitted groups once, consuming the next denial at its first equal group.
This requires no key serialization or auxiliary set.
Equality compares the table, index and ordered typed scope, distinguishing signed zeros and identifying all NaNs.
A bound key stores that scope as a count followed by each value's type and length-delimited bytes.
It has no encoding for a value of a type that a total cannot group by, so a request naming one is not admitted.
When all targets fit, an untargeted group's denial is an ordinary capacity refusal of the primary arm.
The principal's row authority continues to govern reads and guards, independently of the token.
The Stage part digest authenticates its admitted token, and Publish evaluates with the token only when it matches every staged part.
Embedded typed append takes explicit admitted decision visibility, which has least bound clearance until given an admitted token.
The typed receipt fingerprint binds the effective token, and a Publish retry also binds the assertion against its exact manifest.
A cleared total-bound denial has its own ordered receipt and ledger entry.
R95 allows that record to close the bound's leases and reclaim their unspent headroom at the ordered predecessor.
The same reclaim is retained when a failed fit selects an alternative, whose application writes are evaluated at that predecessor.
After the reclaim, the parent alone can deny further charges.
The parent stores nonzero negative balances by owner in `credits`, replacing the reserved `asked` column.
The typed judge uses the same canonical ordered owner encoding as `blocks`.
The physical grant equation remains `sum(spent + headroom) + free = max + debt`.
An account that holds nothing is deleted (`BoundRow::emptied`, Verus `a_deleted_account_answers_as_an_absent_one`).
A live lease keeps it, unless the commit is a page of the sweep or erases.
The judge ends its own ledger rows over all valid time, so the horizon rewrite can drop their older versions.
A record of an older build ends them from its commit on, and it replays as it was written.
For admission the signed row sum is `sum(spent) - sum(credits)`.
A credit of three at a zero maximum admits a later charge of three only in that group.
Deleting the credit after the charge increases exposure and requires authority to owe the resulting debt.
Headroom is never a credit, so reclaim or lease expiry cannot spend or discard it.
The writer reads a parent and, in lending mode, each listed block at the deciding cut.
It reads every stored version of such a row, because a table without valid time shows its newest version alone.
Computed and not measured: at about 1.3 KB for each version, one row reaches the 256 MiB limit for unpublished bytes after about 200,000 moves (256 MiB / 1.3 KB = 206,000), and the next charge of that scope answers `Overloaded`.
Ledger rows that contradict each other answer `StoredContradiction`, which names the table.
On the wire it is `UnrecordableDecision` with the effect NOT_APPLIED, and the writer reports an incident (`transact::checked::stored_contradiction`).
Only the scope that reads those rows is refused, and the database stays open.
A bound limits the quantity of the stored rows at every valid instant, past ones included.
The scheduler supplies a witnessed cutoff and fresh entropy to `LocalDatabase::sweep_expired`.
The native expiry index selects a single page and `Submit::sweep` rechecks its versions at execution.
An installed page returns its decision and the next pending expiry, so the caller can yield before scheduling another turn.
The standalone and hosted writers share `maintenance_key` and the sweep principal.
Installation adapters supply a frame projection and collection policy through the same local publication path.

A row is stored until a write, a retraction, an erase or the expiry sweep removes it, so a row past its expiry stays charged until the sweep.
A table without valid time has one quantity for all instants, held in `sys.bounds` and `sys.bound_blocks`.
A bound over a `Period` table is held in `sys.bound_times` alone.
Its timeline is the net change of the quantity at each instant where it moves.
A slice of quantity `q` over `[from, to)` raises it by `q` at `from` and lowers it by `q` at `to`.
A `Period` row without `valid_from` starts at its commit time, and one without `valid_to`, or ending at the greatest instant, never lowers it.
`typed::bound::timeline` keeps the changes in a radix tree over time, first by the high four bits of the instant and then by six bits at a time.
The sign bit is flipped so that keys sort as instants do, down to the least one.
A range of at most 64 change points is one leaf, a fuller one an inner node, and a chain of single children is skipped.
The shape therefore depends only on the quantity, whatever order wrote it.
An inner node lists each child's point count, net change and highest prefix, so the greatest quantity over a range reads only the paths to its two ends.
A path has at most 11 nodes, a group of at most 64 change points is one row, a split writes at most 66 rows, and a merge reads and deletes at most 64 leaves.
Nodes not read yet are asked for one level at a time across all the paths of a decision, so a deep tree adds read rounds.
Every charge of a group is judged by `Home`.
A node's key is the group's identity and a time prefix, and names no owner.
Dividing a group by period later would keep an assignment of prefixes to owners beside the tree and move no stored node.
Each write to a `Period` table removes the quantity of every stored slice over the part it cuts and adds its own.
The operation nets both, so the remainders before and after an overwritten part change nothing.
Each operation is judged on what the earlier ones in the submission left.
A refusing operation is refused if its net change is a rise at some instant where the quantity would pass the maximum.
Its reported headroom is the least the maximum leaves at such an instant.
An owed debit, a lowered maximum and a decrease are never refused, whatever the quantity.
Settlement writes the nodes that the same operations moved.
No check compares a timeline with the rows that it charges: neither the reclaim, nor a seeding page, nor an operator order does it.
A build that read a deleted node as present could store a root with amounts of rows that are gone, and such a root stays wrong.
It shows where a cleared writer is refused although its scope has room: the headroom that `CapacityExceeded` gives is below the maximum less the greatest sum of the scope's stored rows over the refused interval.
Defining the bound anew repairs it: a `Define` without the bound ends the generation, and `PrepareIndex` begins another that counts the stored rows afresh.
A family erase settles the erased slices through the same function, each over its whole visible interval.
A bound's generation is the log position of the define that began it, retained as `Defined.bounds` and in `Lineage.Evolves.bounds`.
Every ledger key contains the generation, so a bound declared again reads nothing an earlier declaration left.
A definition that ends a bound writes one `sys.bound_ends` row naming the generation, whatever the number of groups, and reads and deletes no ledger row.
The writer reclaims an ended generation's rows in pages (`writer/src/pipeline/bound_reclaim.rs`, `Mutation::ReclaimBounds`, transaction.allium `ReclaimEndedBound`).
A page reads at most 63 keys and runs only while nothing else is ready for the writer.
The judge deletes a nominated row only while the end of its generation is stored, and the end row goes with the last page.
The walk is in memory, so an opened writer reads `sys.bound_ends` once from the start.
An embedded database keeps the rows of ended generations.
A bound begins on an existing table through `PrepareIndex` (transaction.allium `SeedBound`).
The stage begins the generation, retained as `StagedIndex.seed`, and writes one `sys.bound_seeds` row that has counted no row.
The writer counts the stored rows in storage key order, 256 keys a page (`writer/src/pipeline/bound_seed.rs`, `Mutation::SeedBound`), and each page's commit moves the seed row past the rows it charged.
A page that fits no record or no memory is halved. A seed whose next row alone does not fit is passed for a minute and told as an incident, so it holds up no other seed, and its bound stays unready.
A write to a row at or below the seed's key charges the ledger in its own commit, so the ledger always equals the quantity of the rows up to that key.
The judge applies a page only at the decision it was read at, so no row enters or leaves the page's range between the read and the charge.
A seeded bound refuses nothing.
`Define` declares it under the seeded generation once the seed row is whole, and is refused `IndexBuilding` before that.
A stage that ends without the define ends the generation, and reclamation deletes its rows, the seed row included.
A busy writer runs one page every 20 ms ahead of fresh writes, and an idle one runs them back to back.
Seeding pauses under flush pressure.
An embedded database runs no walk, so there the define stays refused.
A total that keeps erased rows cannot begin a bound on an existing table, because the erased rows are no longer stored.
In `typed::judge::bounds`, the passive arm plan opens each bounded address of a table without valid time once per table generation and retains its opening and current stored row at that instant.
Only a covering put, covering delete or matching erase moves this point.
An expired row remains charged until removal, and the declaration determines whether an erase retains its contribution.
A delete leaves a known absence so a subsequent edit cannot use the original opening again.
Two versions held at that instant contradict the predecessor and refuse the decision.
Each operation contributes the signed difference by group to the ordered crossing check.
That difference is its net change of the group's rows at the instant, plus what its erases leave in totals that keep erased rows.
An operation that leaves a group unchanged adds no step to it.
An operation that would net one group under two maxima is refused as invalid.
A growing group is judged under the maximum of the declaration the operation wrote under, and refuses past it only if the operation declared a refusing debit.
The judge pairs each operation with its write start before any skip, using one reference and one offset per mutation until judgment.
Adjacent starts delimit the writes, with the last slice ending before expiry and bound maintenance.
Successful condition adds occupy one initial write each.
A zero change retains its ordinal and still opens the touched ledger, including all listed blocks in lending mode.
At five units, zero then six then a credit of one refuses at ordinal one, while moving the credit before the six settles five.
The application balance is signed, distinct from a caller's gross publication cost and the physical writes of an ordered refusal.
At limit ten, replacing eleven by four refuses at the first put while replacing nine by four fits from zero.
Settlement charges each surviving group the net change of the history its crossings were judged on, and persists no additional index.
An erase followed by a put at one key therefore charges the new row beside the erased row a kept total still counts.
A group settles under the maximum the batch leaves it, and a group whose declaration ended settles nothing.
Every row's charge settles in the block at `Home`.
For a fixed schema and placement, the address and group maps take logarithmic lookup time per effect plus one opening scan per touched address.
The plan retains one row image per address and the running signed change and extrema per group, including zero.
For each positive refusable change, subtract the cumulative change from that operation’s maximum.
Only a strictly lower opening ceiling can become a new first crossing, as in `Compose.Physical.escrow_first_record`.
Binary search finds the first ceiling below the opening in logarithmic time after both extrema fit.
The opening adds the spent amount of every block the parent lists, or an exact parent's own account, and subtracts its credits.
A block that contradicts its parent refuses the decision even while other listed blocks are unread.
A named fit group needs no attribution list.
Other groups retain every positive site and ordinal for the receipt, even after a crossing.
Both lists can grow linearly in positive changes, while a run of refunds adds no entries.
Declaration changes can scan the active maps, and reclaim can still visit every listed owner.
The ledger retains one credit per negative owner and one block per outstanding grant.
Failure before append discards the proposed movements together with the application writes.
After durable order the original receipt and recorded ledger writes survive a lost reply.
An interrupted append without a known durable cut needs journal evidence before deciding the outcome.
`escrow_ordered_balance` relates the supplied grouping of physical edits to the signed prefix at each operation boundary.
`escrow_first_signed` preserves the first submitted ordinal under strict ceiling compression.
The storage frame alone does not identify the submitted grouping or its debit dispositions.
`Compose.Physical.escrowRows` uses the deciding batch time and the intake fold over the preceding physical slots.
The intake machine indexes stored cells by the sixteen IID bytes, then enumerates in key order for group totals.
`escrowBefore` reads that index directly and `escrowBalance` bounds the decoded signed sum.
A displaced frame makes the projection unavailable.
Only the journal can distinguish an authenticated hole from an omitted frame presented as a hole.
The projection needs the complete prefix from birth and returns unavailable for a scoped erase without the declaration's retention policy.
The installation supplies the independent group declarations and typed cell interpretation.
Accepted charges withdraw the exact amount, and credits repay parent debt before increasing free capacity.
A credit that leaves more than one eighth of the maximum free with no debt reopens lending.
Cleared `CapacityExceeded.exact_bound` reports that the refused bound has no leased headroom: its parent is in exact mode, or it has no account.
`SubmitReply.refusal_site` identifies the selected arm.
`CapacityExceeded.contributing_mutation_indices` names the zero-based operations in that arm that contribute to the refused net debit.
`CapacityExceeded.contributing_condition_add_indices` addresses a successful condition's add group separately.
The judge includes a positive operation even if a later overwrite or refund cancels it.
`CapacityExceeded.first_crossing` records the first mutation whose cumulative signed effect on the refused group exceeds the available headroom at judgement, and includes that headroom.
The prefix follows the selected arm's submitted order after any successful condition's adds, including temporary spends and later refunds.
A cleared group's prefix crossing refuses the arm even when the final net debit fits or the group disappears from the final overlay.
The judge orders a group's effects by their submitted ordinal and chooses the earliest crossing across groups, breaking ties in bound-key order.
An identity-free capacity refusal omits both index lists, the fit bit, the crossing and the bound's identity.
An exact denied Publish retry reads its receipt before the staging directory, and Abandon can still release the denied manifest's parts.
The single-owner data API issues `Answer.recorded_answer` for a complete row, count or group answer whose bounded recipe can be sealed.
`Guard.answer` redeems that seal under the same database, retained cut, restore incarnation and effective read scope.
The writer checks the signed footprint first, then evaluates only observations the matcher marks as possibly changed at the ordered predecessor and assigned time.
Totals can also issue a recorded answer for explicit places, ordinary families or an indexed place set.
Replay applies the same signed contribution over the selected valid window and uses the same overflow policy and admitted carries at the predecessor.
For an indexed place set the current cleared members select both the data rows and the payload-free carries, including places that have carries alone.
For a total with an implicit clock, expiry is evaluated at the assigned time.
An explicit fixed frame retains the clock named by the query.
A moving frame keeps the recorded offset between its expiry clock and valid instant and advances both through the assigned time.
Indexed place-set observations also seal the signed membership dependency.
Each signed membership interval has its own matcher, even when intervals share a registry and member.
The owner collects a registry table's changed row histories once across its selected places and contributes the signed changes to the complete commit.
When either dependency may have changed, the ordered evaluator resolves every recorded interval at its registry place under the reader's scope and re-answers over the distinct resulting member places.
The predecessor supplies system time for the registry snapshot, while membership retains the observation's valid-time selection.
Replay derives destinations from the declared member column used by the signed dependency.
An observation of a staged row, count or group answer seals the overlay with the query.
Ordering applies that overlay at the assigned time, so both a retracted key and the committed timeline beneath a replacement stay hidden.
An admitted staged addition can expire between reading and ordering even when the footprint has seen no committed write.
When an ordinary place or family read has no signed footprint or that footprint exceeds the seal bound even after widening, the writer checks the selected places' and families' change and expiry evidence.
An indexed place-set observation preserves its signed membership dependency through footprint widening.
The ordered and live judges derive the single part from the predecessor through `witness_part_at`.
After context validation each part keeps the earlier router or corpus epoch change.
For each router table separately, `HeadState::may_have_written_since` checks the last live write, installed flush cut and presence of overlay rows.
`LiveIndex::apply` and `apply_group` advance table writes, and `head::absorbed` requires each table flushed through the cut before `LiveIndex::leave` removes those marks.
The rows of a table leave with its own file record (`LiveIndex::leave_table`), so between two records of a group no row is live and in a file.
Batch times leave at the same decision only through the batch-time table's own flushed position, so a group without that table keeps them live.
An interrupted flush therefore leaves the live evidence or an installed covering flush.
A later flush can include unrelated work, so a candidate still needs scoped decoding.
A calibration changes the probe budget without a lifecycle write, while activation can change routing without a new model.
`changed_router_places` needs the affected table and place, whereas `witness_part_at` also tests projection, generation and position.
The feed admission check stays outside serving, so a quiet window needs no storage admission.
The exclusion concerns witness reads only, since write-side index derivation can need the complete current routers.
`Core.ChangePosting.Summary.router_window` relates each judged prefix under physical write coverage.
An empty page still depends on the gaps searched, a limited page on its passed ordering range and ties, and a join on both inputs including negative probes.
For example, inserting the same right key can complete one inner join while leaving another equally empty probe untouched.
The selected corpus can change on an unrelated document and the live clock can expire a hit without a commit.
Both judges consume only the earliest router or epoch position, so the minimum across parts bounds the merge of signed commits and kept counts strictly before that position.
A later change cannot move an earlier conflict, and a tie cannot change its stamp.
An empty range still needs both signs, including the removal of an old match whose replacement no longer qualifies.
Only the prefix boundary is common to the judges.
Live summaries can cancel changes that fail an ordered guard, and a changed incarnation or reader scope prevents reuse before matching.
The admission vocabulary in `catalog/placed.rs` includes inherited placement trails, and `tx/src/replay.rs` refuses their records.
The retired split and merge orders in `cell/src/lifecycle/desk.rs` leave no producer for a historical cell partition.
Consequently the writer refuses placed evidence before the unchanged shortcut, even for one responding owner or zero selected places.
A local assertion and the same assertion with a silent remote retraction give identical replies and different totals.
Neither a row census nor a list of responding owners can justify coverage.
`AnswerReplays::request` retains one immutable judge head and clock for all flagged answers in this decision.
`read_pending` has no head argument and opens both ranked and aggregate sections from that pin.
The cache rejects a changed catalog, applied frontier, lineage mask or clock.
A read failure leaves no comparison for that key.
The decision must acquire evidence again after interruption.
`Guard.witnessed` redeems the sealed empty hash interval as a dependency from its answering cut forward.
The shared ordered witness matcher tests its exact index range through the predecessor, including matching writes since removed by another commit.
For spatial reads on tables without custom valid time, a guard replays the scored page at the assigned instant using the original logical cursor position.
The comparison includes scores, projected rows and any logical resume position.
Exact vector observations on the same table shape replay the flat cosine scorer and record its scored candidate count.
An ordered row section guard compares the projected rows and the scan continuation after applying the original range and work bound.
Its witness includes the tail of a truncated scan because a continuation also observes that the scan has work left.
For a sealed guard, it checks the observed cut and reader scope and reuses the authenticated dependency against candidate writes.
The serving reservation boundary maps a lapsed turn to the existing terminal `Expired` refusal without a mutation index.
An ordering owner with reservations disabled returns a definite `ReservationDisabled` refusal through Data and the shared anomaly codec.
Hosted Submit, Stage and Publish carry `standing`, one opaque token set per writer clause.
Stage binds its admitted standing into the durable part digest and unary and paged Publish order under the publication's own standing.
An empty standing denotes a public writer and still reaches the deciding book.
It carries the ordering owner's ticket in `SubmitRequest.reservation_ticket`, identifying the database, sequence and lapse of this attempt.
The ordered writer keeps both controls outside the canonical submit bytes and uses the authenticated principal when admitting the turn.
An unrecorded hosted `AssertFailed` can include the deciding guard's footprint in `AssertFailed.reservation_conflict` once its predecessor is visible in the same incarnation.
The adapter seals the footprint to the original principal, effective read scope, database and attempt, and reuses an authenticated signed dependency for a witness or an answer guard.
The serving token decoder admits that evidence only under the same authority and at a retained predecessor in the current incarnation.
It identifies the redemption by the authenticated attempt and predecessor, independent of how many times the same conflict is sealed.
The home journal has a single redemption event for a conflict identity and the turn it grants.
The placement fold keeps the original sequence, lapse and lease charge in the checkpoint after a live turn ends.
A duplicate redemption record cannot add a second turn or resurrect the first turn.
An overlapping candidate defers to the first earlier live requirement for which every clause contains all tokens of some standing set.
A Public requirement matches every standing, including the empty standing.
The ordering authority evaluates the bounded descriptors at the FIFO decision using opaque token equality.
Each descriptor accepts at most 128 sets, at most 256 tokens per set, and exactly 32 bytes per token.
Admission checks the raw bounds and nonempty sets before sorting and deduplicating tokens and clauses.
A missing requirement form, empty clause list, malformed token or over-limit descriptor yields `InvalidReservationDescriptor`.
The admission caps bound comparison work per book slot, with residual processing time dependent on actual descriptor sizes and token comparisons.
The canonical requirement is stored in each grant and checkpoint, and its domain-separated SHA-256 digest supplies the holder stock class after replay.
The hard cutover requires a checkpoint beyond legacy grant records with no live legacy turns.
A legacy grant encountered in a retained replay tail is refused because its class digest cannot recover a requirement.
A hosted `SubmitRequest.reserve_on_conflict` supplies the explicit Public or Clauses requirement and deadline the writer uses if a common guard conflicts.
The returned `AssertFailed` carries both the opaque deciding evidence and the issued `ReservationGrant`.
`PublishRequest.reserve_on_conflict` also requests this grant, using the failed common guard of the exact assembled publication.
Unary and paged Publish use the same path to seal the guard and redeem it as Submit.
The next attempt supplies its ticket in `SubmitRequest.reservation_ticket`.
The grant reports count and lease microseconds under that ticket so repeated delivery can be charged once.
A dominating writer may wait up to the number of reservations queued on its footprint times the attempt lease.
It compares projected row values and continuation keys, counts or finished groups, independently of physical row origin and transport seals.
Expiry is one rule, `rtdb_typed::model::Row::live_at` (live strictly before `_expires`), applied by every read at its cut time and by the judge at the batch's commit time: the judge reads the predecessor's stored rows only through its `AtCommit` view, so an expired row, swept or not, is absent to `Absent` guards, add bases, `Condition::Adds` and the batch's overlay, and an `Unchanged` guard conflicts at the head with a matching row live at its basis that has expired since (`TableChanges::expiring`).
A SQL write keeps the rule through its claim: `ClaimEvidence::live_at` is the time its statements judged lifetimes at and `ClaimEvidence::valid_at` the current valid time they read, and `claim_unchanged` fails the claim at the commit time when a claimed row's lifetime or valid time begins or ends between that instant and the commit.
Both are the transaction's time for a write.
A boundary between the claim's cut and that time was already read, so it fails no claim: a retry on a quiet database keeps the old cut but takes a new time.
A tracked query (`QueryRequest.track`) judges the two at different instants: lifetimes at its cut, and the current valid time at its node's clock, or at the time it was asked to read as of.
Its claim therefore leaves `live_at` empty and carries the clock in `valid_at`, and the claim of a label-scoped query does the same.
One instant for both would be wrong: with the clock, a row that expired between the cut and the clock was shown and its expiry is missed, and with the cut, a node clock ahead of the commit shows a row early and nothing notices.
A tracked query that still shows a row expired since its cut gets a claim that fails, until a later commit moves the cut.
The session then resolves the statements again, or refuses the commit with a serialization failure where its client already read inside the transaction.
`BoundedAdd.expires` is absolute (`rtdb.data.v1.BoundedAdd.expires_at_micros`) and admitted only in a table with a lifetime: a row the add creates takes it, and a live row keeps the later of its own and the add's, so an expiry only rises.
`BoundedAdd.units_on_create` supplies the erasure units of a counter created from zero, subject to ordinary unit closure, while an update preserves the live row's units.
A bound unit is never a creation unit. `BoundedAdd.bindings` orders it as a bound put does, and a live counter must already carry it. A conditional add binds nothing.
To mint a protected counter with its unit's lifetime, supply its units and absolute expiry in the same add.
A group of conditional adds judges each bound at the same predecessor and composes deltas to distinct columns of the same row.
The members that create one row must agree on its erasure units.
The receipt attributes the condition's committed deltas to `Applied.condition_adds` by group index, and the selected arm's deltas to `Applied.adds` by mutation index.
A false condition contributes no deltas to that receipt.
Retained receipts replay the recorded results at the original cut.
Both prepare and replay call `StoredReceipt::row` with the erasure units alone.
The stored namespace determines the row address alongside its key and anchor.
A decision that appends takes a `Vacant`, the value of a lookup of its own view that found nothing (`receipts/vacant.rs`).
`prepare` refuses a record that writes its receipt into another slot than the one looked up.
The persisted body and addressed cells are separately readable, so `find_receipt_at` still checks their agreement and the original basis against the selected history.
A write cancelled before ordering and a rolled-back refusal can leave the same application value and no reply.
Only the former leaves the slot vacant before expiry.
For a bounded ticket the witnessed horizon then makes either history expired even without a row.
For a perpetual adapter ticket a later recorded time can keep an otherwise identical refusal live across the earlier deadline.
An unarmable deadline never lapses.
After `refresh_receipts`, `read_until` starts the receipt inquiry with an empty set at the selected durable cut.
The witnessed floor can settle bounded expiry immediately.
`find_receipt_at` then refuses a read set fetched at another cut as `READ_SET_CUT`, which makes the row unusable and is not evidence of lag.
Otherwise `Reads::held` requests the anchored point, and only a successful fetch inserts its key even when no visible row exists.
Preparation uses the acknowledged floor and the ordering task checks its own durable head again.
A fence, failed open or missing suffix gives no current absence evidence.
At declared loss, the last retained occurrence is inclusive and no newer requested occurrence can be settled from it.
`RecoveredImage.ordered_row` locates the first decision and masks its body exactly for a subsequent covering erase or restore.
The compact directory preserves future retry and release observations through `Directory.joint`.
An erased body cannot establish release, and a generation floor cannot replace outstanding closure evidence.
The ordered suffix still carries every occurrence of an application mutation, including identical bytes under distinct keys.
`RecoveredImage.admission_minimal` covers the ordered slot guard only.
`permits_iff_miss` recovers it from a readable caught-up retry, while `retained_distinctions` separates comparison input, dependency membership and time for full answers.
Unit ordering is immaterial and the writer stores a set.
A live recorded refusal and a success at the same position return different decisions, while moving the refusal by one position changes even its redacted answer.
A matching terminal publication intent replays and a different intent conflicts.
The proof's symbolic request represents commitment equality and its slot is the map index.
It does not establish injectivity of production fingerprints or authenticate an issuer.
Receipts recorded before the condition-result field was introduced retain their original contents.
A refusal from the add condition or selected mutation arm identifies its list in `SubmitReply.refusal_site`, with the existing typed reason and index.
A refusal to read a protected row discloses no condition or branch.
`Mutation.require_unique` is an ordered condition of its arm over one place and the complete tuple of a declared ordered index.
The judge clears the tuple's domain before reading the signed index prefix at the ordered predecessor.
The count and the coverage proof share the signed predecessor.
A split place's unique condition reaches every owner of its cells even when all mutations target one cell.
After a writer takeover the current map and replayed owner sections establish the same prerequisite at the new ordered predecessor.
It subtracts the old holders changed by the batch and adds the live matching rows of the final overlay, including puts and removals after the condition in that arm.
As a mutation, a duplicate returns `Refusal.duplicate` with the submitted table and index and no tuple values, holder identities or row effects.
`Alternative.require_unique` instead selects its arm using the proposed primary overlay and the same cleared signed-holder count.
`Alternative.require_unique_all` uses that same overlay and instant for each tuple in a nonempty list.
A duplicate can select the false arm only after all listed tuples have admissible evidence and clearance.
A duplicate discards the proposed primary overlay and commits the alternative's effects, including a registration receipt if the caller supplied one.
The judge takes observation support and metadata obligations from the final outcome, since uniqueness or fit can replace the initial candidate.
An enrollment in the discarded arm cannot force an append, while a selected enrollment needs a position even with no row changes.
For direct Submit an ordinary empty arm validates at the predecessor and can select differently on resubmission.
A registered denial, a fit denial or a selected zero-delta result requires a receipt.
Publish separately records its settlement even when the judge validates an empty arm.
A condition refusal uses the condition site, and effects, bounds and receipt attribution use the selected arm.
Publish admits one uniqueness condition, which can list several tuples, across its manifest and tail.
An index stage selected by a condition records its arm with the stage and returns that attribution on retry.
The writer removes expired rows with an ordered sweep page (`rtdb_typed::submit::Mutation::SweepExpired`, transaction.allium `SweepExpiredRows`), admitted only under its system principal and alone in its submission.
The single owner's row-deadline reservation binds automatic deadline arms and committed sweep retirements to the same keeper append as their transaction.
For each typed row write it takes the change in deadlines from the asserted valid-time slices used by index derivation.
A replacement of the last slice carrying a deadline retires that deadline in the replacement append.
An event total can declare `on_expire: Fold` to preserve its contribution through expiry.
The grouped carry register shares the event settlement ledger with count-only folds.
It checks the admitted projection and logical place and evaluates expiry at the original ending cut.
Whole-row unit membership covers every application column, so the admitted fold is an ungrouped count over explicitly selected places or families.
Folded event tables have expiry without custom valid-time slices and may use their structural place for visibility.
The signed section keeps the count until the first ordered removal, when replay applies a payload-free count under the same section generation and logical place, using the R28 carry register.
An ordered expiry sweep, replacement, typed erase or family erase resolution that ends the expired version applies that transition in the same cut.
Predicate proofs use each ledger erase's version on the receiving history.
Where a pending ancestor mask could affect the selected rows, the predicate cannot be certified against the earlier basis.
Deadline rebuilds use the whole-row mask's source time and order tied arms on the receiving history.
An ancestor's exact mask matches a source version only on the common prefix.
The ordered writer authenticates each row iid, version and deadline against the predecessor and seals the exact event set in the transaction.
Each owner's partial settles those events through the R44 per-event ledger, including when a place spans multiple owners.
A family resolution tests the deadline of the current event it names at its assigned time, then records the carry with the version erase.
The resolver seeks candidate versions by unit digest and rechecks the digest on each admitted row before lowering the version erase and any expiry carry.
An inherited mask can carry the identity of a source version ended by either a whole-row mark or an exact-version erasure.
The expiry settlement checks that the original ancestor erasure reached the source deadline and folds the contribution once in the cell owner's existing carry register.
An embedded member seeks the mask's digests in its unit index and derives the transfer from the source version visible at the original ancestor erase time.
The source's deadline at that time selects either the expiry fold or live `keeps_erased`.
Embedded reads and ordered comparisons reflect the contribution alongside the family mask at each held cut.
Before purging the row and its derived entries, the member materializes each retained cut's carries.
An already transferred event keeps its existing admission and adds nothing on reflection or purge.
The page names at most 64 entries from the `expires` index, and the judge reads their rows' stored versions at the predecessor.
The sweep ends an entry only where no version it leaves visible expires at that instant, so a seek of the index still finds each visible version with an expiry.
If the assigned commit time precedes any entry's expiry, the whole page waits without a write.
The judge deletes a row when every visible version has expired at the commit time, so a re-extended row survives.
This uses the normal row delete, change entry and row-deadline release, with a tombstone spanning all valid time.
The sweep ends each nominated entry of a removed row or whose expiry no visible version carries.
An entry still carried by a version of a kept row remains available to guards.
A row of an indexed table changes only through `RowBatch::change` (`rtdb_typed::seek::posting`), which adds the row's change entry in the same step, so no code path can write one without the other.
The commit judge's puts, deletes and erases go through it, and so does a fork's resolution of its family's erase.
The hosted guard follows those entries through the committed change seek to the full history of each distinct storage key.
Fast rebinding derives the postings from the frame and consumes them once each in staged rows and effects before patching their positions.
Duplicate addresses leave the fast path.
A malformed change key, mismatched stored address or unreadable membership range supplies no negative evidence.
Internal bound rows have no postings and reject predicate guards.
The embedded predecessor walks every retained slot after the basis, including controls, and refuses a gap.
This replaces a second position list per table with a linear walk of the suffix for each distinct predicate and basis.
Temporal overwrites retain the old slice and up to two surviving images because filters can read either endpoint.
Hosted `place_changes_after` hands every stored version of the row to the judgment, oldest first, including ordinals within a commit.
A missing position at or beyond the basis time needs a recorded written basis or the guard refuses its basis as retired.
An earlier clock alone can exclude an event.
A known later position at the same clock is still a change.
A row that the change index names and whose events show no change retires the guard's basis, unless only versions from before the table's current generation were passed over (`judge::row_history::changed_slices`).
So a guard whose basis predates an erase may be refused after compaction removed the erased history.
An erase in flight beside a ledgered one of the same row refuses the same way.
Such a refusal is permanent for that basis, so it is `BasisRetired` and names the predecessor judged, which is newer than the guard's basis (`judge_step::newer_basis`).
A guard at the named basis is not refused for history before it, and the caller reads again there or later.
The named basis is the only one that is always safe, because a caller cannot see when a row it selects was last erased.
A basis is also safe when it is inside the readable window, not below the raised floor, not before the last erase or redaction of a selected row and not before the last erase whose ledger entry is retired.
A basis below the raised floor is refused for every guard, because compaction may have dropped the versions a change left behind.
`EvidenceUnavailable` means that the evidence could not be gathered, and only then may the same request be sent again.
Evidence that was read and contradicts itself is `StoredContradiction`, where a retry does not help.
The comparison keeps the disjoint visible slices in order and visits, for each edit, those that end after the edit starts.
A table without valid time takes the same path: its row holds at every instant, so each edit meets the whole slice.
Each version reaches the judgment as one value, with its bounds, its expiry, every erase that names it and its position (`judge::row_history::Stored`).
`changed_slices` takes the versions of the basis first and then the edits in the order of their positions, and any other order retires the basis.
A mask that no erase of the ledger explains retires it too.
Its decision is [`moved`](../../rust/crates/index/src/derive/moves.rs): every slice shown at only one of the basis and the head is among its images, with its exact bounds (Verus `change_images`).
A basis slice contributes its first removal, while each put and new edge contributes its creation.
A later removal of an already recorded slice adds no new visibility obligation or earlier match for this read (`Core.ChangePosting.Summary.first_iff`).
An insert at 4 and delete at 5 leave the same empty answer as no write, but a read at 3 conflicts at 4 and a read at 4 needs the removal at 5.
The summary belongs only to that predecessor judgment and cannot replace retained history, erasure evidence or the change feed.
Each edit adds at most two outer edges and one put, and each indexed slice leaves the map at most once.
For n retained events and m later edits per key, basis coverage and replay take O(n log(n+1)) ordered work and O(n) transient slots including O(n) images, plus payload bytes, decoding, mask lookups and separate expiry and registry reads.
Overlapping predicates still pay per distinct basis and selection.
The Lean list relation records local reuse witnesses and compares every prefix without modeling tree cost or proving storage completeness.
Mandatory postings follow indexed puts, deletes and erases through `RowBatch` and whole-record replay independently of the seek.
An empty range cannot detect storage that silently lost a posting.
`RTDB.Query.Phantom.unchanged_absence` uses the put images in a complete change history for one admitted place at a fixed valid point.
It reads the retained capture at the held position and the prefetched predecessor, with the assigned clock for expiry.
Any newly visible equality match needs a later put in that window when scope, mask, key interpretation and expiry per id stay fixed.
The history must still represent the held read, and the rank must select the complete key after residual comparison.
This implication does not discharge schema, clearance, redaction, expiry, registry or basis checks in `typed::judge::guard_conflict`.
`predicate_histories` separates replay, selected changes and whole-domain advancement.
At a fixed predecessor, combining required guard lists preserves acceptance.
The first immediate failure in request order wins, otherwise `fold_guards` minimizes the competing position and then the original ordinal.
Conditional guards and selected observations have their own evaluation order.
An `Unchanged` guard ignores a before-image already expired at its basis.
A guest's delete of an expired row remains a no-op.
Replay applies the recorded effects and verifies the frame's delete scope.
Compaction's horizon rewrite reclaims the versions the sweep supersedes once their history passes the safe horizon.
A put or add whose resulting row is already expired at the commit refuses `Expired` (`rtdb.data.v1.Refusal.Expired`, `ConflictKind::Expired`, `ERROR_KIND_CONFLICT_EXPIRED`), and inside `Condition::Adds` the same case is false; `Submit.within` bounds a late write to its window.
A row-deadline set or move arms only a row present at the commit, in the batch's own overlay at its commit time: a row the batch puts or adds to counts, and one never put, one the batch removes (in either order) or one expired then refuses the batch `RowAbsent` (`rtdb.data.v1.Refusal.RowAbsent`, `ConflictKind::RowAbsent`, `ERROR_KIND_CONFLICT_ROW_ABSENT`).
`typed.row-deadline-commit-time` adds `RowDeadlineEdit.set_at_commit_time_plus_micros` and `RowDeadlineEdit.move_at_commit` to Data Submit and publication parts.
The offset stays in the canonical request until the shared `SubmitJudge` materializes the selected mutations at the ordered append time or cross-owner grant.
The judge uses the same saturating addition as a row's `CommitTerm` and refuses a resolved instant below zero.
A move still guards the named event, and each owner settles the absolute arming in the receipt for the rows it holds.
Replay validates the absolute arming against the recorded commit time, so a retry returns the original arming and event id.
`typed.row-deadline-minimum` adds `RowDeadlineEdit.set_minimum` to Data Submit and publication parts.
It carries one absolute instant and one signed commit-time offset to the shared judge.
After the append or grant fixes the time, the judge uses the same saturating addition and arms the smaller instant.
The absolute arm wins a tie, and a negative minimum refuses the edit.
The receipt records the winning arm in `RowDeadlineEdited.minimum_arm` and the selected instant in `armed.at_micros`.
Each owner settles that recorded instant and replay checks both the arm and instant against the ordered decision.
`Mutation.retract` names one logical row and a half-open valid-time interval with literal or commit-relative bounds.
The judge resolves the bounds at ordering and intersects them with the row's authorized live slices at the ordered predecessor, overlaid with earlier writes of the selected arm.
The resulting tombstones preserve gaps, expired slices, surviving portions with their original data and units, and history at cuts preceding the retract.
A tombstone covering the commit instant cancels the ordered predecessor's armed deadlines and records those before-images in the normal cancellation receipt.
A selected arm with no writes or recorded operation results validates at the predecessor.
For a Program-generation guard, submit an `Unchanged` guard on the exact catalog row by table, place and `_id`, with valid time `All` and the cut at which the Program generation was pinned.
A change to that catalog record uses the ordinary assertion conflict and its guard ordinal.
`rtdb_tx::publication` encodes an immutable typed part with no independent time or receipt key.
Its joint decision uses one history window, one retry key and one typed submission.
All common guards, selected effects and unit closure are judged over the union of the parts and the publication's terminal operations.
Condition members in separate parts form one conditional group and share its resulting branch.
Repeated add cells within that group fail its structural admission.
The transaction fold derives row removals from the record's row effects and table declarations, including ordinary deletes and fork-family resolutions.
The deadline table records row and table clear markers before the batch's own deadline edits, so a replay or restore folds the same removals.
The typed submit frame records a cancellation for each prior slot at the first selected mutation that removed its row, and `rtdb.data.v1.Applied.cancelled_deadlines` carries the list on the original receipt and retries.
Ordinary and internal transaction receipts carry the cancelled slots of their committed effects in row and purpose order.
The ordered writer reads the slots named by its deadline seeks after a restore and uses the head's event identity when that slot is bound to the same folded arming.
On a fork it also omits a durable arming already ended at the head by an ancestor mask.
The restored census excludes rows absent at the cap from deadline rewind, and the slot root excludes armings ended by a permanent mask.
The native transaction response exposes this list in `rtdb.v1.Receipt.cancelled_deadlines`.
One submit is one batch and one log append, bounded by `rtdb_typed::submit::SUBMIT_BATCH`, published as `Capabilities.append_envelope`.
At most 8192 guards and 8192 mutations count toward the append, including both arms and every condition member.
The request's encoding plus the key and value bytes of every named typed row can cost up to 8 MiB.
The hosted and the embedded database admit the same batch, each measured in its own encoding, and each decides it as one native decision.
The caller sends it as one request of the `Submit` stream. The message limit of 64 MiB is above the batch limit, which `rtdb_adapter_server::protocol` checks at compile time, so nothing above HTTP/2 divides a batch.
`SUBMIT_ENVELOPE` is the smaller limit of what is never divided: 2048 guards, 2048 mutations and 4 MiB for one staged part, for the erases of one batch and for a batch with `expect_epochs`.
The server charges a call 32 times the bytes of its request, so a batch at the limit needs about 256 MiB of the node's execution memory, which is 512 MiB by default. A node without that room refuses the call for its memory.
One mutation, sealed guard or non-predicate condition member with its row can cost up to 2 MiB.
With `typed.byte-budgeted-selectors`, ordinary and conditional predicate guards draw from the whole append envelope.
An exact-destination `PlaceSetUnion` in an `Absent` or `Unchanged` predicate is lowered to its distinct literal places and residual before any guard seek.
With `typed.place-set-indexed-guard`, an indexed guard resolves registry membership under its own reader scope and erase mask.
`Absent` opens membership at the ordered predecessor and tests the residual over its admitted data destinations at the assigned commit time.
`Unchanged` opens membership at `since` and judges the signed registry intervals together with the ordinary row predicate at those destinations.
An empty membership selection supplies no data seek.
Each put pays for the row it names through `Row::charged_bytes`.
With `typed.shared-answer-recipe-budget`, the sealed contents of answer recipes in ordinary and conditional guards use the same 4 MiB budget as Read and SealedRead, in both hosts.
`AppendEnvelope.max_answer_recipe_bytes` advertises that allowance, while handles and protobuf framing count toward the append.
The hosted transaction adapter checks at compile time that the combined guard and mutation count of `SUBMIT_ENVELOPE` equals Logkeeper's append record limit.
`rtdb-adapter-api::typed::append` owns the framing and decoded-row accounting shared by client measurement, Submit and publication-part admission.
The server checks framing before decoding rows and charges each referenced row before lowering.
Exceeding either bound refuses `AppendEnvelopeExceeded` with `MAY_HAVE_APPLIED`, because the key's receipt is not read yet, and sets `appended_nothing`.
The submit session stays open.
A submit within the envelope can still decide a record that no keeper append carries, because the record also holds what the decision derived.
`StagedBatch::from_decision` measures a large record before it is staged and refuses `LimitExceeded` with `LIMIT_KIND_RECORD_SIZE`.
The refusal ends that submit alone: no other write of the burst is withdrawn and the writer does not recover.
A submit that puts samples of an instant series is refused with `LIMIT_KIND_SERIES_BYTES` where the series would take more than `MAX_INSTANT_SERIES_BYTES` (64 MiB) of the next root.
`InstantSeriesManifest::require_room` decides that in the staging that the author and the replay share, for the author alone, over an upper bound of the encoded size (`root_bytes`).
Removals and erases of samples pass above the limit, and an erase makes the database smaller there. A removed sample keeps its place in the root until its unit is erased.
A submit reads its guards at the ordered predecessor, with at most 8192 predicates, each over at most 1024 filter terms.
The client forms its submit using separate `Read` calls of at most 64 queries at one cut in a 4 MiB request, with at most 4096 rows per answer page.
A guard predicate naming no place and no family selects every place.
`Absent` seeks the whole table and `Unchanged` the whole `changes` index, each as one range.
A Submit under the current writer epoch may use either guard.
An epoch-free Submit requires Write, unrestricted Read and an explicit SPAN grant for its background-turn principal.
At home, these turns wait in FIFO order before entering an owner write queue.
The database grants one such all-owner transaction at a time, releases its slot when home learns the decision, and allows one outstanding turn per principal.
Ordinary grants remain independent of SPAN capacity.
An `Absent` guard whose filter's top-level conjunction requires `_units` to contain a unit seeks that unit's `units` index entries instead of the rows at its places.
An erase by unit erases each reached row whole, puts back the visible versions that carry no erased unit, and copies every erased version to `sys.held` under its hold; the erase ledger carries it to forks.
An erase by unit also closes each of its units: in its own decision it puts the unit's marker, a row of the reserved `xt.erased_units` keyed by `rtdb_tx::erased_units::marker_id` (a domain-separated SHA-256 of the unit), and every later decision that lands a row whose `_units` name a closed unit is refused `Erased{unit}` (`ConflictKind::Erased`, `rtdb.error.v1` `ERROR_KIND_CONFLICT_ERASED` with `erased_unit`, `rtdb.data.v1` `Refusal.Erased`).
The rule is one pure check, `rtdb_typed::erase::check_units`, over the narrow port `ErasedUnits`: the bounded writer's `Candidate` answers it from one marker point read per unit at its speculative head and its own writes, so it binds typed submits, plain and SQL writes, and grouped writes; the typed judge also answers it at its predecessor, refusing with the put's mutation index; a shard writer implements the port over its own ledger.
The closure reaches the whole fork family through one record: the root's erase ledger entry names each closed unit by its `KeyId` (the marker's digest), an erase that reached no version owes one too, and every family member's `LineageErasures` (read from its chain's ledgers) closes those digests, which `Candidate` and the typed judge consult beside the markers and the shard ledger.
So a fork taken before the erase, a fork created later from a cut before it, and a restore-chain incarnation rewound past the marker all refuse the unit.
The entry is written and the root's masking mark raised before the erase is acknowledged, and every database whose chain holds another ledger reads those marks afresh before it decides a write (`ErasureWork::hold_family_closure`).
`Request::Resolve(FamilyResolution)` is the kernel for applying the erase to versions in a member's own history.
An unsharded member orders it before its next write decision and at the flush gate (`ErasureWork::hold_family_closure` and `resolve_flush_erasures`).
It seeks the member's unit index by digest, erases the carrying versions and their unit index entries (`adapter_resolve::resolution_ops`), and records `Effect::FamilyErase` so its entry names the original erase.
The receipt key names the member as well as the erase, because a fork inherits its parent's receipts and must not take the parent's resolution for its own.
Where they do not fit one record it takes several, each with a receipt key of its own, and the issuer names the rows of a large erase through the same kernel ([Erasure](erasure.md#an-erase-of-more-rows-than-one-record-names)).
A drop deletes no row and no unit index entry, so an erase and a resolution also seek the index of each dropped table and read every generation of a live one.
The same record settles every bound that charged a row it ends, through the function that settles a submit, and a total that keeps erased rows stays charged.
A retry answers the first resolution's receipt and settles nothing again.
A row of the history shared with the issuer is hidden by the issuer's own mask, so a resolution does not end it and the member's bound stays charged for it.
A scoped member uses the same kernel in a write-free derived Xact and publishes its origin from `ScopedErase.resolves` (R56 K12).
Read admission applies the issuer's marked family mask without waiting for either form of local apply.
Lowering emits a submit's `CloseUnits` before its rows, so a submit that both erases and puts a unit is refused whichever comes first.
Regular expressions across SQL run in guaranteed linear time via `rtdb-lang::regex`.
# Staged publication receipts

A typed arm numbers mutations and deadline edits in one input vector.
The passive `rtdb_typed::submit::order` module selects exact increasing source slots in Home, span and terminal erase order.
The standalone and hosted-in-process databases both take a `PreparedSubmission` over the local profile, which has no span.
Its normalized request is the input to both the fresh decision and the retained comparison.
Its admission binds the epoch premise and cannot be reused for a fresh decision after preparing a retry.
The transport planner also uses `order::select`, after resolving which tables have a span.
Its manifest, lease limits and publication claim remain transport-specific.
The judgment of a schema change after a write to a placed table protects the hosted Home-before-span ordering.
Local execution preserves ordinary edit order and requires no such transport restriction.

Moving an erase past a normal edit leaves the same compared body, provided all other request and placement inputs stay fixed.
Within each lane, order remains significant.
For a comparable receipt, the same physical decision can therefore name different submitted slots on a resend.
The database keeps the original physical evidence in its log.
Only the response projects deadline edits, cancellations, adds and mutation refusals through the selected arm's checked inverse map.
Guard and condition indices live in separate sequences.
Physical erase identifiers retain their positions, including any preceding deadlines.
Erasure redaction always takes precedence over comparing a retained body.

The additive unary `rtdb.data.v1.Data.Stage`, `Publish`, and `Abandon` RPCs route to the database's serving writer and use its ordered queue.
Each request names the database and publication key under the authenticated principal.
No batch that `Submit` admits needs these calls. They stay only until no caller stages, as [the boundary to Bijection](bijection-boundary-endgame.md#one-submit-for-every-batch) says.
Stage accepts one bounded typed mutation and guard envelope, `SUBMIT_ENVELOPE`, with a named Home cell or a half-open numeric cell span.
A part can carry both its local condition adds and false-arm mutations.
A part whose condition lives elsewhere in the manifest can supply its false-arm mutations in an Alternative with no condition.
A staged SetGlobal belongs to a Home part and remains inert until Publish.
The single-owner writer folds selected global edits with the selected row effects and the receipt in one transaction at the publication version.
The ordinary SetGlobal authority check applies to the publisher: unrestricted Read and Write over every label.
The `typed.named-global-changes` capability selects the Home subscription at every shard count.
A subscriber names the keys and can resume after a complete version in the same incarnation.
The writer sends generations in committed version order, using key order inside a commit.
The first page of a new subscription establishes the applied cursor.
Subsequent pages wake on Home's applied progress without per-append generation reads from the client.
After placement, the live Home publication pairs its applied stream version with the generation register folded from plain and R114 decisions.
A successor Home resumes from the exclusive cursor against its replayed log.
The restore marker changes the cursor incarnation even when the last Home row batch precedes the restore cut.
An expired floor or a changed incarnation requires reopening.
The `typed.global-guard-ordinal` capability adds the failing common guard's zero-based ordinal to `GlobalChanged`.
Inline Submit orders ordinary guards before its global expectations.
Publish uses the assembled common guard order across manifest parts and then its terminal part.
Publish rejects a manifest whose false arm has no condition and judges one branch across all its parts.
It returns the part digest and the exact manifest for subsequent replacement, publication or abandonment.
PublicationMoved names the changed staging premise with a Manifest, Root, Placement or Lease cause.
PublicationWrongDatabase identifies a target mismatch before key classification.
StagingExhausted means Stage would exceed the available staging stock, after every part whose lease is over gave its room back.
The next flush gives that room back as well. Every part has a lease: a Stage without `lease_until_micros` is refused, and so is one that ends more than thirty seconds ahead.
The reply of a Stage is worth nothing after its lease. A publisher that needs longer renews.
The discard takes the whole publication of such a part and closes its key in the same record (`Directory::close_publications`), and an erase of a unit that a part carries does the same.
A closed key refuses every Stage and Publish until its release ends its retention, and for at least thirty seconds after the closing (`publication_step::closed_for`), so the caller begins again under a new key: otherwise a Publish could apply the parts that were staged later without the lost one and without its guards.
A key that a Publish used up answers by its receipt instead, whose window can be shorter than thirty seconds.
Publish requires the current writer epoch and returns the ordinary Submit reply, including the requested receipt seal.
`PublishPages` uses the same decision and retained receipt, and returns bounded slices of the canonical SubmitReply under one commitment.
The commitment names the database, keyed receipt and manifest, and binds the full reply including its original frame and cut evidence.
Capability calls carry the admission pool's signature, and each page is checked before delivery.
The decision binds the manifest, optional terminal part, common global expectations and optional history window.
Stage records its common global expectations in the part digest and defers judgment to Publish.
Publish's own expectations enter the same ordered guard list through its terminal contribution.
An expectation names the observed database incarnation using PublicationTarget.expected_incarnation.
A submit or a publication without one says `any_incarnation`, and a request that says neither is refused.
Publication assembly requires all supplied incarnations to agree, and the deciding writer checks the agreed incarnation and folded predecessor.
The exact retained retry checks the manifest and terminal intent before reopening any staged body.
Abandon returns the released bytes and preserves the visible row cut.
It runs as a proved plan (`abandon_run`), and a retry gets the bytes of the recorded release.
A Stage or an Abandon whose record is in the log can still fail while the writer retires old payload keys. Its caller hears that the outcome is unknown, and the same call again gives the answer.
Hosted single-log Stage accepts protected payloads under retirable staged keys.
An erase belongs to the terminal transaction.

Submit and Publish share one receipt per database, principal and retry key.
Once either verb records the attempt, the other conflicts and the receipt settles the attempt's history pins.
The receipt fingerprint binds the keyed manifest and the complete ordered submission, including the terminal operations and time window.
The transaction decoder verifies that a staged publication's retained receipt belongs to both that publication key and that fingerprint.
The manifest commits to each part's stable placement cell span and name, in addition to the digest of its canonical body.
The directory authenticates the ordered page references for a protected body and charges them against staging stock.
Publish checks each page and the complete canonical body before judging the joint submission.
The submit frame repeats the manifest so its digest identifies a receipt for that publication.
A successful publication folds its staging-root change as transaction metadata at the same version as its receipt.
An effect-free successful publication also receives an applied receipt at its own version.
The fingerprint covers the complete ordered submission and a terminal commitment to the manifest, optional terminal part and time window.
The applied receipt retains this terminal commitment for exact retries after the staging release.
The normal typed receipt-retention bound and key-conflict outcomes apply.


## Reaction interest edits (R73)

The hosted and embedded Data Submit routes admit the additive reaction mutation under the release capability `typed.reaction-dues`.
On a single owner, Stage stores the edit in the part, and Publish applies the selected branch's edits through the inline Submit decision.
`MemoryDatabase` runs the common reaction decision on the selected branch before publishing its rows or recording its receipt.
The embedded owner uses its root's private creation key to derive the lineage IID subkey and shares that subkey with its forks.
The applied receipt of an enrollment supplies its inclusive starting version for matching changes.
The owner applies the selected branch's enrollments and withdrawals before matching that branch's row changes.
A consumer discovers pending wakes using Cell FiredDeadlines with its source table, purpose `reaction` and the row-key prefix `0xffff` followed by its 16-byte interest id.
The remainder of the row key is the member place, and the due event carries the exact generation.
The handler advances the cursor in the guarded Submit that records its own writes, naming the event and the consumed version.
The writer's firing gate finds the changes such an Advance consumes by the signed row addresses of the place and takes at most 4,096 of them (`ChangeLimits::event_limit`): commits for a non-keyed reaction, events of the lane for a keyed one.
Quiet versions between them count for nothing, and a range without a change passes when the signed addresses cover it.
For a longer range the caller sends one Submit for each part, with an earlier `through` and its own effects and guards.
A non-keyed part that spans at most 4,096 versions always fits.
A keyed part ends at a commit cursor, or at an event cursor of a keyed Changes page when one commit alone holds more events of the lane.
After a part commits, the change it left uncovered is armed under a new event at once, and the next part names that event.
A range can start with changes that the writer cannot name, and a firing over it is refused, because the gap cannot be told from a range without a change.
There are three reasons, and a version has the first that holds: it is below the raised history floor, a fork inherits it from its parent, or it was committed before the line signed its row addresses.
The caller has one way on: it gives those changes up and says so in `lost` of the Advance (`NamedLine::lost`).
The value holds the last lost version, at most the version of `through`, and the reason of that version.
The refusal names it. On the wire it is `HistoryLost`; in process it is `rtdb.adapter/cut-retired` with the current floor or `rtdb/changes-unsigned`, and `LostHistory::of_anomaly` reads the value from either.
A caller therefore sends the firing without a statement first, and states only what RTDB answered.
Any other statement is refused. One over history that the writer can name entirely is refused as `NothingLost` (`rtdb.adapter/nothing-lost`), and the caller then consumes the range.
So a cursor passes changes that its caller never saw only over a loss that the writer confirms (Verus area `stated_loss`).
The changes after the loss are judged as always, and only they count against the 4,096. The recorded request keeps the statement.
Only an Advance beside an effect can state a loss.
In a fork, the first firing of each inherited place of a non-keyed reaction needs one, because the place starts at its enrollment. A keyed lane with a pending wake needs one too: the birth keeps the wake and the cursor, so the first page names the loss through the birth.
A keyed lane without a wake was owed nothing. It starts at the birth and loses nothing (Verus area `lane_birth`).
A wake that has seen a loss does not end before its lane has passed it, also when the layout changes first (`NamedLine::lost_work`).
Every Changes page says in `left_out` what its start leaves out, whether it is live, sealed, inherited by a fork or read after a restore.
A keyed page that starts before the signed line names the last version that nobody can name, holds the changes after it, and so tells the reader how far to rebuild. It is the loss that a firing over the same range states.
A line that records no start names no version: the page says that the loss is unrecorded.
Below the raised floor there is no page at all, but an expired cursor that is retired at the floor. A page of rows read in full leaves nothing out and says so. A client refuses a page that says neither.
The ordinary Changes feed may still show the rows of an inherited or unsigned range. The statement says that the gate judged no source there, so a handler that wants those rows reads them and still gives the range up.
An instant series table signs no row address for its edits.
A non-keyed reaction can follow such a table: each edit wakes it as a row change does (`row_deadlines::reactions::observe`), and the gate takes the commits of a range from the edits that the head retains (`firing_sources::changed_series`).
Those leave as the read floor rises, also without an ordered raise. A range that starts before them is lost up to the oldest of them, for the reason `below-floor`, and the firing states that as any other loss.
An erase blanks a retained edit down to its table, so its commit is named for every place, and the gate reads the committed entry to say whether it was of this one. A source whose committed entry holds an erased sample is retired, as an erased row is.
Where that entry is no longer retained, the commit counts as an erased source of the place, so no effect rests on it.
An erase that takes a sample wakes every reaction of the sample's place, at the version of the erase (`InterestIndex::observe_places`).
A restore below an erase wakes the places that it can still name, and tells every enrollment on a table of a loss where it cannot (`restored_wake::told_of`, `ReactionRegistry::unnamed_losses`). That loss is one wake at `ReactionAddress::of_enrollment`, settled by the firing that names exactly its version.
A restore that could undo the wake of an erase whose ledger entry is retired is refused before its record (`ForkHistory::require_named_erases`). If an entry retires after that judgement, `places_consumed_at` tells every enrollment on every followed table.
The writer takes the places from the fold of the erase (`StagedWrite::erased_series`), and the head keeps only the table. They name no series and no time, so a reaction on a part of the key range is woken as well.
A page from before the erase then answers an expired cursor that is cut at the applied head, or for a reader of labels one that is only to be read anew there. This names no row. It rests on the server's word: no evidence shows the reader that an erase was the cause. The reaction does not stop: its handler rebuilds once, and the next page starts at that head.
The page sends no erased range, because such a range promises that the rows it leaves standing follow it.
The firing gate judges no source for the erase, since the erase edits no series.
An erase that a fork takes over from its parent wakes the fork's reactions as well.
The resolution of the erase names the rows that the fork wrote itself, so its record wakes their places as any erase does.
The rows and samples that the fork inherits are named by no record of the fork. Its lineage mask wakes their places (`MaskedPlaces`).
Before the mask is appended, the writer reads the storage key of each subject that the ledger names and this history holds, for the tables that a reaction follows, without any mask (`HeadState::rows_under_masks`).
A row that has changed since is named too, because a reaction can keep a copy of the erased version.
The mask signs no address, so the lane of such a row is unknown and every lane of its place is woken.
The mask is no source of a firing: no account ordered it in the fork, and the firing holds nothing of it to judge. The feed of the place ends once for it, as above.
The mask writes no batch, so it lies above the cut of the head. The gate therefore takes the last applied record as the predecessor of a firing (`last_record`), which is where a page of changes ends. With the cut in its place, a firing on a quiet fork would be refused until the next commit.
A keyed reaction finds its changes by signed addresses alone, so its enrollment on an instant series is refused.

A reaction is woken by the rows that a commit changes and judged by the addresses that the commit signs.
Both sides read the row from `Effect::changed_row`, and the author refuses its own record when an effect changes a row of a typed table and signs no address of it (`db_writer::owes_an_address`).
So no change can be matched and stay unnamed. The Verus law `a_judged_range_leaves_no_matched_commit_out` takes that as its premise.
An erase that reached no version changed no row: it wakes nothing and signs nothing.
Three changes have no address by design: a series edit, which the head retains itself, the rows that a family erase or a scoped erase ends without naming them, and an inherited erase. The owner orders the last two itself, and no firing has to be authorized over them.
The enroller can withdraw its interest through the same Submit route.
A withdrawal states in `owed` what happens to work the enrollment still owes: a wake, armed or fired, that nobody consumed.
There is no default, and a request without the statement is invalid.
`refuse` turns the withdrawal down with a conflict while such a wake exists. The conflict is not recorded, so the same request can be sent again after the wake is consumed.
`give up` ends every such wake, and no reaction follows for the changes behind it.
The writer judges `refuse` before the append, for every arm of the request, and again in the append against the slots it is about to end.
A change of the withdrawing commit itself wakes nothing, because withdrawals apply before the commit's rows are matched.

### Native retries after a name rebind

Both Native keyed entry points settle a rebound through the host's original receipt port before calling the attached writer.
A complete lookup of the recorded namespace and anchor within retention that finds nothing answers conflict 150.
It is definite only where the original log has ended (`DatabaseOpener::ended_receipt_directory`), because a live writer can still decide the first send.
A receipt replays through the ordinary Native conversion and an attachment recheck.
Any unresolved lookup keeps prior use unknown.

## Commutative adds on one hot row (proposal, not built)

Every Bijection commit at a label adds one to the counter row of that label in `sys.version_frontiers`, with the limits 0 and `i64::MAX` and `Refuse`.
No commit needs the number, and none takes a guard, claim or epoch from the row.
Readers need the origin position and the origin database of the row to move with each commit.

**Recommendation: leave it.**
Neither way below changes how Bijection's commits are decided today, because another rule stops them first.
`into_rebindable_adapter` in `tx/src/transact/state.rs` declines every commit that names a table with `place_by`.
All of Bijection's record spaces have it, `sys.version_frontiers` included, and so do its fact tables apart from those with grouped expiry.
It also declines bound puts, expiry, valid time and most index kinds.
So these commits are decided in order whatever their footprints say.

The possible gain is small as well.
In the sustained cases of the [writer measurements](../../bench/scripts/writer-qualification-2026-12-16.csv) (candidate build, 8 to 64 clients), deciding takes 0.3 to 1.0 ms a write, out of 53 to 143 ms from offer to reply.
It fills 3 to 22 % of the writer's burst time, and waiting for the log's quorum fills 57 to 78 %.
Under saturation deciding reaches 36 %.
These runs use plain one-row commits, so they do not measure a Bijection commit.
A rebind saves only a part of the deciding: the census, the head and the frame's order still fold one commit after another.

| | (a) An add outside the footprint | (b) A `touch` operation |
|---|---|---|
| Serializability | The decision must equal the one made at the predecessor. That holds if the row affects nothing but its own new version. Label, expiry, bindings and the limits are therefore checked again at ordering, and any guard or condition on the row keeps it in the footprint. | The same law, without the limits. The label check of the replaced row stays. |
| `i64::MAX` | The step at ordering declines when the sum would pass the limit. The commit is then decided in order and refused as today. | Does not arise. |
| Replay | Unchanged: the frame records the whole row as a put. The value, its index entries and its census size are patched at ordering, before the frame is written. | Unchanged: a recorded put of a constant row. |
| Receipts | Unchanged: under `Refuse` the receipt holds the delta and never the number reached. | No add result. |
| Feeds | One change for each commit, with the number. | One change for each commit, without a number. |
| Cost | A new patch step in the rebind, and its proof. | The same step for the replaced version, and a wire change in both systems. |

Both ways still need the predecessor's version of the row, because the new version closes the old one in the indexes and the census.
A blind write does not remove that dependency; it only makes the patch smaller.
A `touch` also needs no new operation: a put of a constant row already writes a version, moves both origins and is idempotent under the append's key.

If deciding ever limits Bijection's throughput, the order of work is: measure `decide_us_per_write` on its commits, let the rebind take placed tables and bound puts, and then build (a).
(a) keeps the wire and serves every counter that is far from its limits.

A recorded answer that the reader throws away does cost something: the read checks the database's lease fence when it is admitted, reserved and confirmed, and stores one sealed lease object for each answer, with no barrier.
The commit's footprint does not grow, so Bijection should read this row with `record_answers` off, in a read of its own.

## Internal layering of `rtdb-tx`

`rtdb-tx` separates leaf transaction values, canonical request and refusal codecs, typed and SQL index settlement, and ordered decision and replay into an acyclic module graph aligned with `Resolve -> Log -> Apply`.

- `record_effect`, `text_erase`, and `model` own independently constructible transaction values: row and catalog effects, retry keys and receipts, fence premises and admissions, window grants, guarded writes, and client-admission and custody-edep fingerprint bindings.
- `family` owns canonical and recorded request, fence, typed-payload, and adapter-refusal encodings over `model` without importing `transact` or `adapter`.
- `ledger`, `time_window`, `resolution`, and `typed` consume those leaf values and codecs without calling back into `transact` or `index_derive`.
- `index_derive` derives SQL and text-epoch index updates using shared primitives from `typed::derive`, while `index_settlement` composes typed and SQL index derivation and erased-corpus republication over one ordered predecessor.
- `publication`, `request`, `founder_authority`, and `adapter` encode and frame submissions strictly above `model`, `family`, `typed`, and `time_window`.
- `transact`, `decide`, `log_entry`, `replay`, and `follower` sit at the top of the crate, calling downward into `model`, `family`, `ledger`, `time_window`, `adapter`, and `index_settlement` for conflict resolution, log-record emission, and replay application.

## Parallel Flight SQL analytical tickets

`rtdb_flight_sql::ticket::PartitionSlice` embeds `(index, count, iid_range, erase_mask_digest)` inside `TicketBasis` and is sealed exclusively under `Ticket::PartitionRun` (`TAG_PARTITION_RUN`) using the pool `SessionStateKeyring` with the caller's stable `Principal::receipt_namespace()` bound into AEAD AAD.
The same principal can redeem its parallel partition tickets across any stateless analytical reader node sharing the pool keyring, while cross-principal replay, key mismatch, ciphertext tampering, tag downgrade, non-exact cuts, and out-of-bounds slices fail closed with `rtdb.flight-sql/invalid-ticket`.
An explicit exact-cut read requires the requested cut and a principal-, scope- and erasure-bound partition ticket even with one endpoint.
Every query ticket also carries a digest of the names, types and nullability of the answer's columns, and `announced_schema` compares it with the schema that the answer is about to start with.
An exact cut fixes the rows, and for a typed table the columns of its definition at that cut.
Every other table shows the columns and types of every write that the node has applied.
So a later write can add a column to `SELECT *` or widen a type, and a ticket redeemed after it would answer under another schema than the one announced.
Such a ticket refuses with `rtdb.flight-sql/columns-changed` (Busy), and the client asks for the query again, at the same cut if it named one.
The encoder of both gRPC services and the export of the embedding library refuse a batch with a null in a column that the schema declares without nulls (`rtdb.format/null-in-required-column`).
Lifetimes are judged at the cut, and a flush or a compaction moves rows between files without changing which slice reads them.
Plans that cannot confine by IID, such as a sort, a group or a join, have one endpoint whether or not the client names a cut, so endpoint concatenation preserves the query result.
The service checks standing and delivery again after the final fetch before reporting success.
In `GetFlightInfo`, when the effective slice count exceeds one for an eligible non-transaction read-only query, `Service::query_endpoints` emits `N` `FlightEndpoint` entries pinned to the same exact `Cut`, `reader_scope_digest`, and `erase_mask_digest`, querying `AnalyticalEndpointRouter::assign_slice_uris` dynamically on every `GetFlightInfo` (backed by the live `AnalyticalReaderDirectory` Monitor Object on hosted coordinators, or `StaticAnalyticalRouter` when unplaced).
`GetFlightInfo` and `GetSchema` accept optional `x-rtdb-cut` (`<32-lower-hex-database-id>:<u64-position>`), `x-rtdb-valid-at` (signed decimal `i64` epoch microseconds), mutually exclusive `x-rtdb-valid-from` / `x-rtdb-valid-to` (half-open valid-time range in signed decimal `i64` epoch microseconds with `from <= to`), and `x-rtdb-member-scope` (bounded comma-separated ASCII lowercase hex-encoded physical label bytes) headers, rejecting malformed values, duplicates, conflicting temporal headers, inverted ranges, transaction/DML/control combinations, or database-id mismatches with typed `Invalid` refusals (`rtdb.flight-sql/invalid-cut-header`, `rtdb.flight-sql/invalid-valid-at-header`, `rtdb.flight-sql/invalid-valid-time-range-header`, `rtdb.flight-sql/invalid-member-scope-header`).
When `x-rtdb-member-scope` is supplied, `GetFlightInfo`, `GetSchema`, and `DoGet` narrow the caller's admitted `ScopeFilter` fail-closed (refusing any uncovered place or widening attempt with `PermissionDenied`), commit the narrowed `member_scope` and effective `reader_scope_digest` into `TicketBasis`, and apply the narrowed scope inside `StatelessAnalyticalReader` and `QueryAdmission` on every redeemed page.
In `DoGet`, `Service::redeem` and `Service::query_stream` verify the authenticated `PartitionSlice` ticket, enforce caller `reader_scope_digest`, check live erasure-mask equality (the caller hears `RankedContinuationStale`, as for each other event that ends a page) and re-admit caller standing (`AnswerRelease`) before releasing every batch, push `PartitionSlice::iid_range` into `PartitionRead::confined` for single-table base scans, refuse one of several slices of any other plan with `rtdb.flight-sql/invalid-ticket`, and execute under an isolated analytical `MemoryBudget`.
On `StatelessReader` nodes without pre-attached writer catalogs, `Service::admit_call`, `GetFlightInfo`, `GetSchema`, `CreatePreparedStatement`, and `DoGet` open and re-admit pool databases on demand through `Node::stateless_analytical` (`StatelessAnalyticalPort` backed by `CutViews` and `PoolReads`) and `Node::admit_analytical_statement_with`.
`AnalyticalMode::StatelessReader` and `ServingRole::StatelessAnalytical` enforce read-only execution end to end across `rtdb-flight-sql`, `rtdb-session`, and `rtdb-database`, refusing all DML, update, transaction-begin, and bulk-ingest statements with `rtdb.session/read-only-tx`.

## Embedded receipt refinement

The passive MemoryDatabase maps (principal, retry identity) to the hosted adapter's scoped receipt key.
A live MemoryReceipt maps to a comparable StoredReceipt at its original head, an undone or masked one to occupied Redacted at that position, and a reached bounded horizon to Expired even after row removal.
The family mask is read under the family lock.
Only Fresh from judge_step::retry_route can admit a turn or settle new pin placements.
The same admission lower bound judges fresh and occupied retry slots before reservation or epoch checks.
The embedded bound is the greater of the already folded witness and an incoming sample.
Only a logical fixture without either witness uses the supplied commit stamp for expiry.
A stamp ahead of a physical witness can close an explicit commit window but leaves bounded retry rights unchanged.
`EmbeddedSnapshot.probe` models the directory lookup and `submissions_step::submission_lower` selects its lower bound.
Native Submit, Publish and fingerprint status use Retained::at_floor before comparing a request.
It retains the armed deadline on lapse, including for a redacted row.
Key-only status keeps its separate historical observation.
SubmitJudge::compare_receipt, StoredReceipt::compare and retry_publication use decide_receipt.
The adapter_submit_judge Verus area relates the admission projection to that decision for every mask and fingerprint, and embedded-reservation binds the ordering sites by source pattern.
The correspondence assumes an accurate folded witness and scoped table lookup.
The memory snapshot, signed guard observations, family indexes and application effects are conformance subjects.
They do not model distributed reads, quorum publication, configured hosted perpetual-answer retention or recovery from durable media.
An independent history must fix the first refusal's time and position before losing its reply and advancing the head.
Agreement between two callers of decide_receipt would also hold if both projected the latest head.

### Independent materialized checkpoints

`RTDB.Core.EmbeddedSnapshot.roundtrip` follows the receipt, answer and reservation projections of one `MemoryDatabase::capture_snapshot` through `MaterializedSnapshot::encode` and `decode_body`.
`FrozenPins::floor` selects the retained history, global versions and held positions, while the separate witnessed lower time tests bounded retry expiry.
`Family::encode_snapshot` requires one parentless member and settled erases.
`renumber` recovers the omitted sequence from local erase order.
Direct unit closure always masks a dependent receipt, while a folded dependency tests strictly later erases under `ReceiptsRedactWhatErasureCovers` in `spec/erasure.allium`.
`probe_reopened` compares the same scoped retry after any further local erases, retaining occupied positions even below the history floor.
This is the embedded comparison for RG-215 (`llm-wiki/wiki/kernel/writes.md`), conditional on current admission, family opening and the normalized Submit fingerprint including applicable procedure and custody bindings.
It supplies no equality with a hosted admission digest.

`held_reopened` rebuilds the handle from position and body and preserves the erasure descriptor for `open_recorded_answer`.
Both tokens, retained-cut access, erasure checks and recipe validation remain necessary.
`book_roundtrip` retains limits, fence, succession and ordered live turns with principal, lapse and footprint (SHARD-v2 R40 and R60 §3).
`sequence_matters` distinguishes the next eligible grant after no issue from one after a lapsed first grant.

The typed frame assumes consistent frozen roots, canonical unique keys, valid bounds and successful native codecs.
The plaintext frame still requires protected storage, original-key tag verification, digest and header checks, exact bincode consumption, retry identity decoding, Recorded head and log checks, footprint decoding and unique handle reconstruction.
History materialization, signed index reconstruction, erase settlement, token authentication and physical survival remain separate obligations.

### Instant-series writes

Define registers an instant table in the same decision as its typed definition.
Submit carries ordered point puts, point removals and half-open span removals alongside ordinary mutations.
The judge admits the address, label and units and stamps each put at the transaction time.
The transaction derives a series section from its admitted writes and closures, and replay checks that section against the decision.
The hosted head has no independently writable series catalog.

For each series the reducer removes staged puts in the current extent before merging it into the predecessor mask.
It retains a sorted map of surviving puts, including a replacement at the largest signed instant without constructing a successor.
The persisted fold applies masks to predecessor blocks before appending the survivors at the decision version.
The memory store and staged selection use the same reduction.
An unsettled submission still requires resolution through the original receipt.

# What a commit's error says

An error of a commit tells one of three outcomes: `NOT_APPLIED`, unknown (`MAY_HAVE_APPLIED`), or a receipt that records the refusal.
`NOT_APPLIED` speaks of the send that it answers, and closes the key only with evidence that no earlier send applied (`spec/rtdb.allium` `NotAppliedHoldsForItsSend`).
An error's kind gives the least that it says (`value/src/error/kind.rs`), and `with_write` (`value/src/error.rs`) and `with_prior_use_unknown` (`value/src/error.rs`) only raise it to unknown.
A record that commits a refusal is a decision, so its receipt is told as any other.
The table follows a request from its arrival to its reply.
Paths are below `rust/crates/`.
`rust/crates/host/tests/commit_outcomes.rs` declares each row as an `End` with the tests that judge it, and compares its ends with this table.
Its own tests inject a fault, have a second writer take the log over, and compare what was told with what the log holds.

| Where the commit ends | What is proven | What is told | Where | End |
| --- | --- | --- | --- | --- |
| Decoding, authorization, admission or routing refuses | This send reached no writer | Native: unknown, for nobody has looked the key up; `NOT_APPLIED` only of a request without a key. Adapter: unknown, with `appended_nothing` | `refusal` `native-api/src/grpc/request_codec.rs`, `unasked` `native-api/src/grpc/session_service.rs`, `transact` `session/src/admission.rs`, `submit` `adapter-server/src/data/service.rs`, `unappended_write_status` `adapter-server/src/protocol/status.rs` | `NeverReachedAWriter` |
| The adapter cannot admit a decided submit | Nothing beyond what the writer was given | Unknown | `submit_decided` `adapter-server/src/data/adapter.rs`, `indeterminate_submit` `adapter-server/src/protocol/status.rs` | `AdapterCannotAdmit` |
| Publish or PublishPages fails before the comparison with the receipt | Nothing about the key | Unknown | `adapter-server/src/data/adapter/publication.rs` | `PublishBeforeComparison` |
| The writer's queue is closed, or its reply is lost | Before the queue, that this send reached no log. After it, nothing | Unknown by its kind before the queue, and `CompletionUnknown` after it | `order` `writer/src/pipeline/writer.rs`, `interrupted` `writer/src/pipeline/writer.rs` | `WriterGone` |
| A premise of the request is stale: an order, a reservation, a fence register that cannot be read, or an expired key | Nothing about an earlier send | Unknown | `require_fresh_transaction_order` `writer/src/pipeline/writer/decisions.rs`, `require_fresh_premises` `writer/src/pipeline/adapter_submit.rs`, `reservation_order_refusal` `tx/src/model.rs`, `tx/src/transact/fences.rs`, `expired_key` `tx/src/ledger.rs` | `StalePremise` |
| The judge refuses and records nothing | The key is absent from the prefix that the judge read | `NOT_APPLIED` if that prefix is current evidence, unknown otherwise | `refused_after_miss` `writer/src/pipeline/replay.rs`, `open_judged` `writer/src/pipeline/replay.rs`, `resolve_missed_transaction` `writer/src/pipeline/writer/decisions.rs` | `RefusedUnrecorded` |
| The decision makes a record that the log cannot hold or replay cannot read | The record was dropped before an append | `NOT_APPLIED` by its kind, under the evidence of the row above | `tx/src/transact/checked.rs`, `tx/src/index_settlement.rs` | `Unrecordable` |
| The batch ends before it is sent, or the log is proven to hold none of it | No record of this send exists | The refusal's own kind, `NotSent`; a write that was withdrawn is `NOT_APPLIED` | `writer/src/pipeline/writer/recovery/failure.rs`, `withdrawn` `writer/src/pipeline/writer/submission.rs` | `BatchNotSent` |
| The batch was sent and its append is not acknowledged, or its publication fails | The log may hold the record | Unknown | `commit_one` `writer/src/pipeline/writer/append.rs`, `begin_write_recovery` `writer/src/pipeline/writer/recovery.rs` | `AppendUnacknowledged` |
| An earlier batch of the burst failed | What the end of this write's own batch proves | Withdrawn, so `NOT_APPLIED`, if it was not sent or no member holds it; unknown otherwise | `failed_behind` `writer/src/pipeline/writer/submission.rs`, `abandon` `writer/src/pipeline/writer/submission.rs`, `withdraw_unclaimed` `writer/src/pipeline/writer/submission.rs` | `EarlierBatchFailed` |
| A stored receipt is found, and the request or the place differs | The key was used by another write | The conflict's kind: unknown for `RetryUnverifiable`, `RetryHistoryLost` and `RetryAnotherPlace` | `retry_conflict` `writer/src/pipeline/writer.rs`, `another_place` `session/src/key_births.rs` | `KeyOfAnotherWrite` |
| A status lookup fails | Nothing | Unknown for every kind | `unread_status` `writer/src/speculation.rs`, `tx_status` `session/src/admission.rs`, `settle` `session/src/key_births.rs` | `StatusLookupFailed` |
| Control does not answer where a key is bound | Nothing, unless the named database's own log holds the receipt of the same request, which is the outcome | That receipt, or `Unavailable` with prior use unknown | `settle_origin`, `unanswered` and `own_receipt` in `session/src/key_births.rs`, `answered` in `host/src/key_births.rs` | `ControlSilent` |
| The session sends again or gives up | What its sends proved together | Unknown once one send's fate was open; `NOT_APPLIED` only after the key was asked for and missed | `decide` `session/src/connection/write_retry.rs`, `failed_unsent` `session/src/connection/write_retry.rs`, `finish_cancelled` `session/src/txn.rs` | `SessionGivesUp` |
| The call is cancelled or reaches its deadline | The write may be with the writer | `MaybeHeld`, so unknown | `native-api/src/grpc/session_service.rs`, `flight_write` `grpc/src/router.rs`, `stopped_write` `session/src/connection/control.rs`, `flight-sql/src/actions.rs`, `cancelled_at` `ffi/src/lib.rs` | `CallStopped` |
| The task that ran the write stops | Nothing | A fault, so unknown | `ffi/src/errors.rs` | `TaskStopped` |
| The write is recorded, and what follows fails: a detached attachment, the disclosure of erased units, the encoding of the receipt, or the reply | The write applied | Unknown, and the key answers with the receipt | `confirm_transact_reply` `session/src/admission.rs`, `erased_late` `adapter-server/src/data/adapter.rs`, `untold` `native-api/src/transact.rs`, `finish_submission` `session/src/session/state.rs` | `ReplyFailedAfterRecord` |
| A statement committed, and the rest of its response fails | The write applied | `Committed`, so unknown; the session drops its transaction without a refusal | `pgwire/src/protocol.rs`, `pgwire/src/copy.rs`, `flight-sql/src/upload.rs`, `abandon` `session/src/session/state.rs` | `ResponseFailedAfterCommit` |

Two rows say less than is proven.
A write that found the queue closed, or whose response failed after its commit, is told as unknown.
Its client asks for the key either way, and that answer is the exact one.

[Status admission](../../rust/crates/adapter-api/src/status/admission.rs) reads the typed error metadata and refusal detail together.
A closed key removes resend authority even if another source is unreadable.
Otherwise a repeated metadata value, unread source or write deadline leaves the outcome unknown and prevents exchange projections.
A terminal fork detail can override an open effect when the metadata is absent or also decides the fork.
Retry uncertainty retains the metadata receipt position, including an omitted position.
Only a read can accept generic unavailability or key absence from open metadata alone or with a matching definite detail.
A granted feed may project an open detail only after this source selection.
Clients supply their knowledge of the operation and map the admitted decision into application policy.
Routing hints alone establish no effect.

RTDB's [verdict rules](../../rust/crates/adapter-api/src/status/verdict.rs) interpret a refusal before Bijection maps it into its Store port.
`ReplyVerifier::unrecorded` credits an unsigned writer judgment only for a head-judged reason and an unambiguous `NOT_APPLIED`.
Ingress, an unread field, an open repeat and unknown reasons cannot supply that judgment.
The caller can supply one of three independent facts to project a definite refusal of the current exchange.
No projection changes the original evidence, overrides a recorded decision or resolves a reason about the key itself.

- `OnlySend` requires `appended_nothing` and the caller's knowledge that the key was sent once.
- `Create` recognizes an open `Unauthorized`, `Forbidden` or `PoolClosed` that prevented this call. The caller separately asks whether an earlier attempt made the database.
- `GrantedFeed` applies after the caller received the pin. The remaining stream only reads.

Bijection’s `submit_mismatch` (`client/data_port/epochs.rs`) accepts an `EpochMismatch` of a Submit only with `NOT_APPLIED`. One with an open effect is an error of the protocol there, and not a conflict to try again.

# Requirements of the serving process

`rtdb-adapter-api::requirement` owns the names a client puts in `x-rtdb-require`.
`rtdb-adapter-server::data::service` judges them first on every Data RPC, and a pool relay forwards them unchanged, so the relaying node and the serving node both judge them.
The Cell, Admin and Maintenance services judge the names too, against the features of the release, and refuse every `admission.served-revision` set.
An `admission.served-revision` set is compared with the commit compiled into the process.
The set is compatibility and never authority: which build may write is the cell's own record ([control-plane.md](control-plane.md#store-admission)), judged at the append.
A process cannot change that commit, whereas a check made once per connection can be followed by a call to another process of the pool.
Submit, Publish and PublishPages judge their requirements before reading the key's receipt.
Their refusal is therefore `MAY_HAVE_APPLIED`: after a lost reply, a retry that reaches an unaccepted process says nothing about the first attempt.
The refusal also sets `Refusal.appended_nothing`, because no append of this exchange was issued.
The adapter sets the field on every keyed refusal raised before a handoff: in admission, cell ingress before it sends, routing, a relay before it connects, decoding and authorization.
After a Submit reaches the writer, the adapter reads the exchange's `AppendMark`, which `SpeculativeHead::unpublished` sets before an append candidate exists.
A cancelled call makes no claim, because its work stays with the writer, and a refusal the writer gives a Publish makes none either.
The field says nothing of other exchanges under the key, from this process or another (`RTDB.Transaction.AppendedNothing`).
Only a caller that knows this was the key's first send may conclude that the write did not happen.
`rtdb-adapter-server::cell::service` refuses a served revision set, because Control or another node can apply a lifecycle action.

### Typed publication planning

`rtdb_adapter_api::typed::publication::descriptions` enumerates unresolved placements across both arms of a submission. Read those definitions at one cut. Pass the placement map, the matching publication target and a transport measurement to `plan`. An inline definition determines its own placement. A missing placement, an unsupported operation or a mismatched retry identity stops planning.

Shared guards enter Home first. Each cell receives primary edits, its contribution to the choice and fallback edits in that order. Observations stay at Home. Capacity conditions move to the span only when every group is placed. A schema change after a placed write in the same arm is refused. Erases travel together in `terminal`. Only measured envelope overflow permits a split. The claim travels on the first accepted request, even for an otherwise empty plan.

The installation supplies descriptions, lease deadlines, the decoder budget, transport and cleanup. It retains both ordinal maps with its retry state and verifies the signed response before `Ordinals::apply` restores the selected arm's original positions. A retry reconstructs terminal erases from the original submission without consulting newer placements.
