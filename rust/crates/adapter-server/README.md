# RTDB adapter v1

Serves the Adapter v1 Flight protocol through attachment and lifecycle ports.
Its band is `serve`.

The adapter carries ordered byte-table operations in one Arrow Flight DoExchange.
The versioned descriptors, frame layout, and payloads are defined in [rtdb.data.v1.proto](../../proto/rtdb.data.v1.proto) and [rtdb.cell.v1.proto](../../proto/rtdb.cell.v1.proto), published through `rtdb-adapter-api`.
Stored keys and values are Arrow Binary columns.
The IPC decoder borrows each byte span from the received Flight body.
Counters occupy a separate signed i64 column.

| Adapter verb | Store v1 predecessor | Client round trips |
| --- | --- | --- |
| `submit` | Append, validation-only Append, and bounded Append | 1 per submitted batch, including guards and alternatives |
| `read` | Read and Rank | 1 per bounded page or complete streamed selection |
| `changes` | ChangedKeys | 1 per page, including key ranges and first-touch projection |
| `subscribe` | Watch | 1 stream per database, driven by the pool change feed |
| `hold` | VersionHold and its renewal operations | 1 per hold or renewal |
| `unhold` | VersionHold release | 1 per release |
| `handoff` | FenceWriter, ClaimWriter, HandoffWriter, and ReadWriterHandoff | 1 per handoff, including the adopted cut |
| `erase` | Erase as a submit mutation | 1 per erase |
| `heads` | none | 1 per batch of up to 1024 databases, waking none |
| `create`, `drop`, `fork`, `restore`, `bind_source`, `unbind_source`, `suspend`, `resume` | none | 1 per lifecycle action |
| `read_suspension` | none | 1 per scope, waking none |
| `serving_scope`, `confirm_scopes` | none | 1 directory read for one or up to 1024 databases, waking none |
| `capabilities` | none | 1 per endpoint to discover the submit envelope, waking none |

A client process uses one multiplexed HTTP/2 connection per pool, named by SNI.
Each database exchange supplies its credentials, database name, and 16-byte database id.
Version 8 grants bind to the client TLS certificate and writer operations carry the applicable writer epoch.
Replies and subscription events include the database id.
A request built for a database that reaches a name now bound to another is refused `Gone{REBOUND}`, rescoped to the database the name now names.
An in-place restore keeps the database id, so a client sees a restore only as the changes marker, never as `Gone`.
`Gone` means the database was dropped, moved to another pool (rescoped to that pool), declared lost (rescoped to its successor), or rebound.
Ancestor rows read in a fork carry the ancestor's database id from the fork edge.

The client sends the command schema and request batches without waiting for a response.
A submit exchange can pipeline independent batches.
RTDB resolves a submission before dispatching its successor and returns replies in request order.
An ambiguous write outcome ends the exchange.
A retry carries the same body, optional history window, and principal-scoped retry key in a new exchange.
The ordered resolver owns durable receipt comparison.
The server assigns witnessed history time through `rtdb_tx::time::assign` and tests any requested `within` window before guards, bounds, and alternatives.
An applied receipt carries the witnessed history time and the digest of the committed frame.
A retained read at the same adapter cut reports that receipt's frame digest as its cut evidence.
A write-free validation carries the confirmed cut's history time.

### Submit envelope

The authenticated `rtdb.data.v1.capabilities` exchange takes one empty request and returns `Capabilities.append_envelope` with no rows.
On the pool adapter it needs no database name or writer epoch and reads no database or directory state.
The advertised limits are inclusive and come from the same `APPEND_ENVELOPE` constant as Submit admission.

| Field | Current limit | Derivation |
| --- | ---: | --- |
| `max_guards` | 2,048 | Half of Logkeeper's `MAX_APPEND_RECORDS` (4,096) |
| `max_mutations` | 2,048 | The remaining half of that operation budget |
| `max_bytes` | 16 MiB | The smaller of the frame and derive input budgets below |
| `max_bytes_per_operation` | 8 MiB | Half of the aggregate byte limit |

The record limit supplies a conservative count budget for logical operations.
An applied adapter submit records its selected effects together in one RTDB batch record.
The frame input budget is one quarter of Logkeeper's 64 MiB `MAX_FRAME_BYTES`, leaving capacity for lowering and record and transport framing.
From the 128 MiB `MAX_ORDERED_DERIVE_WORK`, reserve `MAX_APPEND_RECORDS × (DERIVE_WORK + 4 × ENTRY_WORK)` for fixed charges and use one quarter of the remainder as the derive input budget.
The fold's ordered work meter and the adapter take these limits from the same Store contract.
The physical work meter still governs ordered derivation, and each deployment's own record and quota limits still apply.

Count common guards, every assertion in the alternative condition, mutations in both arms, and every counter add in an alternative condition.
The total byte limit applies separately to the encoded `FlightData` and to the encoded `SubmitRequest` plus the Arrow key and value bytes for each row reference.
A row referenced by several operations contributes once for each reference.
For each individual operation, count its protobuf message without the enclosing field tag or length and its referenced row bytes, if any.
An over-limit submit to the bound database returns the definite `AppendEnvelopeExceeded` refusal, without ordering the submit or ending a usable exchange.

Control derives its count ceiling for terminal reclaim from the advertised envelope.
Reclaim needs four guards and `3 × O + 2` mutations, so with at least four guards available the count ceiling is `floor((max_mutations - 2) / 3)`.
The client also bounds its worst-case reclaim against the two advertised byte limits when admitting a command.

An applied receipt, a read with cut evidence, an erase and a change page that asks for it carry a writer's seal with the segment genesis that names the writer key.
The adapter's `seal_evidence` module decodes this evidence.
`VerifiedSeal` and `BatchEnd::reaches` check writer seals and paths within a segment.
The cell checks continuity across a roll using the predecessor's writer seal and quorum fence.

A positive terminal cut can carry either Exact writer-batch evidence or FenceBacked evidence of an empty continuation's fenced end.
The FenceBacked arm retains the parked Logkeeper checkpoint and its signing keepers' certificate chains, which a verifier can check offline using the trusted cell CA.
The settled head supplies terminality and the parked writer epoch.
Among custody receipts, only the terminal receipt can carry FenceBacked evidence.
Erase, revocation and fork receipts use Exact anchors.
A parked heads answer can also carry FenceBacked evidence of its checkpoint's certified end.
Its Exact coverage check accepts only the writer's signed batch.
A seal is covering or exact (`SealKind`).
A covering seal is the writer's seal of its committed tip, at or above the cut: it shows the cut is committed, and an auditor reaches the cut from it only through a seal path that may not survive the segment's drop.
An exact seal is the seal of the batch that holds the cut, `previous_last < cut <= last`, which verifies on its own with its genesis: it is what a consequence a third party audits later anchors to.
Two seals of one segment equivocate when they end at one position under another span, previous chain or chain, when one starts where the other ends under another chain, or when their batches overlap; a re-signature keeps its batch's span, `previous` and chain.
An explicit read position always carries Exact evidence, and an erase is always Exact.
Submit, head lookup and changes can request a seal kind with `seal_evidence`.
An applied submit returns its original batch seal when requested.
The keeper holds that seal until the writer packs the segment's batch seals and frame digests before dropping it.
An Exact retry with the same key returns that seal, the inline segment genesis and the original frame digest for the receipt's retention.
A read at a retained position returns its rows and the same Exact frame evidence after a roll or park drops the log segment.
A position below the published history floor receives a definite `CutRetired` refusal, without rows.
A pin can hold that floor at its protected cut.
An Exact request for a position that was never written receives the definite `CutUnsealable` refusal.
A rewind writes the `ChangesRestored.at` marker as the successor's first committed batch.
`RestoreDone.marker_evidence` carries the marker's cut, frame digest, and Exact seal with inline segment genesis.
The retry key returns the saved receipt even after the predecessor epoch retires.
For other synthetic cuts, probe earlier positions within the history window to find the nearest committed frame.
A committed frame whose Exact seal is pending receives the retryable `SealUnavailable` refusal.
The original stored seal's signed commit watermark may be lower than its batch end.
The response's cut records the committed position.

- A parked database's committed checkpoint carries the writer's seal at its end, with the genesis its parker kept, so a `seal_terminal`, and a fork at that end, carry an exact seal after the segment is dropped.
- A fork reply can omit its seal at position zero or at a cut for which the parked checkpoint supplies only keeper fence evidence and no writer batch covers the cut.
- A terminal reply at cut zero carries no seal.
- A terminal seal order that observes a plain drop with no terminal register returns `Gone` and leaves the register absent.
- No seal holds a segment: segments drop on their own schedule.

`heads` answers each named database from its head register, authorized as a read of it, and never wakes one.

A bound drop accepts an opaque caller label of at most 256 bytes.
Its first receipt fixes that label and the witnessed unreadability deadline.
The same authenticated retry key recovers that receipt from the pool's Drop record after a lost reply, including after disposal collects the sealed evidence archive.

Read, changes, hold, unhold, and handoff each send one request and half-close their input.
A streamed read uses one cut for all chunks, and its final successful chunk marks complete coverage.
A changes page advances to its covered position even when selection returns no visible groups.
A restore is reported to every cursor that crosses its record, before any page past the record.
The marker carries `cap`, the last commit position the restore kept visible, `at`, the position of the `Restored` record, and `cap_time_micros`, the cap's system time.
A cursor before `cap` reads the retained prefix through `cap` before receiving the marker.
A cursor at `cap` receives the marker and resumes after `at` without rebuilding.
A cursor in `(cap, at)` receives the marker, rebuilds from `cap`, and resumes after `at`.
Feed holds pin the required log suffix against trimming until history reaches their declared expiry.
A hold names its `until`; an absent one, or one beyond the maximum history window, refuses `OutOfWindow`.
A pin expires once the folded keeper-witnessed lower bound on now reaches its `until`, never by a node's clock.
A database holds at most 64 pins, and one more refuses `Overloaded{pins}`.
A repeat of a live hold with the same hold id and cursor returns the cut of its original record.
A later expiry extends the hold within the maximum history window.
An earlier or equal expiry leaves the hold unchanged.
The same hold id with another cursor refuses `HoldConflict`.
Unhold releases the authenticated principal's hold with the requested database id and hold id before replying.
Unhold succeeds if that principal has no matching hold.

Erase is its own command and never a submit mutation.
It names its rows by entity key, by typed entity id, or by byte ranges of key, never by iid.
A key names the entity whose binary or string id it spells; an integer, uuid or keyword id is named by a typed id, an exact match.
A key or a byte range over a table holding an integer, uuid or keyword id refuses `Unsupported{feature: "rtdb/unordered-id"}`, since such an id has no byte order, rather than matching nothing.
A keys erase erases every id each key may name, the binary and the string id a key spells, whether or not the issuing database holds it, since a database forked from it may.
It resolves against every version the issuing database holds, deleted entities and every valid time included.
The reply carries `resolved`, the number of entities the issuing database holds under the selector, and `unmatched`, the keys and ids under which it holds none; those are erased all the same.
A predicate erase that resolves no entity commits nothing: its cut is the one it resolved at and its `erase_by` that cut's time.
An identical retry under the same principal-scoped retry key returns the original cut, `erase_by`, `resolved` and `unmatched`.
RTDB records what an erase resolved to by keyed iid alone, never an id, since an id is often the value erased: a retry's `unmatched` echoes the retry's own keys whose iids the record holds.
The permit digest is stored in the erase record for audit and is not judged.
The table must have been declared erasable; otherwise the erase refuses `NotErasable`, and an undefined table refuses `UnknownTable`.
A table dropped since keeps the erasability it was declared with, and its history still reads as of a cut before the drop, so the erase reaches it like any other.
`ISSUER_AND_DESCENDANTS` erases in the issuing database and, through erasure notices, in every database forked from it.
`FAMILY` erases across the lineage from its root or the declared successor of a lost root.
Other issuers receive `Forbidden` for a family erase.
A byte-range predicate names the string and binary ids whose bytes its ranges hold, and resolves to every such entity in any version at or below the latest cut, deleted entities and every valid time included.
It reaches every database forked from the issuer: each resolves the predicate against its own rows, so a fork child's own rows in range are erased too.
A predicate that names no row of a database with a fork child still records an erase, whose scope names every descendant that resolves it.
If the range scan exceeds the 64 MiB read budget, it returns `Overloaded{UnpublishedBytes}`.
The engine rejects reuse of a retry key with a different table or selector.

The lifecycle actions `create`, `drop`, `fork`, `restore`, `bind_source`, `unbind_source`, `suspend` and `resume` are each idempotent under a retry key, and are served by the control plane rather than a database route, as `read_suspension` is.
A create, fork or kept restore whose name another database holds or is moving refuses `NameTaken` with the name; `Forbidden` is kept for authorization.
`create` makes a parked database with its history window, `fork` makes a child at a cut, and `restore` goes back in place, keeping the undone head as a fork when `keep_undone` names one.
A create's `SourceSpec` is bound by the new database's writer before its name binds, so the create exists bound to its source or not at all.
`drop` answers `Dropped` with its legal deadline `unreadable_by_micros`, which the database's first drop recorded: the keepers' witnessed time it was admitted plus the 30-day legal erasure bound, the same on every retry.
`bind_source` binds the database's external source, at an explicit cursor or from upstream's start, replacing the one it runs, and `unbind_source` stops it; both run on the database's writer, waking it.

`serving_scope` authorizes a database read and returns the scope in its directory head.
A hot scope keeps its writer epoch across in-place segment rolls.
Scoped lifecycle requests carry a `ScopeRef` containing the database id and writer epoch.
Replies and receipts carry that reference with its pool and cell in `ServingScope`.

`suspend` is hard: once its receipt is sent, nothing commits to the database until a `resume`, under any writer epoch on any node.
It names a `ServingScope`, the database and the writer epoch a submit's binding and a handoff carry, which is the database's writer epoch or one it ran under before it parked; a later one refuses `Fenced`.
It records the suspension on the database's suspension register before it parks the database, and every wake reads that register before it seals the database `Hot`, so a writer opened while the database is suspended, under an epoch above the suspended one, commits nothing but an erase.
The `SuspensionReceipt` fixes the parked head as `fence_cut`, with its frame digest and the exact seal of the batch holding it, genesis inlined, which verifies with nothing else.
A retry with the same scope and retry key answers the same receipt while `Suspended` and answers `Gone` once `Resuming` retires the scope.
Another suspend while one stands refuses `Suspended{scope, fence_cut}`.
While suspended, submits, SQL writes, Store appends, source ingest and binding changes, history window changes, restores, handoffs and terminal seal orders refuse `Suspended`.
Managed Read, Changes and Submit require a version 8 serving grant and the `x-rtdb-writer-epoch` header.
The requested epoch must match both the grant and the current writer epoch, and the grant must name the current pool and database id.
Reads, retained reads, range batches, changes pages and head confirmations recheck the epoch before they return data or evidence.
A matching scope refuses `Suspended` while the database is suspended.
For `heads`, a scoped confirmation checks the epoch of the selected remote head observation and reads the suspension register before replying.
Read-only `heads` may proceed with the header, and the database continues to serve reads, changes, holds and suspension reads under its own authority.
An erase that names no writer epoch is admitted while suspended, so a legal erasure is never blocked: it commits under the erase authority, carries its own exact seal, and is the only thing that moves the head past `fence_cut`.
An erase that names the suspended epoch is that server's output and refuses `Suspended`.
A suspended writer reads each segment's records as the segment ends, and the segment then drops on its usual schedule, so a suspension never keeps erased plaintext readable longer.
`resume` parks the database again, and clears the suspension once every record past `fence_cut` was so read and is an erase or a custody revocation.
A record that is not pages as it is read and refuses the resume with the fault `rtdb.multi/suspension-non-erase-record`, naming its position; a tail the park cannot read refuses it retryably; either way the suspension stands.
A suspension never blocks the database's obligations: erase passes, custody revocations and destroys, pin, hold and Store-hold expiry, disposal and collection go on under it.
It then clears the suspension and wakes the database under a new writer epoch at that head, which may lie past `fence_cut` by erases alone.
The `ResumptionReceipt` names the suspension it cleared, the successor scope, and `resumed_cut` with its own exact seal, so a verifier holding both seals checks that everything between them is an erase.
The resume retires epochs through the head version it observes after parking, including any wake visible in that head.
A writer-scoped call naming a retired epoch refuses `Gone` with the current scope.
Any other epoch mismatch refuses `WriterEpochStale` with the current database id, writer epoch, pool and cell.
The refusal is definite and the caller can re-resolve the scope and retry under the current epoch.
A `SourceSpec` names its credential in the storage domain's key home and never carries a secret.
Ranked reads use a read of ranked index rows.
Budget reads belong to RTDB's budget surface.

`heads` returns each database's serving scope, recorded cut and its frame digest from one version of the head register.
For an awake database the cut is the end preceding the registered segment.
A parked checkpoint carries the retained genesis and Exact batch seal matched to the cut, or FenceBacked evidence of its certified end.
A retired head receives `CutRetired`.
The read never wakes or attaches a database.
`pool_watch` serves batch paths.

## Server integration

The Flight router matches `Verb::from_descriptor`, binds the authenticated database and principal, then calls `exchange` with that binding, the schema frame, and the remaining input.
Read and Changes bind either the catalog attachment or the pool's reader to the adapter port.
Submit, Handoff, Erase, Hold and Unhold bind a catalog attachment at the node that executes the command.
The node's Erase, Hold and Unhold routes require that attachment's lifecycle port.
The router can register Read separately with `read_exchange` and an authenticated reader from the same route.
The router can register Submit separately with `submit_exchange` and a `SubmitBackend` scoped to the admitted route.
Use `rtdb_adapter_api::codec::Verb::from_frame` (or `verb_from_frame`) to validate the command schema before acquiring the writer binding.
Read returns an explicit log regression and its surviving cut in the existing exchange.
A caller can request the frame digest for that read cut and the original write positions of the returned rows.
The reader obtains both from the same authorized held view, with a genesis anchor for the empty prefix.
A retained digest mismatch requires withdrawing the held view and obtaining the authoritative surviving head.
The router registers Erase with `erase_exchange` and an `EraseBackend` bound to the admitted database; `rtdb_adapter_server::NodeErase` serves it through the database's single erase entry point.
The router registers Hold and Unhold with `hold_exchange` and a `HoldBackend`.
`rtdb_adapter_server::NodeHold` records a history pin from the cursor's batch and releases it on Unhold, using the same principal and hold id to name it.
The pin expires once the folded keeper-witnessed lower bound reaches its `until`.
The router registers Handoff with `handoff_exchange` and a `HandoffBackend`; `rtdb_adapter_server::NodeHandoff` flushes and publishes the departing epoch's head and withdraws its writer, so a submission still bound to that epoch is fenced.
`rtdb_adapter_server::NodeSubmit` resolves each submission as one adapter operation in the database's ordered transaction pipeline, and `rtdb_adapter_server::NodeRead` seeks every requested range by key at one admitted cut, reading only the pages whose key bounds meet it until its page holds its limit, with the read's plaintext view as its delivery fence, the digest of the frame committed at the cut as its evidence, and each row's write position, with the ancestor's database id for a row a fork inherited, as its origin.
The router registers Changes with `changes_exchange` and a `ChangesBackend`; `rtdb_adapter_server::NodeChanges` reads the requested ranges' touches after the cursor at the head, selects them with `select_changes`, and returns a restore's marker for a cursor inside its undone interval.
The server registers Read, Submit, Changes, Handoff, Erase, Hold and Unhold in production.
The node's Flight router binds lifecycle exchanges to the authenticated principal and executes them in its own pool.
Writer redirects stay within the pool.
The `Backend` performs authorization and executes the request through the ordered resolver, exact read path, authorized fold snapshot, durable retention, or fenced handoff port.
For Submit, the transport calls `SubmitBackend::bind_writer` once at admission and passes that `WriterBinding` to every ordered submission.
The binding carries the database id, the log database id and the writer epoch; the backend must check the log and epoch at ordered append and return a typed fence after a handoff supersedes the binding.
The Hold backend receives a `FeedHoldRequest` with the log, retry ID, cursor and history-time deadline already decoded.
It uses `FeedHoldRequest::into_hold` with the admitted database id, authenticated client principal and ordered hold ID to construct the log entry.
The ordered backend scopes retries to the authenticated principal and log and returns the original applied cut.
The handoff backend orders publication of the new writer binding with its reply at the committed cut.
An initial handoff can omit `from_epoch` so the same ordered operation resolves the authenticated current writer.
A supplied epoch is the caller's predecessor fence.
It returns domain refusals as `proto::refusal::Reason`.
Submit supplies the complete batch, including conditions and fallbacks, to the resolver in a single call.
A grouped condition checks every bounded add or every assertion at the same predecessor.
The resolver refuses unavailable or retired group evidence.
A definite false result selects one fallback and discards all tentative counter deltas.
For a data-only program, `lower_data_submit` retains Arrow key and value slices and `resolve_submit` calls the transaction resolver against the confirmed predecessor.
If either branch contains a permit-backed operation, `lower_data_submit` returns `RequiresOrderedControl` so the backend can admit the intact request.
The backend uses `complete_submit` after durable read-back and application or when replaying the retained recorded outcome.
A recorded refusal returns its original cut and cause, which can carry a different history time from the request.
`select_changes` calls the fold's range-selected or first-touch primitive with the snapshot's applied head.
It lowers the requested ranges and caps the group count at the backend's configured maximum.
Supply `FeedValue` for selected point effects to encode a reply with `FeedPage::into_wire`.
`Lineage::feed_restore` decides between `ChangeResponse::Restored` and a page from the snapshot's fold.
A cursor in `[cap, at)` gets `ChangeResponse::Restored`, and a cursor before the cap gets a page through the cap and no further, so the client sees the intact prefix first.
Read the history time and cut identity for `FeedPage::inspected_through` from the same authorized snapshot.
The adapter bounds the in-exchange wait to 30 seconds and asks the backend to observe progress strictly above each pending head.
The final attempt uses the same deadline and returns its covered page.
Publication of the resulting feed page remains subject to the live serving admission checks.
The read backend calls `admit_read_floor` with the table floor map at the applied head that admitted its selected cut.
