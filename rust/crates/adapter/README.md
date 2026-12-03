# RTDB adapter v1

The adapter carries ordered byte-table operations in one Arrow Flight DoExchange.
The versioned descriptor, frame layout, and payloads are defined in [rtdb.adapter.v1.proto](../../proto/rtdb.adapter.v1.proto).
Stored keys and values are Arrow Binary columns.
The IPC decoder borrows each byte span from the received Flight body.
Counters occupy a separate signed i64 column.

| Adapter verb | Store v1 predecessor | Client round trips |
| --- | --- | --- |
| `submit` | Append, validation-only Append, and bounded Append | 1 per submitted batch, including guards and alternatives |
| `read` | Read and Rank | 1 per bounded page or complete streamed selection |
| `changes` | Watch and ChangedKeys | 1 per page, including key ranges, first-touch projection, and bounded long-poll |
| `hold` | VersionHold and its renewal operations | 1 to create, then 0 renewals |
| `handoff` | FenceWriter, ClaimWriter, HandoffWriter, and ReadWriterHandoff | 1 per handoff, including the adopted cut |

The client sends the command schema and request batches without waiting for a response.
A submit exchange can pipeline independent batches.
RTDB resolves a submission before dispatching its successor and returns replies in request order.
An ambiguous write outcome ends the exchange.
A retry carries the same body, explicit time, and principal-scoped retry key in a new exchange.
The ordered resolver owns durable receipt comparison.
The server samples the clock observation used for lead checking at resolution.
An applied receipt carries the exact requested time and the digest of the committed frame.
A write-free validation carries both the requested time and the confirmed cut's history time.

Read, changes, hold, and handoff each send one request and half-close their input.
A streamed read uses one cut for all chunks, and its final successful chunk marks complete coverage.
A changes page advances to its covered position even when selection returns no visible groups.
A restore ends a changes exchange with the position to rebuild at and the marker to resume after.
Feed holds pin the required journal suffix against trimming until history reaches their declared expiry.
Ranked reads use a read of ranked index rows.
Budget reads belong to RTDB's budget surface.

## Server integration

The Flight router matches `Verb::from_descriptor`, binds the authenticated database and principal, then calls `exchange` with that binding, the schema frame, and the remaining input.
The router can register Read separately with `read_exchange` and an authenticated reader from the same route.
The router can register Submit separately with `submit_exchange` and a `SubmitBackend` scoped to the admitted route.
Use `Verb::from_frame` to validate the command schema before acquiring the writer binding.
Read returns an explicit journal regression and its surviving cut in the existing exchange.
A caller can request the frame digest for that read cut and the original write positions of the returned rows.
The reader obtains both from the same authorized held view, with a genesis anchor for the empty prefix.
A fold-backed reader can use `held_cut_evidence` to check the retained digest at the admitted cursor.
A retained digest mismatch requires withdrawing the held view and obtaining the authoritative surviving head.
The `Backend` performs authorization and executes the request through the ordered resolver, exact read path, authorized fold snapshot, durable retention, or fenced handoff port.
For Submit, the transport calls `SubmitBackend::bind_writer` once at admission and passes that `WriterBinding` to every ordered submission.
The backend must check this incarnation and epoch at ordered append and return a typed fence after a handoff supersedes the binding.
The Hold backend receives a `FeedHoldRequest` with the journal, retry ID, cursor and history-time deadline already decoded.
It uses `FeedHoldRequest::into_hold` with the admitted incarnation, authenticated client principal and ordered hold ID to construct the journal entry.
The ordered backend scopes retries to the authenticated principal and journal and returns the original applied cut.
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
Use `ChangeResponse::Restored` when the captured history shows that the request cursor lies between the restored position and the marker within the requested interval.
The cap is the batch position selected by the restore.
Return a page through the cap for a cursor before it, so the client sees the intact prefix first.
Read the history time and cut identity for `FeedPage::inspected_through` from the same authorized snapshot.
The adapter bounds the in-exchange wait to 30 seconds and asks the backend to observe progress strictly above each pending head.
The final attempt uses the same deadline and returns its covered page.
Publication of the resulting feed page remains subject to the live serving admission checks.
The read backend calls `admit_read_floor` with the table floor map at the applied head that admitted its selected cut.
