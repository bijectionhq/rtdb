# Errors and answers

A question about durable state has the answers yes and no, and sometimes nobody could tell.
This page lists each place on the deletion, puncture, close and reply paths where an error becomes an answer, and says why that is right.
It was made on 2026-12-22 by reading the source, and covers the source up to 7e971090af.
The rule below keeps the table complete for four forms. No tool does it for the others.

## The rule

- When a "no" allows a deletion, the question returns three values, so that "unknown" cannot be written as "no".
  Examples are `LossRead`, `SegmentKeyState`, `OrderedHolds` and `Walked`.
- `Refusal::NotFound` says only that a log refused.
  `DatabaseLog::head` and `observe_head` give it for one reason, a register that was read and is empty, and `rtdb_log::no_head` carries that answer on.
- An error may stand for an answer only where that answer does less: it keeps the data, waits, refuses, or leaves something out of a reply.

[error-as-answer](../../verification/rtdb/shells/error-as-answer.json) forbids four forms, outside the files judged below:

- `.ok().flatten()`, which tells an unread thing as absent, in every crate.
- An arm that turns `NotFound` into `true` or `false`, in every crate.
- `.await` followed by `.ok()`, `unwrap_or` or `unwrap_or_default`, and `if let Ok(..)` over an awaited read, in every crate. They drop an error, or a wait that did not end, without a word.
- `serde(default)` in the crates that store records. A field that is missing then reads as a value that nobody wrote. An `Option` needs no default, and a field that is left out when it is empty says so with `skip_serializing_if`.

`erase_ledger::failed_read::FailedRead` is the one place that says of an error whether the thing is absent, lost for good, or not known.
A new error is not known until somebody lists it there.
The other forms are too common for a text rule.
A new one gets a row here.

## The answer to a request

`rtdb_value::outcome::Outcome` is the one reading of a reply: decided, refused for good, of unknown fate, or transient.
`Anomaly::fate_after_send` reads an error as the reply to a send, and `Anomaly::fate` reads it as the end of a request.
`bind`, `map_refusal`, `retry_boundary` and `redact_for_audience` keep the fate, which `RTDB.Core.Outcome` states.
[Storage outcomes](storage-outcomes.md) states the four classes that a caller reads from it.

These read a reply by it:

- `session/src/connection/write_retry.rs`, the retry of a SQL write under its key.
- `cell/src/control/act_sends.rs`, the sends of one lifecycle act to the nodes of a pool.
- `lineage/src/lineage/hold_fence/gate.rs` `gate_error`, the refusal of an append whose renewal failed.
- `adapter-server/src/admin/cell_operator.rs` `edit_refusal`, the effect of a refused operator edit.

These do not, each for its reason:

- `writer/src/pipeline/writer/recovery/failure.rs` says what the log may hold of a batch.
  It makes the fact that a reply carries and reads no retry advice, and the contracts in Verus `retained_watch_ack` say that a batch the log may hold is never answered as refused.
- `adapter-server/src/protocol/status/effect.rs` answers for every attempt under a key, also before the hand-off, from the verb and the wire reason.
  A test holds its table of reasons to `fate_after_send`.
- `cell/src/control.rs` `read` and `fold-persisted/src/durable_roots/fetch.rs` repeat a read, which has no effect.
- `cell/src/control.rs` `genesis_databases` and `cell/src/lifecycle/seats/parking.rs` `seal_cut_root` read what is recorded before each pass, so an unknown outcome is settled by the next pass and does not end them.
- `blob/src/error.rs` `is_unknown_write` tells what a storage provider's answer leaves open.
  It names every kind of error. A worker that stopped (`Task`) leaves its request open, and only `Unsent` says that none left.

## Verdicts

- **fixed**: it was wrong, and the commit or the reason says what it is now.
- **safe**: the error takes the direction that does less.
- **cannot fail**: the error has only the meaning that the code gives it, or there is no error.

Paths are under `rust/crates`.
A row can name several functions that ask one question.


### Fixed

| File | Where | Form | Question | Verdict | Why |
| --- | --- | --- | --- | --- | --- |
| `log/src/refusal.rs` | `no_head` | `NotFound` as an answer | Is there a database here? | fixed | Only a register that was read and is empty says so (`UNKNOWN_DATABASE`). A log that answers `NotFound` says only that it refused. |
| `erasure/src/passes/owed_erase.rs` | `named_erases` | `.ok().flatten()` | What of a damaged ledger entry still opens? | fixed | Only an entry lost for good is recorded without its names. A read that can succeed later ends the pass, which runs again. A stopped task, a damaged key home and an entry of another build are such reads, although all are faults (`FailedRead`). |
| `log/src/database_scope.rs` | `read_loss`, `lost_end`, `loss_chain` | `Err(NotFound) => Ok(None)` | Was this database lost? | fixed | Three answers: lost, not lost, no head. "Not lost" skips the release of the predecessor's roots, so no head refuses. |
| `writer/src/pipeline/writer/submission.rs` | the archiving task | ended task as "archived" | Did the archive of the seal packs finish? | fixed | A task that stops without an answer is a failed archive (043a3ab5f5). |
| `writer/src/pipeline/writer.rs` | `reload_writer_fold` | `unwrap_or(false)` | Does this entry change trust? | fixed | An entry that does not decode reloads the fold. |
| `cell/src/head_access.rs` | `read_feed_head` | birth `.ok()` | Was this database forked? | fixed | An unreadable birth refuses the read (6c82e864ff). |
| `pool-feed/src/lib.rs` | `decode_advances` | birth `.ok()` | Was this database forked? | fixed | The error stays with the entry until the entry is selected, then refuses it (6c82e864ff). |
| `adapter-server/src/cell/heads/route.rs` | `serving_scope`, `admitted_here` | `.is_ok()` | Does this pool admit the caller? | fixed | Only a `Forbidden` refusal says no. Any other error reaches the caller (b0184bea40). |
| `adapter-server/src/cell/lifecycle/hosted.rs` | `render_discard` | `Err(_) => RetiredUnborn` | Was the discarded child ever born? | fixed | The receipt carries `ForkDiscardFence` as its type (e0e2b05717). |
| `adapter-server/src/cell/lifecycle/reads.rs` | `resolve_name_for_db` | `if let Ok` | Which name does policy judge? | fixed | No lifecycle decision judges a name. It is deleted. |
| `cell/src/decide.rs` | `owner_ended` | `Err(NotFound) => Ok(())` | Does the owner of a moving database hold nothing? | fixed | No production code called it. It is deleted (8299d41876). |
| `log/src/database_scope/keeper_release.rs` | `keeps_segments_in_this_pool` | `Err(NotFound) => Ok(false)` | Did the database leave segments on this pool's keepers? | fixed | A register without a head refuses, so the pool keeps its hold. |
| `writer/src/record_protection.rs` | the two opens of a puncture | failed open as "no marker" | Is this record a restore marker? | fixed | Only a record that opened as a plain commitment is none (a56a1ac5ec). |
| `value/src/error.rs` | the readers of `is_gone` | refusal as "gone" | Has this database ended? | fixed | Only its ended head says so (a33f460880, f60a461138). |
| `reclaim-ledger/src/seal_archive.rs` | `last_time` | `if let Ok(Some(..))` | When was the last frame of this pack written? | fixed | A frame of an unknown kind hides the time, and the pack stays (ad437b4388). |
| `erasure/src/passes/erasure.rs`, `collection.rs` | `follow_successors`, `visit_catalog_objects` | missing object skipped | Was everything walked? | fixed | The walk is `Gapped` and permits no deletion (d045a03f5f). |
| `maintenance/src/jobs/domain.rs` | `root_registered` | `Err(NotFound) => None` | Does the register still name this root? | fixed | "No" only when the register was read and names another root (d045a03f5f). |
| `erase-ledger/src/erase_ledger.rs` | `had_a_mark` | `Ok(_) \| Err(_) => {}` | Had this ledger a masking mark once? | fixed | Only an entry that is gone shows nothing. Any other failed read refuses, also a damaged entry, because its number is not known. |
| `cell/src/lifecycle/seats/terminal.rs` | `can_pass` | kind of the error alone | Can anybody still tell which counters a dropped database owes? | fixed | A damaged key home has the kind of a damaged object, and an operator can repair it. `FailedRead` tells the two apart, and the refusal names the statement that ends the database without a count. A fault of the erase ledger is not known either, since it can be an object of a newer build. |
| `cell/src/lifecycle/pool_heads.rs`, `seats/wake.rs` | `unparkable`, `Act::Read` | `None` from `lost_entry` | Can any writer open over this erase ledger? | fixed | An entry that cannot be read under a mark at no position had counted as a whole ledger. A wake then sealed a head that no writer could open and no drop could end. |
| `erase-ledger/src/erase_ledger.rs` | `standing`, `close` | only the number of entries | Was the mark of this ended database lost? | fixed | Both ask `had_a_mark` now. A mark that was lost and opened again had been closed at no position, which hid the loss. |
| `erase-ledger/src/failed_read.rs` | `FailedRead::of` | kind of the error alone | Is the thing lost? | fixed | A listing that broke off has the kind of a damaged object and its own code now. `Regressed` compares with what one process saw. Neither is a loss. |
| `azure/src/blob_store.rs` | `is_missing_blob` | `BlobArchived` | Is the blob missing? | fixed | An archived blob exists. It is an unavailable provider now. |
| `gcs/src/blob_store.rs`, `azure/src/blob_store.rs` | `refusal_text` | `text().await.unwrap_or_default()` | Is the object missing, or its bucket? | fixed | Only the text of a `404` tells the two apart. One that was not read had counted as a missing object. It is an unavailable provider now. |
| `cell-records`, `catalog`, `keys`, `erase-ledger`, `fold-persisted`, `history` | stored records | `serde(default)` | What does a missing field say? | fixed | Refused, unless the field is an `Option`: a missing one still reads as `None`. A route name without its generation had read as generation one, a sweep without `incomplete` as a whole one, a cold manifest without `max_through` as older than every fork, and a claim without its binding as unbound. |

### Head, loss and birth reads: `log`

| File | Where | Form | Question | Verdict | Why |
| --- | --- | --- | --- | --- | --- |
| `log/src/database_scope.rs` | `read_loss` | `LostEnd::checked` is an error | Does this checked head declare a loss with a successor? | cannot fail | "No" is its only error. |
| `log/src/database_scope.rs` | `authorize_pre_barrier_retirement` | `Err(_) => Ok(None)` | May this key retire before the barrier? | safe | No authorization. The key stays. |
| `log/src/database_scope.rs` | `resume_seat_at` | `if let Ok`, `unwrap_or(false)` | Did the resume land although its reply was lost? | safe | Only a head that shows the prepared resume says yes. Otherwise the send's own unknown outcome stands. |
| `log/src/database_scope/keeper_release.rs` | `ask_empty`, `keeps_segments_in_this_pool` | `MemberAbsence::Silent`, `Err(_) => Ok(true)` | Does this keeper hold nothing? | safe | Silence leaves a duty outstanding unless an operator recorded that store destroyed. A replacement must authenticate its own store. |
| `log/src/segment_log/commitment.rs` | `birth_evidence` | `from_batch(..).ok()` | Is the first frame a birth? | safe | Runs only on a log without scoped registers. A production log has them and returns before this line, where a birth that does not decode is `Corrupted`. |
| `log/src/scoped_head.rs` | `seal_read_head` | `try_with(..).ok()` | Did this task already read the head? | cannot fail | The error means "outside such a task". An ordinary read follows. |
| `log/src/scoped_head/annex_records.rs` | `keep_votes` | `Err(Denied) => absent` | Which votes are recorded? | safe | The write that follows is conditional on absence, so it cannot replace recorded votes. |
| `log/src/held_votes.rs` | `kept_votes` | `.ok().flatten()` | Which votes were kept? | safe | Kept votes only add evidence. Without them the keepers are asked. |
| `log/src/memory.rs` | `note` | `Err(Denied)` | Can this register be read? | safe | Answers `Unread`. |
| `log/src/seat.rs` | `settle_live` | `if let Ok`, `Err(_) => Fence` | May the live segment be settled without a fence? | safe | Without a witness or a deadline the segment is fenced. |
| `log/src/seat.rs` | `install_settled` | `Err(_) => None` | Is there a settled end to install? | safe | Nothing is installed. The fence path settles. |
| `log/src/seat.rs` | `settlement_agrees` | `Err(_) => Unread` | Does the settlement agree? | safe | `Unread` is its own answer. |
| `log/src/seat.rs` | `append_with_ceiling_stand`, `install_rolled` | `.is_err()` | Did the roll or the registration succeed? | safe | The seat is fenced or the original expiry is returned. |
| `log/src/seat.rs` | `has_head_lease`, `room`, `needs_reseal`, `reseal_forced`, `crowded` | `let Ok(..) = try_read()` | Is there a lease, room or crowding? | safe | "No" only skips optional work or takes the slow path. |
| `log/src/unread.rs` | `chain_answer`, `uncovered_extent` | `Err(_) => Undecided` | Is this range covered? | safe | `Undecided` is its own answer. A give-up needs a proof from each keeper. |
| `log/src/unread.rs` | `open_recorded` | `Err(_) => Closed` | Does the recorded evidence open? | safe | `Closed` proves nothing. The range keeps its disposal open. |
| `log/src/fence_backed.rs` | `checkpoint_for`, `verify` | `.ok()?` | Does the fence back this checkpoint? | safe | No checkpoint is made. |
| `log/src/segment_log.rs` | `step`, `group` | `.is_ok()` | Did this keeper's answer join the group? | safe | An answer that does not join is not counted for the quorum. |
| `log/src/time.rs` | `consume` | `.ok()?` | Is there a witnessed time? | safe | No time. Whoever needs one waits. |
| `log/src/head_annex.rs`, `held_votes.rs`, `terminal_memo.rs`, `head_annex/standing.rs`, `segment_log/commitment.rs` | the decoders | `.ok()?` | What do these bytes say? | safe | `None` is `Corrupted` or a refusal at the caller. For a standing it is an unreadable standing, which refuses. |
| `log/src/database_scope.rs` | `segment_at_base` | `Err(NotFound, Punctured or Lapsed) => None` | Can this segment still be opened? | safe | The caller drops nothing by it. It only settles a drop whose key is already tombstoned. |
| `log/src/database_scope.rs` | `reconcile_segment_drop` | `Pending => None` | Is the segment key gone in both regions? | safe | The drop stays pending. |

### Deletion and reclamation evidence: `erase-ledger`, `keys`, `unit-store`

| File | Where | Form | Question | Verdict | Why |
| --- | --- | --- | --- | --- | --- |
| `erase-ledger/src/erase_ledger.rs` | `read` | absent mark as default | What did the ledger mask? | safe | Absence is a ledger never written. A ledger with entries must open, else the read refuses. Errors propagate. |
| `erase-ledger/src/retirement.rs` | `elapsed` | `.is_ok_and` | Has the time of this erase elapsed? | safe | "No" keeps the entry. |
| `erase-ledger/src/retirement.rs` | `generations` | absent head as default | Which generations were retired? | cannot fail | Absence comes from the register. Errors propagate. |
| `erase-ledger/src/purge_archive.rs` | `is_settled` | `.is_ok()` | Does this archive settle the purge? | safe | "No" keeps the data. |
| `keys/src/keyrings.rs` | `swap_closed_through` | `Err(NotFound or Punctured) => 0` | Up to where is the ring closed? | safe | The swap goes on only at or above a floor, and 0 is below each. Other errors propagate. |
| `keys/src/family_head.rs`, `family_head/recovery/family_state.rs` | `open_witnessed`, `committed_state` | `Err(_) => recovery` | Can the local copy be read? | safe | The recovery copy is checked against the same witness. |
| `keys/src/family_head/recovery.rs` | `ship_regional` | `.is_ok_and` | Is the shipped record the same? | safe | "No" faults. |
| `keys/src/family_head/recovery.rs` | `admit_restore` | `database(member).is_ok()` | Is the new member already in the cut? | cannot fail | The cut is verified. The lookup's only error is "not a member". |
| `keys/src/family_head/recovery/witness/tenure.rs`, `image.rs` | `record`, `check` | `.is_ok()` | Does the evidence prove the tenure or the ceilings? | safe | "No" refuses. |
| `keys/src/family_head/recovery/cose.rs`, `family_state.rs`, `image.rs` | the decoders | `.ok()?` | What do these bytes say? | safe | `None` refuses the record. |
| `unit-store/src/publication.rs` | `publish_fork_staged` | `.is_err()` | Was the allocation recorded? | safe | The upload is cancelled and the error is returned. |
| `unit-store/src/unit_name.rs` | `is_unit` | `.is_ok_and` | Is this key a sealed unit? | safe | An unknown key is none. The unit paths then refuse it. |
| `unit-store/src/retirement.rs` | `read` | `restore(..)` is `None` | Is this name retired? | safe | `ConflictingObject`, an error. |
| `unit-store/src/unit_store.rs`, `plaintext_cache.rs`, `page_view.rs`, `cache.rs` | scan window, `spill`, page bounds | `.ok()`, `let Ok` | Is there a cached or a wider read? | safe | The direct read follows. |
| `erase-ledger/src/erase_ledger.rs` | `MaskingMarks::standing` | absent mark as `Lost` | Did the ended database ever erase? | safe | An absent mark is open only if a listing after it, and a second read, show no entry. |
| `erase-ledger/src/erase_ledger.rs` | `active_erases` | two codes as `short` | Does the ledger hold every entry that its mark covers? | safe | `short` is its own answer. A listing error is returned. |

### Writer: append, close, checkpoint and restore

| File | Where | Form | Question | Verdict | Why |
| --- | --- | --- | --- | --- | --- |
| `writer/src/recovery.rs` | `walk_through_mode` | `Err(NotFound, Punctured or Lapsed)` | Is the genesis readable? | safe | `GENESIS_MISSING`, an error. |
| `writer/src/recovery.rs` | `kept` | `Lapsed or Punctured`, `NotFound` | May a seal replace the head? | safe | A tombstone alone allows no seal over uncovered records. `NotFound` from a quorum is `SEGMENT_FORGOTTEN`, an error. Any other refusal is returned. |
| `writer/src/recovery.rs` | `check_fenced_image` | `.is_err()` | Does the fence admit this image? | safe | The image is refused. |
| `writer/src/pipeline.rs` | `persist_census_snapshot_leased` | `let _` | Is the unsent record's log-tail claim withdrawn? | safe | Best effort. A claim that stays holds more, not less. |
| `writer/src/pipeline.rs` | `publish_exact_mirror`, `raised_restorable_floor` | `.ok()?`, `if let Ok` | Is there a newer mirror or floor to show? | safe | The earlier one stays. |
| `writer/src/pipeline/cut_evidence.rs` | `commit_shown`, `recent_frame`, `keep_packs` | `Err(_) => None` | Does the held evidence show the commit? | safe | More evidence is fetched, or none is shown. |
| `writer/src/pipeline/kept_evidence.rs` | `floor_raised` | `let Ok(Some(..)) else return` | How much evidence may go? | safe | All of it stays. |
| `writer/src/pipeline/erasure.rs` | `due_report` | `Err(_) => true` | Is collection pending? | safe | Pending. |
| `writer/src/pipeline/erasure.rs` | `report_due`, `resolve_after_burst` | `let Ok else return` | Is this still the writer? | safe | Nothing is reported or resolved. |
| `writer/src/pipeline/erasure/adoption.rs` | `admit_unit_bindings` | `Err(_) => unavailable` | Can this birth be read? | safe | Recorded as its own answer, `unavailable_births`. |
| `writer/src/pipeline/flush.rs` | `advance` | `.is_err()` | Is the basis checkpoint proved? | safe | The sweep is refused. |
| `writer/src/pipeline/flush.rs` | `prepare`, `resident` | `published_table(..).ok()` | When was this table last erased? | safe | The table is not registered. The catalog step refuses the publication, and both reads compare the same way. |
| `writer/src/pipeline/flush.rs` | `job_root`, `job_root_leased` | `.ok()?` | Is there a root to build on? | safe | No job is prepared. |
| `writer/src/pipeline/fork.rs` | `still_applies` | `let Ok else false` | Does the scan still apply? | safe | It is scanned again. |
| `writer/src/pipeline/fork/boundary.rs` | `published_boundary` | `.is_err()` | Is the boundary proved? | safe | The boundary is refused. |
| `writer/src/pipeline/fresh.rs`, `writer/confirmed.rs` | `confirm_leased`, `confirmed_prefix`, `capture` | `is_err()`, `Err(_) => None` | Is the lease enough for this read? | safe | A keeper round follows. |
| `writer/src/pipeline/park.rs` | `park_cold_with`, `fence_for_move` | `.is_ok()` | Did the park or the fence succeed? | safe | The result itself is returned. |
| `writer/src/pipeline/replay.rs` | `refresh_as` | `holds_segment(..).ok().flatten()` | Does the seat still hold the segment? | safe | The writer withdraws. |
| `writer/src/pipeline/replay.rs` | `leased_receipts`, `missed_prefix` | `.ok()?` | Is there a leased prefix? | safe | The confirmed read follows. |
| `writer/src/pipeline/restore.rs` | `expose_appended_stamp` | `.is_err()` | Is the stamp sealed? | safe | Refused. |
| `writer/src/pipeline/seat.rs` | `roll_for` | `Err(_) => Fenced` | Is the seat current? | safe | Fenced. |
| `writer/src/pipeline/sequencer.rs` | `issue` | `Err(_) => Inside` | Is the time inside the window? | safe | The grant has no time. `acquire_for_member` requires one as well, so the grant is refused. |
| `writer/src/pipeline/suspension.rs` | `read_suspended` | `Err(_) => Unread` | Can the suspended records be read? | safe | `Unread` is its own answer: it keeps a rolled segment, and a park refuses over it. |
| `writer/src/pipeline/log_pressure.rs`, `bound_reclaim.rs`, `bound_seed.rs`, `expiry/owner.rs` | log_relief and the delays | `.ok()?`, `.is_err()` | Is there work to schedule? | safe | No work is scheduled. |
| `writer/src/pipeline/fences.rs` | `fence_enrollment_basis` | `.ok()?` | Is there a basis to enrol at? | safe | Enrolment is refused. |
| `writer/src/pipeline/writer.rs` | `can_use_append_witness`, `prepare`, `witness` | `.is_ok()`, `.ok()` | May this witness admit the request? | safe | Not admitted by it. A round follows. |
| `writer/src/pipeline/writer.rs` | `tell` | `.is_ok()` | Is this still the writer? | safe | The mark is still required. |
| `writer/src/pipeline/writer.rs` | `settle_on_exit` | `is_err() => Ok(())` | Does this exit owe a settlement? | safe | A deposed writer owes none. Its successor settles from the log. |
| `writer/src/pipeline/writer.rs` | `places_version` | `.is_ok_and` | Is the version at its position? | safe | The append is refused. |
| `writer/src/pipeline/writer.rs` | `publish_snapshot`, `relieve_log`, `start_cut_for`, `finish_cut`, `commit`, `run` | `let Ok else` | Is the prefix settled? | safe | The step waits for the next pass. A failed read of terminal revocations keeps the last ones and reads again. |
| `writer/src/pipeline/writer/decisions.rs` | `try_parallel_adapter_wave`, `decide_group`, `build_repair` | `let Ok else` | May the fast path decide this? | safe | The ordinary path decides it. |
| `writer/src/pipeline/writer/decisions.rs` | `resolve_reads` | `transpose()?.unwrap_or(false)` | Is a deadline read needed? | cannot fail | The error propagates first. The default covers a database without deadlines. |
| `writer/src/pipeline/writer/submission.rs` | `fill`, `start_pending`, `prepare_rewound` | `.ok()` | Is there a prefetched snapshot? | safe | The decision reads its own. |
| `writer/src/pipeline/writer/firing_sources.rs` | `owner_order` | `let Ok else None` | Which owner order does the firing carry? | safe | It gets no such label, and the request itself is refused where it is decoded. |
| `writer/src/pipeline/writer/revocations.rs` | `bind`, `next` | `.ok()`, `if let Ok` | Is the observation already applied? | safe | The observation is returned to be applied. |
| `writer/src/pipeline/writer/stages.rs`, `writer/recovery.rs` | `awaits`, `begin_write_recovery` | `.is_ok_and`, `.ok()?` | Does a reply wait for this end? | safe | Recovery decides, and the outcome stays unknown. |
| `writer/src/pipeline/adapter_submit.rs` | `erased_decision` | `.ok()?` | Is there evidence beside the position? | safe | The position alone is the answer. |
| `writer/src/due.rs` | `decode_invitation` | `try_into().ok()` | Does the invitation name a claim? | safe | `after_erase_payload` refuses with `extension_required`. |
| `writer/src/pipeline/backup.rs` | `refuse_pin_request` | `Ok(true)` before the writer is confirmed | Is the refusal final for the pins of this request? | safe | It may answer yes from a writer that was deposed. `settled_effect` treats that yes like a writer it cannot reach: the request was not applied, and a pin that is armed elsewhere stays until its own time. |
| `writer/src/pipeline.rs` | the other setters | "already set" without a write | Does the register already hold this value? | fixed | `HoldFeed` and `SetHistoryWindow` confirm the writer first (8d0551d79a). The history window, census edit, raised floor, released pin, pinned feed and restore did so before. |
| `writer/src/pipeline/seat.rs` | the preload of the own ledgers | `MASKING_MARK_MISSING => Ok(false)` | Are the own ledgers loaded? | safe | Not loaded. The writer puts the mark back after its prefix is installed, and every reader refuses until then. |

### Cell: birth, drop, move, park and recovery

| File | Where | Form | Question | Verdict | Why |
| --- | --- | --- | --- | --- | --- |
| `cell/src/disposal.rs` | `ordered_holds` | `Err(_) => Unknown` | Does a hold stand before this disposal? | safe | `Unknown` is its own answer and waits. |
| `cell/src/lifecycle/node_heads.rs` | `apply_seal` | `unwrap_or(false)` | May the seal be sent again? | safe | The first error is returned. |
| `cell/src/lifecycle/pool_heads.rs` | `corroborated_batch`, `disputed_tails` | `.ok()?`, `.ok().flatten()` | Which batch shows the end? | safe | A batch is only a hint. The drop needs a fence quorum, else it is refused and can be sent again. |
| `cell/src/lifecycle/incident.rs` | `left_at`, `continues_held` | `.ok()`, `.is_ok()` | Did the log leave the disputed segment? | safe | A failed check proves nothing, so the quarantine stays. |
| `cell/src/lifecycle/region_recovery/barrier.rs` | `reusable` | `.is_ok()` | Can this barrier be used again? | safe | A new one is reserved. |
| `cell/src/lifecycle/seats/fork.rs` | `prepare_fork` | `.is_err()` | Was the parent edge closed? | safe | The edge stays and its timer closes it. It keeps more. |
| `cell/src/lifecycle/seats/fork.rs` | `verify_fork_log_cut_at` | `.is_ok()` | Is the cut sealed? | safe | The fork is refused. |
| `cell/src/lifecycle/seats/parking.rs` | `holds_last_root` | `Err(_) => last` | Is the last root still held? | safe | The earlier answer stays. |
| `cell/src/lifecycle/seats/restore.rs` | `reconcile_restored_row_deadlines` | `from_head(..).is_ok()` | May listed timers be cleared? | safe | An empty list clears nothing. |
| `cell/src/lifecycle/seats/birth.rs`, `acts/birth.rs` | `born`, `attach_under_turn` | absent birth as empty bytes | Does the head carry a birth? | safe | Absence comes from the head register, and errors propagate. The reply then carries no birth. |
| `cell/src/lifecycle/acts.rs`, `acts/on_writer.rs`, `acts/wake.rs` | `seal`, writer and wake steps | `.is_err()` | Did the step succeed? | safe | The seat or the turn is given back, and the same error is returned. |
| `cell/src/lifecycle/desk/admission.rs` | `with_receipt` | `if let Ok(Some(..))` | Did a concurrent retry finish? | safe | The unknown outcome stands. |
| `cell/src/lifecycle/desk/genesis.rs` | `validate_all` | `.is_ok()` | Do the ceilings fit the grants? | safe | Refused. |
| `cell/src/lifecycle/copy_export.rs` | `claim`, `copy_export` | `.is_err()` | Is the export current? | safe | Refused. |
| `cell/src/head_access.rs` | `verified_exact` | `.is_ok_and` | Does the seal hold the position? | safe | No exact evidence is given. |
| `cell/src/head_access/footprint.rs` | `measure`, `retained_footprint` | `Lower`, `.ok().flatten()` | How many bytes does it retain? | safe | Answers a lower bound, or `Unknown`. |
| `cell/src/agent.rs`, `peer/image_holders.rs`, `pool_reads.rs` | `writer_peer`, `holder`, `peer_of` | `.ok()?`, `Unknown` | Who writes this database? | safe | `Unknown` is its own answer. No redirect is given. |
| `cell/src/peer/image_holders.rs` | `refresh_park` | timeout as an empty list | Who can refresh the image? | safe | With no candidate the refresh is refused. |
| `cell/src/agent/residency.rs` | `departed_wake` | `let Ok(..) = ..? else` | Is the name bound? | cannot fail | The inner error is the typed refusal of the register. Read errors propagate. |
| `cell/src/agent.rs`, `agent/residency.rs` | `run_idle_reclamation`, `maintain_held` | `let Ok else continue` | Is there a witnessed time? | safe | Nothing is reclaimed. |
| `cell/src/control/reclamation.rs` | `next_reclamation_wait`, `reclamation_leader_authority`, `reclaim_cell_step` | `let Ok else` | Is this node the leader, and is there a witness? | safe | It does not lead, or another keeper is asked. |
| `cell/src/control/store_admission.rs` | `keeper_witness` | `let Ok` | Is there a witness? | safe | Another answer is used, or none. |
| `cell/src/node_dues.rs` | `fire_after_erase`, `fire_hold_fence_close` | `.is_err()` | Did the park succeed? | safe | The due stays and fires again. |
| `cell/src/pool_reads/family.rs` | `decode` | `.ok()?` | Which members does the cursor name? | safe | The cursor is refused. |
| `cell/src/edge/ingress.rs` | `offer`, `offer_to` | `Err(_) => next` | Does this node take the connection? | safe | The next node is asked. None means `NO_NODE`. |
| `cell-membership/src/membership/agent.rs` | `renew_once` | `Err(_) => ConflictAbsent` | Does the membership record still stand? | safe | The node counts itself lapsed and serves nothing until it rejoins. |
| `cell-membership/src/membership.rs` | `resolve_named_writer` | `?.ok()??` | Who is this member? | safe | No redirect is given. |
| `cell/src/lifecycle/seats.rs`, `pool_heads.rs` | `observe`, `read`, `read_for_attach` | `Err(NotFound) => Ok(None)` | Is there a head? | cannot fail | `DatabaseLog::head` gives `NotFound` only for a register that was read and is empty. |
| `cell/src/lifecycle/seats/restore.rs` | the replay of a recorded restore | `Err(NotFound) => false` | Does this pool still serve the database? | safe | No timer is reconciled for a database without a head. |
| `cell/src/node_dues.rs` | `drive_frame_drops`, `due_place` | `Err(NotFound) => Ok(..)` | Is there a head to act on? | safe | Without a head there is nothing to park or move. The due then reads the head itself before it acts. |
| `cell/src/control/fence_recovery.rs` | `observed_homes`, `ask_writer` | `Err(NotFound or RetiredUnborn) => None` | Is this database a home of the fence? | cannot fail | The register was read and holds no head. Any other refusal ends the recovery. |
| `cell/src/control/fence_recovery.rs` | `observed_homes` | a damaged head as no home | Is this database a home of the fence? | safe | The head was read and serves nothing. The census names it, and a lineage that may have its ledger there is refused. A head that nobody could read ends the recovery. |
| `cell/src/head_access.rs` | the fence enrolment list | `Err(NotFound) => false` | Was the database disposed of? | safe | Not disposed, so its enrolment stays. |
| `cell/src/head_access.rs`, `head_access/row_deadlines.rs` | `read_feed_head`, `moved_from`, `row_deadline_read` | `Err(NotFound) => Ok(None)` | Does this pool hold the database? | cannot fail | The register was read and holds no head. |
| `cell/src/lifecycle/acts/birth.rs` | `refused_fork` | `Ok(false) or Err(_) => refused` | Can no fork exist under this id any more? | safe | The first refusal stands. "Spent" is said only after the id is read as spent or its head slot is fenced. |
| `cell/src/lifecycle/pool_heads.rs` | `birth_slot` | `Err(NotFound) => Free` | What does the head slot hold? | cannot fail | The register was read and is empty. A fenced slot has its own answer. |
| `cell/src/lifecycle/region_recovery/barrier.rs` | `unborn` | `Err(NotFound) => true` | Was nothing born under this birth record? | cannot fail | The register was read and is empty. A birth creates the head slot and nothing deletes one, so an empty slot in the pool of the birth had no database. A denied, busy, unreachable or malformed read has another refusal and stops the barrier. |
| `cell/src/head_access.rs` | `served` | `Err(NotFound) => Absent` | Does the database serve here? | cannot fail | The register was read and is empty. The caller answers `Gone`. |
| `cell/src/lifecycle/node_heads.rs`, `acts/terminal.rs`, `acts/restoration.rs` | `basis_view`, `loss_standing`, `settle_hidden_restore` | `REFUSED_BUSY` as a branch | Does a pending restore hide the head? | safe | The restore is settled, or its basis is read. The act then reads the head again, and other errors propagate or are met there. |
| `cell/src/control.rs` | the order `Drop` | `REFUSED_BUSY` as an ordinary scope | Is the head quarantined? | safe | A pending restore hides the head, and no quarantined head carries one. The act compares the scope with the head that it finds under its turn. |
| `cell/src/lifecycle/desk/admission.rs` | `freeze_for_drop` | `Suspended` as the fence | Is the database frozen already? | safe | Only a refusal that carries the epoch and the fence counts. The Drop compares both with the head again. |
| `cell-records/src/standing/mod.rs` | `SuspensionId::admit_resume` | another epoch as `Gone` | Did the named suspension end for good? | fixed | `Gone` is said only of an epoch that a resume or a restore retired. Before, every other epoch than the standing one was `Gone`. Now it is `Suspended` with the epoch that stands. |
| `cell/src/lifecycle/desk/operations.rs` | `not_carried` | five refusals as a question | Must this move stay refused? | safe | The source judges its standing under the turn and records the refusal first. Otherwise the first error is returned. |
| `cell/src/agent/key_watch.rs` | `look_at_key`, `leave_without_key` | `.is_ok()`, `Err(_)` | Can this node, or its successor, read the segment key? | safe | The seat is given up only when the successor proved that it can. |
| `cell-records/src/records/names.rs` | `bound_database` | a name without a binding as "ended" | Did the database of this name end? | fixed | An operator's drop in a birth, before the name was bound, answered `Done` over a live database. `gone_answer` asks for the End or for the absence of the birth record. |
| `cell/src/pool_reads.rs` | `admit` | a name that this pool does not bind as "gone" | Is the database gone? | fixed | The name can have moved or be not bound yet. An admitted caller hears `Moved` or a retry, and anybody else hears what an unknown name is told. |
| `cell/src/head_evidence.rs`, `head_access.rs`, `head_access/row_deadlines.rs` | `told`, `headless` | a missing route, name or head as "gone" | Did it end? | fixed | `NameGone::UnderWay` while the birth record stands. A caller asks again. |
| `writer/src/pipeline/grant.rs`, `cell/src/lifecycle/seats/parking.rs`, `acts/suspension.rs` | `retired_suspension` | a retired epoch as "gone" | Does the database live? | fixed | The refusal carries the scope in force. |
| `cell/src/control/fence_recovery.rs` | `homes`, `census_enrollments`, `standings` | another pool in the route as "no home" | Is this member born, and does a writer hold its fences? | fixed | Only the head says so. A move writes its head before its route, so a member in a move was recorded as unborn and its directory was left out. |
| `cell/src/node_dues.rs` | `after_erase_owed` | absent ledger entry as "nothing owed" | Does the erase still owe a router retirement? | fixed | Only a retired entry owes none (`ledger_says`). Before, an entry that was not shown settled the due for good, and a retired one kept it for ever. |
| `cell/src/node_dues.rs` | `run_app_due` | `Done` for work that nobody ran | Did the application's due run? | fixed | No application is mounted, so a due of one is refused and stays. |
| `cell/src/lifecycle/region_recovery/enrollment.rs` | `check` | `Err(_) => Unreachable` | Does this cell still have the writer generation? | safe | The write is refused, and its outcome is not claimed. |

### Cell records and timers

| File | Where | Form | Question | Verdict | Why |
| --- | --- | --- | --- | --- | --- |
| `cell-records/src/records.rs`, `records/drop.rs` | the delete settlements | `Err(_) => OUTCOME_UNKNOWN` | Did the delete land? | safe | The outcome stays unknown. |
| `cell-records/src/records.rs` | `retire_membership` | `parse().ok()` | Which version does this key name? | safe | The key is kept. |
| `cell-records/src/records.rs` | `scan_member_advertisements` | `.is_ok_and` | Is this a canonical member key? | safe | The scan does not call itself exhaustive. |
| `cell-records/src/records.rs` | `named_databases` | `try_parse(..).ok()` | Which databases have a name? | cannot fail | Only this module writes the keys, with a database id. |
| `cell-records/src/records/authority_cut.rs` | `open_authority_epoch` | `.is_ok()` | Did this node begin the cut? | safe | The register is read again, then `unavailable`. |
| `cell-records/src/records/principal_receipt_births.rs`, `receipt_reclamation.rs` | `authority_matches`, `receipt_authority_matches` | `.is_ok_and` | Is the authority still the same? | safe | "No" stops the sweep. |
| `cell-records/src/records/principal_receipt_births.rs`, `receipt_reclamation.rs` | the page sweeps | `let Ok else`, `Err(_)` | May this row go? | safe | The row stays and the pass counts as incomplete. |
| `cell-records/src/records/terminal_evidence_cutover.rs` | both checks | `.is_err()`, `.ok()` | Is every record versioned? | safe | Refused. |
| `cell-records/src/fences/rebuild.rs`, `seal_history.rs` | `complete_rebuild`, `links` | `.is_ok_and`, `.is_ok()` | Is the stamp the same, and do the segments link? | safe | Refused. |
| `cell-records/src/timing.rs` | `receipt_watermark_cutoff` | `Err(_) => BeforeEpoch` | Up to when may receipts go? | safe | None goes. |
| `cell-records/src/fences.rs`, `records/receipts.rs`, `records/routes.rs` | the key decoders | `.ok()?` | What does this key name? | safe | Refused by the caller. |
| `cell-due/src/due_queue.rs` | `from_index`, `from_parts`, the subjects | `.ok()?` | Which due is this? | safe | A malformed one is refused. |
| `cell-due/src/due_queue.rs` | `holds_after_erase_claim` | `from_str(..).ok()` | Is the claim held? | safe | Not held, so the act that needs it does not run. |
| `cell-due/src/due_runner/firing.rs` | `fire_marker` | `.ok()` | Which fork does the marker name? | safe | A malformed marker is an error. The marker stays. |
| `cell-due/src/due_runner/row_deadlines.rs` | `reconcile_timers` | `from_str(..).ok()` | May this timer be cleared? | safe | An unreadable timer stays. |
| `cell-due/src/due_runner/row_deadlines.rs` | `clear_ended_copies` | `Err(NotFound or RetiredUnborn) => None` | Is there a head? | safe | Copies are forgotten without a head only on a record that nothing reads the database again. Otherwise the answer is `Stored` and the erase waits. |
| `cell-records/src/records/routes.rs` | `recover_moves_page` | error as `None` | Is this move unfinished? | safe | The move stays in its slot, and the next pass reads it again. |
| `cell-records/src/records/routes.rs` | `open_attaches_page` | error as `None` | Is this attach unfinished, or ended and not forgotten? | safe | The record stays, and the next scan reads it again. |

### Maintenance

| File | Where | Form | Question | Verdict | Why |
| --- | --- | --- | --- | --- | --- |
| `maintenance/src/jobs/dispatch.rs` | `publish_request` | `Err(_) => Ok(None)` | Was the job published? | safe | The next pass plans it again. |
| `maintenance/src/failure.rs`, `jobs/domain.rs` | `refused_by`, `note_refusal` | `.ok()` | Which files does the refusal name? | safe | Used in reports only. |
| `maintenance/src/derived_lane.rs` | `uncovered_records` | `let Ok else continue` | Which index kind is it? | safe | A kind this process does not know is not built by it. |
| `maintenance/src/job.rs`, `merge.rs`, `merge/*`, `page_values.rs` | schema and size reads | `.is_ok()`, `if let Ok` | Does the input have this column? | cannot fail | The lookup's only error is "no such column". The sizes only choose a layout. |

### Session and host

| File | Where | Form | Question | Verdict | Why |
| --- | --- | --- | --- | --- | --- |
| `session/src/connection/attached_connection.rs` | `admit_attached`, `placement`, `while_placed`, `wait_for_admitted_reopen`, `check_open` | `.is_err()`, `.ok()` | Is the attachment still placed and allowed? | safe | The call is refused or placed again. |
| `session/src/connection/placed_write.rs` | `resolve_with_fallback` | `Err(_) => {}` | Was the write decided? | safe | A linearizable read decides, or the outcome stays unknown. |
| `session/src/session/state.rs` | `image` | `.is_ok()` | May a read floor be told? | safe | None is told, so the client asks again. |
| `session/src/session/state.rs` | `judge_held_read` | `.is_err()` | Did the held read end? | safe | It ended, and the read is refused. |
| `session/src/session/state.rs` | `pin_mode` | `as_micros().ok()` | Which clock floor holds? | cannot fail | Every admitted time fits. |
| `session/src/serving/held_query_delivery.rs` | `delivering` | `.is_ok()` | Is this still the attachment? | safe | Delivery stops. |
| `session/src/statement_read.rs` | `plain`, `plain_scalar`, `can_bind_only_byte_runs` | `.is_ok_and` | May the plain path serve it? | safe | The ordinary path serves it. |
| `session/src/connection/control.rs` | `arrow_contains_regclass` | `let Ok else false` | Does the result hold a `regclass`? | safe | Changes only how a value is displayed. |
| `host/src/logkeeper_logs.rs` | `reconcile` | `Err(_) => Pending` | Is the key gone? | safe | `Pending` is its own answer. |
| `host/src/logkeeper_logs.rs` | `admits_replay_bounds`, `await_advance` | `.is_ok()`, `Elapsed` | Is the replay admitted, and did the log advance? | safe | Refused, or the wait ends without a claim. |
| `host/src/maintenance.rs` | `authenticate` | `.ok()?` | Who is the caller? | safe | No one. The call is denied. |
| `host/src/config/*`, `logging/*`, `metrics/*`, `otlp.rs`, `process.rs` | settings and telemetry | `.ok()`, `unwrap_or` | none | safe | On none of these paths. |

### Served answers: `adapter-server`

| File | Where | Form | Question | Verdict | Why |
| --- | --- | --- | --- | --- | --- |
| `adapter-server/src/data/adapter.rs` | `settled_effect` | `Err(_) => NotApplied` | Was the refused pin request undone? | safe | The receipt was compared and is absent. The spec says that an unreachable writer leaves the refusal standing and the pins armed (`PinRefusalFence`). |
| `adapter-server/src/data/adapter.rs` | `seal_failed_guard`, `signed_cut`, `erased_evidence` | `.ok()?` | Is there signed evidence? | safe | The answer carries none. |
| `adapter-server/src/data/adapter.rs` | `submit` | `.ok()`, `.is_ok()` | May the work report be told? | safe | It is left out. |
| `adapter-server/src/data/adapter/change_feed.rs` | `floor_delivery`, `witness_advances`, `floors_for`, `retained_floor_for` | `let Ok else`, `Unwitnessed` | May this floor or time be told? | safe | It is not told. |
| `adapter-server/src/data/adapter/change_feed.rs` | `same_authority` | `is_ok() == is_ok()` | Did the authority change? | safe | A change reopens the feed. |
| `adapter-server/src/data/service.rs` | `route_read` | `?.ok()` | Is there a time ceiling? | safe | It is left out, and then the answer cannot close a wait. |
| `adapter-server/src/data/service.rs` | `fence_actor`, `admit`, `obtain_read_index`, `relay_witness` | `.ok()?` | Is the caller or the field valid? | safe | Refused. |
| `adapter-server/src/cell/lifecycle.rs` | `bind` | `.is_ok()` | Is the caller the cell operator? | safe | The caller is judged as an ordinary one. |
| `adapter-server/src/cell/heads/route.rs` | `database_route` | inner `Err(_)` | Is the database bound here? | cannot fail | The inner error is the typed refusal of the register. `end_or_unknown` then tells a covering grant how the database ended. Read errors propagate. |
| `adapter-server/src/cell/heads/route/footprint.rs` | `footprint_access`, `of` | `.ok()`, inner `Err(_)` | May this caller read the footprint? | safe | `Unauthorized` follows a rights check that needs no read. A read error is `Unavailable`. |
| `adapter-server/src/cell/heads/route/owner_counters.rs` | `watch_wakes` | `Err(_) => clipped` | Which wakes are recorded? | safe | The database is named as clipped. |
| `adapter-server/src/cell/heads/route/pool_watch/pool_feed.rs` | `settle` | `.ok().flatten()` | What changed? | safe | The sweep counts it as missed. |
| `adapter-server/src/cell/heads/route/pool_watch/subscription.rs` | `read_head`, `changed` | `.ok().flatten()` | What changed? | safe | Nothing is told, and the next event reads again. |
| `adapter-server/src/verbs/directory.rs` | `attach_recovery_coverage` | `let Ok else return` | Is the database covered? | safe | Coverage is not stated. |
| `adapter-server/src/protocol/fields.rs` | `sealed`, `fork_birth_proves` | `.is_err()`, `.is_ok_and` | Is the proof valid? | safe | Refused. |
| `adapter-server/src/protocol/decode/*`, `admin/*`, `verbs/data.rs`, `data/service/family_subjects*` | the decoders | `.ok()` | What did the caller ask? | safe | Each has a named invalid order or a refusal. |
| `pool-feed/src/lib.rs` | `verify_head`, `verify_genesis`, `check_seal_step`, `decode_cursors` | `.is_ok()`, `.ok()?` | Is the page proved? | safe | The page is refused. |
| `pool-feed/src/lib.rs` | `segment_end` | `Err(NotFound, Punctured, Lapsed or Trimmed) => None` | Where did the segment end? | safe | The page waits for the predecessor and shows no end. |
| `adapter-server/src/cell/lifecycle/reads.rs` | `require_reach`, `reaches` | no birth record as `Forbidden` | May this caller act on the database? | safe | An unread register is an error of its own. A missing record is `Forbidden` like another tenant's database, so it says nothing about whether the database exists. |
| `adapter-server/src/cell/lifecycle/hosted.rs` | `refused_birth` | an id that another birth holds, or that a database ended under, as `Forbidden` | Why was the birth refused? | safe | A caller that reaches the database of that birth is told `DatabaseIdTaken`. For any other the answer is the one of a grant that creates nothing, so it does not learn that the id exists. Disposal deletes the birth record, so after it the former owner of an ended id gets `Forbidden` too. A birth that ended unborn is told to its own caller before this (`refuse_ended_unborn`). |
| `adapter-server/src/cell/lifecycle/hosted.rs` | `require_reach_or_own_order`, `require_copy_parent`, `require_own_order` | no receipt as `KeyExpired` or `Forbidden` | Did this caller's order apply before the database was disposed of? | safe | Only a receipt of exactly this order under this caller's key counts. The watermark is read after the receipt, which is deleted only once the watermark has passed its key (`receipt_step::outsider_step`). So `Forbidden` means that no order under this key was admitted in this pool, and `KeyExpired` leaves it open. |
| `adapter-server/src/cell/lifecycle.rs` | `admit` | `Forbidden` before a receipt is read | Did this caller's order apply before it lost the right? | tells nothing | The caller can have lost the right of this act or its coverage after the order. This `Forbidden` speaks of the grant alone, and a caller that lost a right has to read the state under another grant. |

### Erasure and collection: `erasure`

| File | Where | Form | Question | Verdict | Why |
| --- | --- | --- | --- | --- | --- |
| `erasure/src/passes/collection.rs`, `collection/disposal_evidence.rs` | `witnessed_lower`, `observation`, `later_holds`, `accounting` | `.ok()`, `Err(_)` | Is there a hold, a fork or a witnessed time? | safe | Without a time nothing retires. An unknown founder is a possible hold, an unreadable name an unborn fork, and an unread range waits. A lost predecessor whose release waits (`DISPOSAL_AWAIT`) defers its successor and is no failed pass. |
| `erasure/src/passes/collector.rs` | `retained_disposal_until`, `hold_evidence` | `matches!(.., Ok(true))`, `.ok()` | Has the retention hold ended? | safe | Unread evidence keeps it. |
| `erasure/src/passes/collection.rs` | `WithdrawnRoots::hold`, `withdrawn_roots`, `erase_reader`, the orphan pass | `Err(_) => true`, first error | Does a root or an erase still need this file? | safe | The file stays. Only a missing object with a settled retirement drops a root. |
| `erasure/src/passes/collection.rs` | `sweep_retired_catalog_pages`, `collect_confirmed` | `Err(_)`, `if let Ok` | May these pages go? | safe | Nothing is deleted. The loss witness has "not lost" as its only error. |
| `erasure/src/passes/collection.rs` | `strays`, `accounted` | `.is_err()` | Is each member accounted for? | safe | It names the unreadable member and reports no stray. |
| `erasure/src/passes/collection.rs` | `retained_candidate_bytes`, the audit | `Err(_)` | How much is retained? | safe | A report. It decides nothing. |
| `erasure/src/passes/collection.rs`, `collection/coverage.rs`, `erasure/images.rs`, `erasure/plan.rs` | archive floors, reach and counts | `unwrap_or` | Which value holds when none is recorded? | cannot fail | These are options without an error. The default retires nothing. |
| `erasure/src/passes/collection/erase_retirement.rs` | the image check | inner `.is_err()` | Is an image held? | safe | The inner error means held. |
| `erasure/src/passes/erasure.rs` | `condemned_by`, `condemned_until`, `within_margin`, `page_outstanding` | `.ok()`, `Err(_) => None` | When is this due? | safe | An unread time or deadline raises the page. The file stays in each case. |
| `erasure/src/passes/erasure.rs` | `pass`, `run_erasures` | `let _`, warning | Did the clean-up work? | safe | The first error is returned. |
| `erasure/src/passes/erasure/swap.rs` | `highest`, `discard`, the deadline judgement | `let Ok(..) else continue`, `.ok()` | Which ring is closed, and in time? | safe | Each swap checks its own ring. A deadline without a time is `Unjudged`. |
| `erasure/src/passes/owed_erase.rs`, `erasure/frames.rs` | `admit_close`, `review_frames` | `.err()`, warning | Was the evidence published? | safe | The close needs other evidence or waits. |
| `erasure/src/passes/collection.rs`, `progress.rs` | `close_swaps`, `settle_keyrings` | first error | Did every ring close? | safe | Every ring is tried, then the first error is returned. |
| `erasure/src/passes/owed_erase.rs`, `collection/disposal_evidence.rs` | `record_lost_erases`, `known`, the relatives | unknown readers as a wait | Are all readers of this database known? | safe | `Open`, `UnderWay` and `Abroad` are answers of their own, and each keeps the database. |

### Reclamation records: `reclaim`, `reclaim-ledger`, `lineage`

| File | Where | Form | Question | Verdict | Why |
| --- | --- | --- | --- | --- | --- |
| `reclaim/src/evidence.rs`, `reach.rs` | project and the reach | `unwrap_or`, `.ok()` | Is the evidence complete? | safe | `MissingEvidence`. The count always fits. |
| `reclaim-ledger/src/seal_archive.rs` | `expired_upload`, `page` | parse error, missing object | Is the upload expired, or the pack gone? | safe | An unknown name is not expired. The manifest entry goes after the object, so a missing pack was deleted before. |
| `reclaim-ledger/src/held_answers.rs` | `witness_usable`, `redeem_since`, `retire` | `None`, `.ok()` | Does the held answer still stand? | safe | The read is refused. A floor pass refuses too, and a full purge retires the bytes. |
| `reclaim-ledger/src/collection.rs` | `finish_segment_drops` | first error | Did every journalled drop settle? | safe | Every entry is tried, then the first error is returned. |
| `reclaim-ledger/src/root_history/coverage.rs`, `collection/boundary.rs` | the ordered lookups | `Err(position)` | Where does it belong? | cannot fail | The error is the insert position. |
| `lineage/src/lineage_secrets.rs` | `decode` | `.ok()?` | What does the birth record say? | safe | Its one caller refuses a malformed record. |
| `lineage/src/lineage.rs` | `forks_of_closed` | `let Ok else UnderWay` | Is every fork of a closed database named? | safe | An unreadable name counts as a fork under way, so nothing is deleted. |
| `reclaim/src/removal.rs` | `decide_swap_discard`, `decide_retired_erase`, `decide_late_birth`, `Superseded::unneeded` | `.ok()` | Is this object needed? | safe | `None` keeps the object. |

### Shared code and the edges

These are the files that the rule leaves out and that have no row above.

| File | Where | Form | Question | Verdict | Why |
| --- | --- | --- | --- | --- | --- |
| `columnar/src/values.rs`, `value/src/list_value.rs`, `sql-indexes/src/spatial.rs`, `typed/src/erase/binding.rs` | decoders of a value in memory | `.ok().flatten()` | Does the value have this form? | cannot fail | Nothing is read. A value of another form takes the general path, and both callers of `SubjectHit::from_row` refuse it. |
| `database/src/ordered_reads.rs`, `fold-persisted/src/persisted/read_set/feed.rs` | `boundaries`, `erased` | `named_rows().ok().flatten()` | Which rows do the held ledgers name? | cannot fail | The ledgers were loaded before, and the reader is refused without them. |
| `query-scan/src/scan_tasks.rs` | the task queue | `advance().ok().flatten()` | Is another task ready? | safe | The next call meets the same error and returns it. |
| `read-tiers/src/disk_cache.rs`, `unit-store/src/unit_store.rs` | cached and joined reads | `.ok().flatten()` | Does the cache hold it? | safe | The store is read. |
| `fold-persisted/src/index.rs` | the probe of a file | `if let Ok` | Is there a decoded copy? | safe | The file is read as usual. |
| `budget/src/memory.rs` | `replay_overdraft_in_turn` | `.ok()` | Is it this replay's turn? | cannot fail | The semaphore is never closed. |
| `cell-membership/src/membership.rs` | the zone probe | `unwrap_or(Incomplete)` | Did the probe see every member? | safe | `Incomplete` is its own answer. |
| `cell-records/src/records.rs` | the settle of a deleted row | `unwrap_or(Told::Pending)` | Did the delete land? | safe | `Pending` is its own answer, and the row is asked for again. |
| `cell/src/edge/ingress.rs` | `offer_to` | a timeout as no answer | Does this node take the client? | safe | The next node is asked. No node at all is refused as unavailable. |
| `cell/src/lifecycle/started.rs` | `run` | `if let Ok` | Did the act tell its end? | safe | Its task is asked, and otherwise the outcome is unknown. |
| `s3/src/blob_store.rs` | `erase` | `if let Ok` | Does a retention hold refuse this delete? | safe | Without an answer the refusal of the delete is returned. |
| `s3/src/blob_store.rs` | `missing_response`, `head_with_operation` | a bare `404` | Is the object missing, or its bucket? | fixed | A `404` counts only under a code that names the thing. The answer to a `HEAD` has no body, so the bucket is asked before the object is told as missing. |
| `pgwire/src/connection.rs` | the reader task | `unwrap_or(Ok(()))` | Did the reader stop by itself? | cannot fail | Only its own cancellation ends it early. |
| `cell-records/src/records/members.rs` | `schemas` | `serde(default)` | Which schemas does a member serve? | safe | None, so it is given no work that needs one. |
| `erase-ledger/src/retirement.rs` | `windows` | `serde(default)` | When were the retired erases due? | safe | `unknown_history` is its own answer. |
| `grpc/src/admission.rs`, `identity/src/network_caps/members.rs`, `cell/src/row_deadline_tests.rs`, `writer/src/speculation.rs`, `writer/src/pipeline/writer/tests.rs`, `writer/src/pipeline/test_support/cell.rs` | tests | several | | cannot fail | Test code. |
