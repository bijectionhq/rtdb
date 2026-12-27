//! Schedule replay under the writer's I/O class and install or withdraw the applied prefix.
//!
//! The replay itself is `rtdb_tx::replay`, a `Logkeeper.Fold.machineM` instance, bound by the prefix-replay test
//! `pipeline::tests::replaying_to_any_prefix_then_the_rest_ends_where_one_whole_replay_ends`. A refused prefix refuses the log
//! (`machineM_checkpoint`), and that is why a replay refusal (`rtdb/multi-replay`) is permanent here. Lean's
//! `RTDB.System.Multi.Schedule.replay` is the same refusing fold over writer entries.

use std::sync::Arc;

use logkeeper_contract::{Head, Lsn};
use rtdb_log::{DatabaseLog, ends::FreshEnd, segment_log::SegmentLog};
use rtdb_unit_store::{IoClass, ReadContext};
use rtdb_tx::replay::{Committed, ReplayError, SegmentStart, refused_at};
use evidence_step::{Delivery, Judged, Witness};
use kept::{Keeps, Stopped, kept};
use rtdb_value::{coord::DatabaseId, error::{Anomaly, ConflictKind, FaultKind, InterruptedKind, Kind, Result}};

use super::{WriterCore, writer::{AcknowledgedEnd, Answer, Unsent}, receipt_evidence::{ReceiptsNow, Prefix, Recorded}, refresh::{AfterFailure, Refresh}, seat::{Health, Occupant}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kept;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidence_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replay_w34_step;

/// Whether `error` says that the log holds another history than the applied one.
fn contradicts(error: &Anomaly) -> bool {
    replay_w34_step::tells_other_history(
        matches!(error.kind, Kind::Fault(FaultKind::Regressed)), matches!(error.kind, Kind::Interrupted(InterruptedKind::Equivocated)),
    )
}

impl<T> Recorded<T> {
    /// The receipt with `current`, else a refusal that says nothing of what the key decided.
    pub(super) fn answer(self, current: &ReceiptsNow) -> Result<T> {
        self.open(current).ok_or_else(|| rtdb_log::no_writer().with_prior_use_unknown())
    }
}

impl WriterCore {
    /// The prefix a lookup of the durable state reads now. Without one, the lookup says nothing of what a key decided.
    pub(super) fn applied_prefix(&self) -> Result<Prefix> {
        self.require_prefix().map(|state| self.prefix_at(state.head)).map_err(Anomaly::with_prior_use_unknown)
    }

    fn prefix_at(&self, head: Lsn) -> Prefix { Prefix::of(DatabaseId::from_uuid(self.options.database), head) }

    pub async fn refresh(&mut self) -> Result<()> {
        self.refresh_as(Refresh::Read).await.map(drop)
    }

    /// A current refresh is evidence by itself: it read the whole log and no successor holds it.
    pub(super) async fn refresh_receipts(&mut self) -> Result<ReceiptsNow> {
        let current = self.refresh_as(Refresh::Current).await.map_err(Anomaly::with_prior_use_unknown)?;
        current.ok_or_else(|| rtdb_log::no_writer().with_prior_use_unknown())
    }

    /// Neither a receipt lookup nor held delivery can use a prefix left behind by a fence, or a settled root the
    /// register has moved past.
    pub(super) async fn refresh_current(&mut self) -> Result<()> {
        self.refresh_as(Refresh::Current).await.map(drop)
    }

    /// Refreshes before a mutating serial transaction ([`Refresh::Write`]).
    pub(crate) async fn refresh_for_write(&mut self) -> Result<()> {
        self.refresh_as(Refresh::Write).await.map(drop)
    }

    /// The same refresh, with its evidence for a receipt recorded before the write. `None` once the writer was fenced.
    pub(super) async fn refresh_write_receipts(&mut self) -> Result<Option<ReceiptsNow>> {
        self.refresh_as(Refresh::Write).await
    }

    /// Refreshes the prefix, and answers the evidence the refresh gives for a receipt in it: a log read to its end, a
    /// register that settles this root, or a register that still names the serving writer's own empty segment.
    async fn refresh_as(&mut self, purpose: Refresh) -> Result<Option<ReceiptsNow>> {
        Box::pin(async move {
        let Some(purpose) = purpose.start(self.seat.phase.serving().is_some(), self.seat.phase.recovering()) else {
            return Err(rtdb_log::no_writer());
        };
        // Opened from a Cold head with no seat: its root is its whole state, and there is no tail to ask the log for.
        if self.db_log.seat().is_none() && self.seat.phase.ready().is_some() {
            let current = match purpose {
                Refresh::Current => Some(self.opened_root_receipts().await?),
                Refresh::Read | Refresh::Write => None,
            };
            self.erasure_work().refresh_ledgers().await?;
            return Ok(current);
        }
        let current = match self.replay(None).await {
            Ok(end) => {
                let prefix = self.prefix_at(self.require_prefix()?.head);
                end.and_then(|end| ReceiptsNow::of_log(&end, prefix))
            }
            Err(error) => {
                let fenced = error.is(&Kind::Conflict(ConflictKind::Fenced));
                let applied = self.seat.phase.prefix().map(|state| state.head.0);
                let active = self.seat.phase.serving().and(self.db_log.seat()).map(|seat| {
                    let stand = seat.stand();
                    (SegmentStart::of(&stand.segment.genesis), (seat, stand.segment.id))
                });
                let kept = match purpose.failed(error, fenced, applied, active) {
                    AfterFailure::Stop(error) => return Err(error),
                    AfterFailure::Withdraw(result) => Err(result),
                    AfterFailure::Probe((seat, expected)) => seat.holds_segment(expected).await.ok().flatten().ok_or(Ok(())),
                };
                match kept {
                    Err(result) => {
                        self.writes().withdraw_writer();
                        result?;
                        None
                    }
                    // The register names this serving writer's own segment.
                    Ok(head) => applied.and_then(|applied| ReceiptsNow::of_owner(
                        &head, self.seat.phase.serves_now().as_ref(), None, self.prefix_at(Lsn(applied)),
                    )),
                }
            }
        };
        self.erasure_work().refresh_ledgers().await?;
        let epoch = self.require_prefix()?.epoch;
        if evidence_step::is_deposed(epoch.0, self.seat.phase.writer().map(|writer| writer.writer_epoch.epoch.0)) {
            self.writes().withdraw_writer();
        }
        Ok(current)
        }).await
    }

    /// The evidence a retained receipt needs to answer. A seated writer can be deposed without knowing it, so without its
    /// head lease it reads the register. A miss needs no such read: it must append. The refusal says nothing of what the
    /// key decided.
    ///
    /// Taken after the request arrived. The writer applies nothing while it holds the prefix, so the lookup may come
    /// before or after.
    ///
    /// A recovering or withdrawn writer can owe an erase or a restore its last append stored, and a reader follows a
    /// segment another writer extends. So a writer that does not serve also needs its seat's word that it owes no row above
    /// the prefix, or a log that still ends where the prefix does.
    ///
    /// The rows a serving writer has not applied are those of its open burst. A burst admits no erase and no restore
    /// (`Work::batchable`), so they neither redact nor undo a recorded receipt. They can raise the retry floor past the
    /// key's horizon: the answer is then the one the log gave before that row, and a later retry gets an unknown.
    ///
    /// A seat that owes only a control row could answer too. It does not: the seat sees sealed frames, the kind it counts
    /// (`AppendKind::Other`) also covers erases and restores, and a control row can raise the retry floor.
    pub(crate) async fn current_receipts(&self) -> Result<ReceiptsNow> {
        async {
            let state = self.require_prefix()?;
            let prefix = self.prefix_at(state.head);
            let writes = self.seat.phase.writer().is_some();
            let Some(seat) = self.db_log.seat() else {
                return if writes { Err(rtdb_log::no_writer()) } else { self.opened_root_receipts().await };
            };
            let serves = self.seat.phase.serves_now();
            let owed = if serves.is_some() { None } else { seat.writer.owes_no_row_above(state.head) };
            let ends_here = if evidence_step::asks_log_end(serves.is_some(), owed.is_some()) { state.verify_unchanged_head(&self.db_log).await? } else { None };
            let head = if writes {
                seat.owned_head().await.map_err(rtdb_log::log_error)?.ok_or_else(rtdb_log::no_writer)?
            } else {
                self.unsucceeded_head(seat).await?
            };
            let current = match ends_here {
                Some(end) => ReceiptsNow::of_log(&end, prefix),
                None => ReceiptsNow::of_owner(&head, serves.as_ref(), owed.as_ref(), prefix),
            };
            current.ok_or_else(rtdb_log::no_writer)
        }.await.map_err(Anomaly::with_prior_use_unknown)
    }

    /// The evidence a serving writer holds under its head lease, with no round.
    pub(super) fn leased_receipts(&self) -> Option<ReceiptsNow> {
        let serves = self.seat.phase.serves_now()?;
        ReceiptsNow::of_owner(&self.db_log.seat()?.leased_head()?, Some(&serves), None, self.applied_prefix().ok()?)
    }

    /// A refusal of a write whose key was missed in the prefix `missed`. It says that the write was not applied, which is
    /// true of an earlier send only when that prefix holds every record of the key. Without the evidence of that same
    /// prefix it keeps its reason and leaves the key unknown.
    pub(super) async fn refused_after_miss(&self, missed: Option<Prefix>, refused: Anomaly) -> Anomaly {
        if refused.prior_use_unknown() { return refused; }
        let Some(missed) = missed else { return refused.with_prior_use_unknown() };
        match self.current_receipts().await {
            Ok(current) if Recorded::at(missed, ()).open(&current).is_some() => refused,
            _ => refused.with_prior_use_unknown(),
        }
    }

    /// The prefix a lookup reads now, or `None` where the database has none loaded.
    pub(super) fn missed_prefix(&self) -> Option<Prefix> { self.require_prefix().ok().map(|state| self.prefix_at(state.head)) }

    /// Opens what the writer's judge gave at its decision head without an append. A stored receipt answers only from a
    /// row the prefix has applied: a row of the open burst is not acknowledged yet. The row can be an ancestor's, so its whole
    /// basis is placed on this database's history ([`AcknowledgedEnd::holds`]). A refusal it records nowhere rests on
    /// the key's absence from the prefix, so it needs the same evidence: a writer behind the log would otherwise tell a
    /// retry of an applied write that nothing was applied. A key the burst holds is pending before it is judged. The
    /// refusal then waits for the version it was judged at ([`Unsent::Waiting`]).
    pub(super) async fn open_judged(&self, receipt: rtdb_tx::transact::Receipt) -> Result<Unsent> {
        let current = self.current_receipts().await?;
        let acknowledged = if receipt.replayed { Some(AcknowledgedEnd::of(self)?.holds(receipt.basis)) } else { None };
        match evidence_step::judged(acknowledged) {
            Judged::Unknown => Err(rtdb_log::no_writer().with_prior_use_unknown()),
            Judged::Recorded => Answer::recorded(Recorded::at(self.applied_prefix()?, receipt), &current).map(Unsent::Current),
            Judged::Waiting => Recorded::at(self.applied_prefix()?, receipt).answer(&current).map(Unsent::Waiting),
        }
    }

    /// A withdrawn seat keeps the prefix its fence left behind, and a write retry may still read a retained receipt there.
    /// Once the register names another segment, a successor can have undone, redacted or lapsed that receipt unseen.
    pub(super) async fn require_unsucceeded_prefix(&self) -> Result<()> {
        match evidence_step::witness_of(self.seat.phase.writer().is_some(), self.db_log.seat()) {
            Witness::Writer => Ok(()),
            Witness::Settled => self.opened_root_receipts().await.map(drop),
            Witness::Segment(seat) => self.unsucceeded_head(seat).await.map(drop),
        }
    }

    async fn unsucceeded_head(&self, seat: &rtdb_log::segment_log::SeatedLog) -> Result<rtdb_log::seat::HeadOwnedNow> {
        seat.holds_segment(seat.stand().segment.id).await.map_err(rtdb_log::log_anomaly)?.ok_or_else(rtdb_log::no_writer)
    }

    /// A prefix opened from a settled head with no seat has no log to follow. It is current only while the register still
    /// settles the database at that prefix's position: a wake, or a park past it, can hold decisions it never applied.
    ///
    /// The position is enough. A settled head leaves its position only through a wake, whose segment starts right above
    /// it: a move keeps the image and an end keeps the root and the position. A wake that appended nothing and parked
    /// again can name another image at the same position, and that image folds the same log. A receipt changes only by a
    /// row above the position.
    async fn opened_root_receipts(&self) -> Result<ReceiptsNow> { self.receipts_of_settled(&self.settled_head().await?) }

    /// The register as it stands now, for a prefix opened with no seat. Every opener of such a prefix installs the register it
    /// was opened at (`open_reader`, `open_terminal_reader`), so only a database that nothing opened has none.
    async fn settled_head(&self) -> Result<Head> {
        let register = self.seat.register.as_ref().ok_or_else(rtdb_log::no_writer)?;
        Ok(register.head().await.map_err(rtdb_log::log_anomaly)?.value)
    }

    fn receipts_of_settled(&self, head: &Head) -> Result<ReceiptsNow> {
        let state = self.seat.phase.prefix().ok_or_else(rtdb_log::no_writer)?;
        let through = match head {
            Head::Cold(image) => image.cut.through,
            Head::End { end, .. } => *end,
            Head::Hot { .. } => return Err(rtdb_log::no_writer()),
        };
        ReceiptsNow::of_settled(through, self.prefix_at(state.head)).ok_or_else(rtdb_log::no_writer)
    }

    /// [`Self::refresh_current`] before an answer leaves, which also refuses a database that has ended. A drop destroys the
    /// keys of the database, and rows that a reader already opened would outlive them.
    ///
    /// Behind a segment the refresh itself finds the log fenced by the end. A reader of a parked database has no segment, and
    /// the end keeps the root and the position it reads at. The one read of the register tells both.
    pub(super) async fn refresh_for_delivery(&mut self) -> Result<()> {
        if evidence_step::follows_log(self.db_log.seat().is_some(), self.seat.phase.ready().is_some(), self.seat.phase.recovering()) {
            return self.refresh_current().await;
        }
        let head = self.settled_head().await?;
        let split = match &head {
            Head::Cold(_) | Head::Hot { .. } => None,
            Head::End { cause, .. } => Some(matches!(cause, logkeeper_contract::EndCause::Split { .. })),
        };
        match evidence_step::delivery(split) {
            Delivery::Leaves => {}
            Delivery::Split => return Err(Anomaly::ended()),
            Delivery::Gone => return Err(Anomaly::gone("The database has ended")),
        }
        self.receipts_of_settled(&head)?;
        self.erasure_work().refresh_ledgers().await.map(drop)
    }

    pub(super) async fn catch_up(&mut self, end: Lsn) -> Result<()> {
        self.replay(Some(end)).await.map(drop)
    }

    /// Applies the log through `end`, or through the end that a fresh round answers, and then gives the answer of that round.
    async fn replay(&mut self, end: Option<Lsn>) -> Result<Option<FreshEnd>> {
        Box::pin(async move {
        self.require_quarantine_clear().await?;
        if end.is_none()
            && self.seat.phase.serving().is_some()
            && let Some(state) = self.seat.phase.prefix()
        {
            match state.verify_unchanged_head(&self.db_log).await {
                Ok(Some(end)) => return Ok(Some(end)),
                Ok(None) => (),
                Err(error) => return Err(self.refused_tip(error)),
            }
        }
        // A cancelled replay drops the prefix and its writer together.
        let (previous, occupant) = self.seat.phase.take_prefix();
        self.replay_from(end, previous, occupant).await
        }).await
    }

    /// The refusal of the held tip. A log that contradicts it withdraws the writer for good.
    fn refused_tip(&mut self, error: Anomaly) -> Anomaly {
        match kept(Stopped::Failed { prefix: true, contradicts: contradicts(&error) }) {
            Keeps::Fault => self.fail_regressed(error),
            Keeps::Prefix | Keeps::Nothing => error,
        }
    }

    /// Goes on from the prefix that was taken out, and puts its writer back beside what the replay leaves.
    async fn replay_from(
        &mut self, end: Option<Lsn>, previous: Option<Committed>, occupant: Option<Occupant>,
    ) -> Result<Option<FreshEnd>> {
        let class = if evidence_step::is_foreground(occupant.as_ref().map(|occupant| occupant.serves())) {
            IoClass::Foreground
        } else {
            IoClass::Replay
        };
        let observed = self.db_log.observe();
        let (replayed, end) = match self.read_log(end, previous, class).await {
            Ok(replayed) => replayed,
            Err(error) => {
                let error = self.keep_replayed(error);
                self.seat.phase.reoccupy(occupant);
                return Err(error);
            }
        };
        if let Err(error) = self.require_quarantine_clear().await {
            self.seat.phase.reoccupy(occupant);
            return Err(error);
        }
        self.install_committed(replayed, observed).await?;
        self.seat.phase.reoccupy(occupant);
        self.rebase_writer()?;
        Ok(end)
    }

    /// Reads the log through `end`, or through the end that a fresh round answers, which it then gives as well.
    async fn read_log(
        &self, end: Option<Lsn>, previous: Option<Committed>, class: IoClass,
    ) -> std::result::Result<(Committed, Option<FreshEnd>), ReplayError> {
        let mut catalogs = self.catalogs.clone();
        catalogs.store = Arc::new(catalogs.store.with_read_context(&ReadContext::new(class)));
        let retention = self.options.adapter_receipt_retention;
        match end {
            Some(end) => Committed::read_through(&self.db_log, &catalogs, retention, end, previous).await.map(|replayed| (replayed, None)),
            None => Committed::read_head(&self.db_log, &catalogs, retention, previous).await.map(|(replayed, end)| (replayed, Some(end))),
        }
    }

    /// Gives a writer whose acknowledged cut is the installed one the basis of the installed prefix.
    fn rebase_writer(&mut self) -> Result<()> {
        let Some(state) = self.seat.phase.ready() else { return Ok(()) };
        let captured = state.capture_basis(state.transactions.head().clone())?;
        if let Some(writer) = self.seat.phase.writer_mut()
            && writer.pipeline.durable().cut() == captured.cut()
        {
            writer.pipeline.rebase_acknowledged(captured)?;
        }
        Ok(())
    }

    fn keep_replayed(&mut self, error: ReplayError) -> Anomaly {
        let (stopped, error, resume) = match error {
            ReplayError::Extension { kind, resume, at, .. } => (Stopped::Extension, refused_at(kind.anomaly(), at), Some(resume)),
            ReplayError::Failed { error, resume } => {
                (Stopped::Failed { prefix: resume.is_some(), contradicts: contradicts(&error) }, error, resume)
            }
            ReplayError::Regressed(error) => (Stopped::Regressed, error, None),
        };
        // Without a prefix the writer is not put back.
        self.seat.phase.fail(|_| resume.map_or(Health::Unloaded, |resume| Health::Ready(*resume)));
        match kept(stopped) {
            Keeps::Fault => self.fail_regressed(error),
            Keeps::Prefix | Keeps::Nothing => {
                self.publish_exact_mirror();
                error
            }
        }
    }

    /// Records that the log moved backwards, withdraws the writer and
    /// returns the fault. The fault is sticky.
    fn fail_regressed(&mut self, error: Anomaly) -> Anomaly {
        tracing::error!(database = %self.options.database, code = %error.code.name,
            "The log no longer continues what this writer applied; the writer is withdrawn");
        self.seat.phase.fail(|prefix| Health::Regressed { error: error.clone(), prefix });
        self.clear_exact_mirror();
        error
    }

    /// Compact Schema-ID WAL batch codec backed by the active prefix's schema registry.
    pub fn wal_batch_codec(&self) -> Option<rtdb_tx::log_entry::WalBatchCodec> {
        self.seat.phase.prefix().map(Committed::wal_batch_codec)
    }
}

#[cfg(test)]
mod compact_wal_replay_tests {
    use std::{collections::BTreeSet, sync::Arc};

    use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
    use bytes::Bytes;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_tx::log_entry::WalBatchCodec;

    use crate::pipeline::tests::put;
    use crate::test_support::{Cell, DATABASE};

    fn make_oltp_record(id: i64, note: &str) -> RecordBatch {
        RecordBatch::try_from_iter([
            ("_id", Arc::new(Int64Array::from(vec![id])) as ArrayRef),
            ("tenant", Arc::new(StringArray::from(vec!["cell-primary"])) as ArrayRef),
            ("note", Arc::new(StringArray::from(vec![note])) as ArrayRef),
            ("email", Arc::new(StringArray::from(vec!["ops@rtdb.example"])) as ArrayRef),
            ("amount_cents", Arc::new(Int64Array::from(vec![42_000])) as ArrayRef),
            ("active", Arc::new(BooleanArray::from(vec![true])) as ArrayRef),
            ("created_at", Arc::new(TimestampMicrosecondArray::from(vec![1_700_000_000_000_000]).with_timezone("UTC")) as ArrayRef),
            ("region", Arc::new(StringArray::from(vec!["us-east-1"])) as ArrayRef),
        ]).unwrap()
    }

    #[tokio::test]
    async fn compact_schema_id_wal_batches_round_trip_across_writer_recovery_and_follower_replay() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&put(1, 1, "first-commit")).await.unwrap();
        writer.apply_transaction(&put(2, 2, "second-commit")).await.unwrap();

        let memory = MemoryBudget::new(8 << 20);
        let row1 = make_oltp_record(1, "first-commit");
        let row2 = make_oltp_record(2, "second-commit");

        let epoch = writer.authority().unwrap();
        let authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let codec = authority.wal_batch_codec();
        assert!(Arc::ptr_eq(codec.registry(), writer.wal_batch_codec().unwrap().registry()));

        let legacy = WalBatchCodec::encode_record_batch_legacy(&row1, &memory).unwrap();
        let compact1 = codec.encode_record_batch(10, 1, &row1, &memory).unwrap();
        let compact2 = codec.encode_record_batch(10, 1, &row2, &memory).unwrap();
        assert!(compact1.as_slice().len() * 3 < legacy.as_slice().len(),
            "legacy={}, compact={}", legacy.as_slice().len(), compact1.as_slice().len());
        assert!(legacy.as_slice().len() - compact1.as_slice().len() > 1_000,
            "legacy={}, compact={}", legacy.as_slice().len(), compact1.as_slice().len());

        let mut emitted = BTreeSet::new();
        let (def_frame, _) = codec.encode_record_batch_stream(&row1, &mut emitted, &memory).unwrap();
        let (ref_frame, _) = codec.encode_record_batch_stream(&row2, &mut emitted, &memory).unwrap();
        let mut self_contained = def_frame.as_slice().to_vec();
        self_contained.extend_from_slice(ref_frame.as_slice());
        drop(ref_frame);

        // Crash recovery onto a fresh writer instance.
        let mut recovered = cell.writer(DATABASE, 2).await;
        recovered.refresh().await.unwrap();
        let recovered_codec = recovered.wal_batch_codec().unwrap();

        // Unregistered compact REF frame fails closed on a fresh recovered writer until its schema is registered.
        let err = recovered_codec.decode_record_batches(Bytes::copy_from_slice(compact1.as_slice()), &memory).unwrap_err();
        assert_eq!(err.code.name, "rtdb.query/fragment-decode");

        // Legacy self-describing Arrow IPC frames and self-contained DEF+REF streams replay cleanly with zero prior state.
        let legacy_batches = recovered_codec.decode_record_batches(Bytes::from_owner(legacy), &memory).unwrap();
        assert_eq!(legacy_batches, vec![row1.clone()]);
        let stream_batches = recovered_codec.decode_record_batches(Bytes::from(self_contained), &memory).unwrap();
        assert_eq!(stream_batches, vec![row1.clone(), row2.clone()]);

        // Once the schema is registered in the recovered writer's registry, compact REF frames decode identically.
        let schema = codec.resolve_table_schema(10, 1).unwrap();
        recovered_codec.register_table_schema(10, 1, schema.wire_schema()).unwrap();
        let ref1 = recovered_codec.decode_record_batches(Bytes::from_owner(compact1), &memory).unwrap();
        let ref2 = recovered_codec.decode_record_batches(Bytes::from_owner(compact2), &memory).unwrap();
        assert_eq!(ref1, vec![row1]);
        assert_eq!(ref2, vec![row2]);

        drop((legacy_batches, stream_batches, ref1, ref2));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn default_compact_wal_framing_replays_frame_by_frame_across_segment_reopen() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&put(1, 1, "seg-1-a")).await.unwrap();
        writer.apply_transaction(&put(2, 2, "seg-1-b")).await.unwrap();

        let memory = MemoryBudget::new(8 << 20);
        let row1 = make_oltp_record(1, "seg-1-a");
        let row2 = make_oltp_record(2, "seg-1-b");
        let row3 = make_oltp_record(3, "seg-2-a");

        let epoch = writer.authority().unwrap();
        let authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let codec = authority.wal_batch_codec();
        let legacy = WalBatchCodec::encode_record_batch_legacy(&row2, &memory).unwrap();

        let def_frame = codec.encode_record_batch_default(10, 1, &row1, &memory).unwrap();
        let ref_frame = codec.encode_record_batch_default(10, 1, &row2, &memory).unwrap();
        assert!(rtdb_format::batch_ipc::is_compact_def_frame(def_frame.as_slice()));
        assert!(rtdb_format::batch_ipc::is_compact_ref_frame(ref_frame.as_slice()));
        assert!(legacy.as_slice().len() - ref_frame.as_slice().len() > 1_000);

        // Cold recovery decodes frame 1 (DEF) then frame 2 (REF) in separate calls with zero prior state.
        let mut recovered = cell.writer(DATABASE, 2).await;
        recovered.refresh().await.unwrap();
        let recovered_codec = recovered.wal_batch_codec().unwrap();
        assert_eq!(recovered_codec.decode_record_batches(Bytes::from_owner(def_frame), &memory).unwrap(), vec![row1]);
        assert_eq!(recovered_codec.decode_record_batches(Bytes::from_owner(ref_frame), &memory).unwrap(), vec![row2]);

        // Segment reopen emits DEF again so a brand-new cold follower starting on segment 2 replays cleanly.
        codec.reset_segment();
        let seg2_def = codec.encode_record_batch_default(10, 1, &row3, &memory).unwrap();
        assert!(rtdb_format::batch_ipc::is_compact_def_frame(seg2_def.as_slice()));
        let follower_codec = WalBatchCodec::new();
        assert_eq!(follower_codec.decode_record_batches(Bytes::from_owner(seg2_def), &memory).unwrap(), vec![row3]);

        drop(legacy);
        assert_eq!(memory.used_bytes(), 0);
    }
}
