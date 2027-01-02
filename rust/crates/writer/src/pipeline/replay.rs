//! Schedule replay under the writer's I/O class and install or withdraw the applied prefix.
//!
//! The replay itself is `rtdb_tx::replay`, a `Logkeeper.Fold.machineM` instance, bound by the prefix-replay test
//! `pipeline::tests::replaying_to_any_prefix_then_the_rest_ends_where_one_whole_replay_ends`. A refused prefix refuses the log
//! (`machineM_checkpoint`), and that is why a replay refusal (`rtdb/multi-replay`) is permanent here. Lean's
//! `RTDB.System.Multi.Schedule.replay` is the same refusing fold over writer entries.

use rtdb_value::error::public;
use std::sync::Arc;

use rtdb_blob::{IoClass, ReadContext};
use rtdb_tx::replay::{Committed, ReplayError, refused_at};
use evidence_step::Judged;
use kept::{Keeps, Stopped, kept};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use rtdb_value::error::{Anomaly, Result};

use super::{WriterCore, writer::{AcknowledgedEnd, Answer, Unsent}, receipt_evidence::{ReceiptsNow, Prefix, Recorded}, seat::{Health, Occupant}};
use crate::log_end::LogEnd;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kept;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidence_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replay_w34_step;

/// Whether `error` says that the log holds another history than the applied one.
fn contradicts(error: &Anomaly) -> bool {
    replay_w34_step::tells_other_history(
        error.has_detail(public::REGRESSED), error.code == rtdb_log::errors::LOG_CORRUPTED,
    )
}

/// Where the replay stopped, why, and the prefix that it still holds.
fn stopped_by(error: ReplayError) -> (Stopped, Anomaly, Option<Box<Committed>>) {
    match error {
        ReplayError::Extension { kind, resume, at, .. } => (Stopped::Extension, refused_at(kind.anomaly(), at), Some(resume)),
        ReplayError::Failed { error, resume } =>
            (Stopped::Failed { prefix: resume.is_some(), contradicts: contradicts(&error) }, error, resume),
        ReplayError::Regressed(error) => (Stopped::Regressed, error, None),
    }
}

impl<T> Recorded<T> {
    /// The receipt with `current`, else a refusal that says nothing of what the key decided.
    pub(super) fn answer(self, current: &ReceiptsNow) -> Result<T> {
        self.open(current).ok_or_else(|| rtdb_log::errors::no_writer().with_prior_use_unknown())
    }
}

impl WriterCore {
    /// The prefix a lookup of the durable state reads now. Without one, the lookup says nothing of what a key decided.
    pub(super) fn applied_prefix(&self) -> Result<Prefix> {
        self.require_prefix().map(|state| self.prefix_at(state.head)).map_err(Anomaly::with_prior_use_unknown)
    }

    fn prefix_at(&self, head: Lsn) -> Prefix { Prefix::of(DatabaseId::from_uuid(self.options.database), head) }

    /// Applies the log to its end.
    pub async fn refresh(&mut self) -> Result<()> { self.refresh_log().await.map(drop) }

    /// A current refresh is evidence by itself: it read the whole log.
    pub(super) async fn refresh_receipts(&mut self) -> Result<ReceiptsNow> {
        self.refresh_settled().await.map_err(Anomaly::with_prior_use_unknown)
    }

    /// Neither a receipt lookup nor a held delivery can use the prefix that a failed write left behind.
    pub(super) async fn refresh_current(&mut self) -> Result<()> { self.refresh_settled().await.map(drop) }

    async fn refresh_settled(&mut self) -> Result<ReceiptsNow> {
        if self.seat.phase.recovering() { return Err(rtdb_log::errors::no_writer()); }
        if self.seat.phase.writer().is_none() { return self.current_receipts().await; }
        self.refresh_log().await
    }

    /// Applies the log to its end, and answers the evidence that this gives for a receipt in the prefix.
    pub(super) async fn refresh_log(&mut self) -> Result<ReceiptsNow> {
        Box::pin(async move {
            let end = self.replay(None).await?;
            self.erasure_work().refresh_ledgers().await?;
            let state = self.require_prefix()?;
            let (epoch, prefix) = (state.epoch, self.prefix_at(state.head));
            // The records of a writer carry the epoch of its generation, which a roll moves past the one of its tenure.
            let own = self.seat.phase.writer().and(self.db_log.seat()).map(|seat| seat.generation().epoch().0);
            if evidence_step::is_deposed(epoch.0, own) { self.writes().withdraw_writer(); }
            end.and_then(|end| ReceiptsNow::of_log(&end, prefix)).ok_or_else(rtdb_log::errors::no_writer)
        }).await
    }

    /// The evidence a retained receipt needs to answer. A seated writer can be deposed without knowing it, so without the lease
    /// of its hold it asks the log. A miss needs no such round: it must append. The refusal says nothing of what the key
    /// decided.
    ///
    /// Taken after the request arrived. The writer applies nothing while it holds the prefix, so the lookup may come
    /// before or after.
    ///
    /// A recovering or withdrawn writer can owe an erase or a restore that its last append stored, and a reader follows a log
    /// that another writer extends. So what does not serve needs a log that still ends where the prefix does.
    ///
    /// The rows a serving writer has not applied are those of its open burst. A burst admits no erase and no restore
    /// (`QueuedWrite::batchable`), so they neither redact nor undo a recorded receipt. They can raise the retry floor past the
    /// key's horizon: the answer is then the one the log gave before that row, and a later retry gets an unknown.
    pub(crate) async fn current_receipts(&self) -> Result<ReceiptsNow> {
        async {
            let prefix = self.prefix_at(self.require_prefix()?.head);
            let current = match self.seat.phase.serves_now() {
                Some(serves) => ReceiptsNow::of_owner(&self.db_log.led_now().await?, Some(&serves), prefix),
                None => self.end_at_prefix().await?.and_then(|end| ReceiptsNow::of_log(&end, prefix)),
            };
            current.ok_or_else(rtdb_log::errors::no_writer)
        }.await.map_err(Anomaly::with_prior_use_unknown)
    }

    /// The end of the log, where it is the end of the prefix as well.
    async fn end_at_prefix(&self) -> Result<Option<LogEnd>> {
        let state = self.require_prefix()?;
        if let Some(end) = state.verify_unchanged_head(self.db_log.log().as_ref(), self.db_log.codec()).await? {
            return Ok(Some(LogEnd::answered(self.db_log.database_id(), end)));
        }
        // A prefix that applied no record stands on the installed root itself, so its position is enough.
        let tip = self.db_log.tip().await?;
        Ok(evidence_step::tip_at_prefix(tip.0, state.head.0).then(|| LogEnd::answered(self.db_log.database_id(), tip)))
    }

    /// The evidence a serving writer holds under the lease of its hold, with no round.
    pub(super) fn leased_receipts(&self) -> Option<ReceiptsNow> {
        let serves = self.seat.phase.serves_now()?;
        ReceiptsNow::of_owner(&self.db_log.seat()?.led()?, Some(&serves), self.applied_prefix().ok()?)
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
    pub(super) async fn open_judged(&self, receipt: rtdb_tx_contract::receipt::Receipt) -> Result<Unsent> {
        let current = self.current_receipts().await?;
        let acknowledged = if receipt.replayed { Some(AcknowledgedEnd::of(self)?.holds(receipt.basis)) } else { None };
        match evidence_step::judged(acknowledged) {
            Judged::Unknown => Err(rtdb_log::errors::no_writer().with_prior_use_unknown()),
            Judged::Recorded => Answer::recorded(Recorded::at(self.applied_prefix()?, receipt), &current).map(Unsent::Current),
            Judged::Waiting => Recorded::at(self.applied_prefix()?, receipt).answer(&current).map(Unsent::Waiting),
        }
    }

    /// A withdrawn seat keeps its prefix, and a write retry may still read a retained receipt there. Once the log goes on above
    /// it, a later row can have undone, redacted or lapsed that receipt unseen. A writer needs no evidence: its append is the
    /// check.
    pub(super) async fn require_unsucceeded_prefix(&self) -> Result<()> {
        if self.seat.phase.writer().is_some() { return Ok(()); }
        self.end_at_prefix().await?.map(drop).ok_or_else(rtdb_log::errors::no_writer)
    }

    /// [`Self::refresh_current`] before an answer leaves, which also refuses a database that has ended. A drop destroys the
    /// keys of the database, and rows that a reader already opened would outlive them. The end keeps the position of the log,
    /// so only its state tells. A writer that has the log knows that it has not ended.
    pub(super) async fn refresh_for_delivery(&mut self) -> Result<()> {
        if self.still_serves().await? {
            // While the serving writer's hold stands (either under its local lease or confirmed live in the head register),
            // no successor can have written and the log has not ended, so the applied prefix is already current.
            self.require_locally_clear()?;
            return self.erasure_work().refresh_ledgers_now().await;
        }
        let end = self.db_log.fresh_end().await?;
        if self.seat.phase.recovering() { return Err(rtdb_log::errors::no_writer()); }
        let fresh = rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh;
        if self.seat.phase.writer().is_none() {
            // The replica advances on its own task. Its read-only seat still has the prefix
            // from assignment, so replay a changed log before checking a held answer.
            if let Some(owner) = self.seat.assigned_follower.upgrade()
                && self.follower_state(&owner)?.head != end
            {
                return self.refresh_log_at_marks(end, fresh).await.map(drop);
            }
            self.current_receipts().await?;
            return self.erasure_work().refresh_ledgers_now().await;
        }
        self.refresh_log_at_marks(end, fresh).await.map(drop)
    }

    /// Whether this writer serves and still has the log. A writer that was fenced, or whose log ended, goes on to the fresh end.
    async fn still_serves(&self) -> Result<bool> {
        if self.seat.phase.serves_now().is_none() { return Ok(false); }
        match self.db_log.led_now().await {
            Ok(_) => Ok(true),
            Err(refused) if refused.code == rtdb_log::errors::no_writer().code => Ok(false),
            Err(refused) => Err(refused),
        }
    }

    async fn refresh_log_at_marks(
        &mut self, known_end: Lsn, ancestor_marks: rtdb_erase_ledger::erase_ledger::AncestorMarks,
    ) -> Result<ReceiptsNow> {
        Box::pin(async move {
            let end = self.replay_with_known_tip(known_end).await?;
            match ancestor_marks {
                rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh => self.erasure_work().refresh_ledgers_now().await?,
                rtdb_erase_ledger::erase_ledger::AncestorMarks::Leased => self.erasure_work().refresh_ledgers().await?,
            }
            let state = self.require_prefix()?;
            let (epoch, prefix) = (state.epoch, self.prefix_at(state.head));
            let own = self.seat.phase.writer().and(self.db_log.seat()).map(|seat| seat.generation().epoch().0);
            if evidence_step::is_deposed(epoch.0, own) { self.writes().withdraw_writer(); }
            end.and_then(|end| ReceiptsNow::of_log(&end, prefix)).ok_or_else(rtdb_log::errors::no_writer)
        }).await
    }

    async fn replay_with_known_tip(&mut self, known_end: Lsn) -> Result<Option<LogEnd>> {
        Box::pin(async move {
            self.require_locally_clear()?;
            if let Some(end) = self.unchanged_end(Some(known_end)).await? { return Ok(Some(end)); }
            let (previous, occupant) = self.seat.phase.take_prefix();
            self.replay_from(None, previous, occupant).await
        }).await
    }

    pub(super) async fn catch_up(&mut self, end: Lsn) -> Result<()> {
        self.replay(Some(end)).await.map(drop)
    }

    /// Applies the log through `end`, or through the end that the log answers now, which it then gives as well.
    async fn replay(&mut self, end: Option<Lsn>) -> Result<Option<LogEnd>> {
        Box::pin(async move {
        self.require_locally_clear()?;
        if end.is_none() && let Some(end) = self.unchanged_end(None).await? { return Ok(Some(end)); }
        // A cancelled replay drops the prefix and its writer together.
        let (previous, occupant) = self.seat.phase.take_prefix();
        self.replay_from(end, previous, occupant).await
        }).await
    }

    /// The end of the log, where it still is the applied head of a serving writer. `known_end` saves the question for the tip.
    async fn unchanged_end(&mut self, known_end: Option<Lsn>) -> Result<Option<LogEnd>> {
        if self.seat.phase.serving().is_none() { return Ok(None); }
        let Some(state) = self.seat.phase.prefix() else { return Ok(None) };
        let (log, codec) = (self.db_log.log().as_ref(), self.db_log.codec());
        let verified = match known_end {
            Some(end) => state.verify_unchanged_head_at(log, codec, end).await,
            None => state.verify_unchanged_head(log, codec).await,
        };
        let end = verified.map_err(|error| self.refused_tip(error))?;
        Ok(end.map(|end| LogEnd::answered(self.db_log.database_id(), end)))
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
    ) -> Result<Option<LogEnd>> {
        let class = if evidence_step::is_foreground(occupant.as_ref().map(|occupant| occupant.serves())) {
            IoClass::Foreground
        } else {
            IoClass::Replay
        };
        let (replayed, end) = match self.read_log(end, previous, class).await {
            Ok(replayed) => replayed,
            Err(error) => {
                let error = self.keep_replayed(error);
                self.seat.phase.reoccupy(occupant);
                return Err(error);
            }
        };
        self.install_committed(replayed);
        self.seat.phase.reoccupy(occupant);
        self.rebase_writer()?;
        Ok(end)
    }

    /// Reads the log through `end`, or through the end that the log answers now, which it then gives as well.
    async fn read_log(
        &self, end: Option<Lsn>, previous: Option<Committed>, class: IoClass,
    ) -> std::result::Result<(Committed, Option<LogEnd>), ReplayError> {
        let mut catalogs = self.catalogs.clone();
        catalogs.roots.store = Arc::new(catalogs.store.with_read_context(&ReadContext::new(class)));
        let retention = self.options.adapter_receipt_retention;
        let (log, codec) = (self.db_log.log().as_ref(), self.db_log.codec());
        match end {
            Some(end) => Committed::read_through(log, codec, &catalogs, retention, end, previous).await.map(|replayed| (replayed, None)),
            None => Committed::read_head(log, codec, &catalogs, retention, previous).await
                .map(|(replayed, end)| (replayed, Some(LogEnd::answered(codec.database_id(), end)))),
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
        let (stopped, error, resume) = stopped_by(error);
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
    pub(super) fn fail_regressed(&mut self, error: Anomaly) -> Anomaly {
        tracing::error!(database = %self.options.database, code = error.code.name,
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
        drop((def_frame, ref_frame));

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
