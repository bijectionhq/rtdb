//! Schedule replay under the writer's I/O class and install or withdraw the applied prefix.
//!
//! The replay itself is `rtdb_tx::replay`, a `Logkeeper.Fold.machineM` instance, bound by the prefix-replay test
//! `pipeline::tests::replaying_to_any_prefix_then_the_rest_ends_where_one_whole_replay_ends`. A refused prefix refuses the log
//! (`machineM_checkpoint`), and that is why a replay refusal (`rtdb/multi-replay`) is permanent here. Lean's
//! `RTDB.System.Multi.Schedule.replay` is the same refusing fold over writer entries.

use std::sync::Arc;

use logkeeper_contract::{Head, Lsn};
use rtdb_log::{DatabaseLog, segment_log::SegmentLog};
use rtdb_unit_store::{IoClass, ReadContext};
use rtdb_tx::replay::{Committed, ReplayError};
use rtdb_value::error::{Anomaly, ConflictKind, FaultKind, InterruptedKind, Kind, Result};

use super::{WriterCore, seat::{Health, WriterMode}};

/// What a refresh does when the keepers report this writer's segment fenced.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Refresh {
    /// Withdraws the writer: a successor fenced the seat.
    Read,
    /// A fenced local prefix cannot establish receipt absence or the current masks.
    Current,
    /// Before a mutating serial transaction: a serving writer on an empty segment the head register still names keeps
    /// its seat, since `Query` cannot tell keeper expiry (`Slot::Tombstone`) from a successor's pre-CAS fence there.
    /// The upcoming append settles the cause: `Definite(Expired)` refuses `rtdb/segment-expired` without withdrawing
    /// the writer, `Definite(Fenced)` withdraws it.
    Write,
}

impl WriterCore {
    pub async fn refresh(&mut self) -> Result<()> {
        self.refresh_as(Refresh::Read).await
    }

    pub(super) async fn refresh_receipts(&mut self) -> Result<()> {
        self.refresh_current().await.map_err(Anomaly::with_prior_use_unknown)
    }

    /// Neither a receipt lookup nor held delivery can use a prefix left behind by a fence.
    pub(super) async fn refresh_current(&mut self) -> Result<()> {
        if self.seat.phase.recovering() {
            return Err(rtdb_log::no_writer());
        }
        self.refresh_as(Refresh::Current).await
    }

    /// Refreshes before a mutating serial transaction ([`Refresh::Write`]).
    pub(crate) async fn refresh_for_write(&mut self) -> Result<()> {
        self.refresh_as(Refresh::Write).await
    }

    async fn refresh_as(&mut self, purpose: Refresh) -> Result<()> {
        Box::pin(async move {
        let purpose = match purpose {
            Refresh::Write if self.seat.phase.serving().is_none() => Refresh::Read,
            Refresh::Write | Refresh::Read | Refresh::Current => purpose,
        };
        // Opened from a Cold head with no seat: its root is its whole state, and there is no tail to ask the log for.
        if self.db_log.seat().is_none() && self.seat.phase.ready().is_some() {
            return self.erasure_work().refresh_ledgers().await;
        }
        match self.replay(None).await {
            // A successor fenced the seat: this database keeps the prefix it has and no longer writes.
            Err(error) if error.is(&Kind::Conflict(ConflictKind::Fenced)) && self.seat.phase.prefix().is_some() => {
                if purpose != Refresh::Write || !self.seat_holds_empty_head().await {
                    self.writes().withdraw_writer();
                }
                if purpose == Refresh::Current { return Err(error); }
            }
            replayed => replayed?,
        }
        self.erasure_work().refresh_ledgers().await?;
        if self.seat.phase.writer().is_some_and(|writer| self.state().epoch > writer.writer_epoch.epoch) {
            self.writes().withdraw_writer();
        }
        Ok(())
        }).await
    }

    /// Whether the head register still names this seat's current segment and nothing was applied on it yet.
    async fn seat_holds_empty_head(&self) -> bool {
        let Some(seat) = self.db_log.seat() else { return false };
        let Some(state) = self.seat.phase.prefix() else { return false };
        let segment = seat.segment();
        if state.head >= segment.genesis.base {
            return false;
        }
        matches!(
            seat.log.head().await,
            Ok(head) if matches!(head.value, Head::Hot { segment: id, .. } if id == segment.id)
        )
    }

    pub(super) async fn catch_up(&mut self, end: Lsn) -> Result<()> {
        self.replay(Some(end)).await
    }




    async fn replay(&mut self, end: Option<Lsn>) -> Result<()> {
        Box::pin(async move {
        self.require_quarantine_clear().await?;
        if end.is_none()
            && self.seat.phase.serving().is_some()
            && let Some(state) = self.seat.phase.prefix()
        {
            match state.verify_unchanged_head(&self.db_log).await {
                Ok(true) => return Ok(()),
                Ok(false) => (),
                Err(error) if matches!(error.kind, Kind::Fault(FaultKind::Regressed) | Kind::Interrupted(InterruptedKind::Equivocated)) => return Err(self.fail_regressed(error)),
                Err(error) => return Err(error),
            }
        }
        // A cancelled replay drops the prefix and its writer together.
        let (previous, occupant) = self.seat.phase.take_prefix();
        let class = if occupant.as_ref().is_some_and(|occupant| occupant.mode == WriterMode::Serving) {
            IoClass::Foreground
        } else {
            IoClass::Replay
        };
        let mut catalogs = self.catalogs.clone();
        catalogs.store = std::sync::Arc::new(catalogs.store.with_read_context(&ReadContext::new(class)));
        let observed = self.db_log.observe();
        let result = match end {
            Some(end) => Committed::read_through(&self.db_log, &catalogs, self.options.adapter_receipt_retention, end, previous).await,
            None => Committed::read_head(&self.db_log, &catalogs, self.options.adapter_receipt_retention, previous).await,
        };
        let replayed = match result {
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
        if let Some(state) = self.seat.phase.ready() {
            let captured = state.capture_basis(state.transactions.head().clone())?;
            if let Some(writer) = self.seat.phase.writer_mut()
                && writer.pipeline.durable().cut() == captured.cut()
            {
                writer.pipeline.rebase_acknowledged(captured)?;
            }
        }
        Ok(())
        }).await
    }

    fn keep_replayed(&mut self, error: ReplayError) -> Anomaly {
        match error {
            ReplayError::Extension { kind, resume, .. } => {
                self.seat.phase.install(*resume);
                self.publish_exact_mirror();
                kind.anomaly()
            }
            ReplayError::Failed { error, resume } => {
                // Without a resumable prefix the writer is not put back.
                self.seat.phase.fail(|_| resume.map_or(Health::Unloaded, |resume| Health::Ready(*resume)));
                self.publish_exact_mirror();
                if error.is(&Kind::Interrupted(InterruptedKind::Equivocated)) { return self.fail_regressed(error); }
                error
            }
            ReplayError::Regressed(error) => self.fail_regressed(error),
        }
    }

    /// Records that the log moved backwards, withdraws the writer and
    /// returns the fault. The fault is sticky.
    fn fail_regressed(&mut self, error: Anomaly) -> Anomaly {
        tracing::error!(database = %self.options.database, code = %error.code.name,
            "{}", error.message.as_deref().unwrap_or(""));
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
    use std::{collections::HashSet, sync::Arc};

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

        let mut emitted = HashSet::new();
        let (def_frame, _) = codec.encode_record_batch_stream(&row1, &mut emitted, &memory).unwrap();
        let (ref_frame, _) = codec.encode_record_batch_stream(&row2, &mut emitted, &memory).unwrap();
        let mut self_contained = def_frame.into_bytes();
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
