use std::{collections::BTreeMap, sync::Arc, time::Duration};

use logkeeper_contract::{Head, Lsn, Versioned};
use rtdb_fold_persisted::{meta::{HeldPin, erase_inflight::EraseInflight}, persisted::history::{ForkFrom, RestorableRange}, placed_roots::{ColdImage, recovery::Withdrawn}, table_catalog::Decision};
use rtdb_maintenance::jobs::{JobReply, JobRequest};
use rtdb_store::directory::{obligations::{ObligationSet, Owing}, registers::suspension::WriterAdmission};
use rtdb_tx::transact::workload::ManagedAppointment;
use {
    rtdb_value::{timestamp::Timestamp, lineage::{Digest, ForkFilter, LineageDbId}},
    rtdb_tx::{adapter_request::{AdapterHandoff, AdapterWriter}, adapter_erase::{EraseRows, ErasedRows}},
    {rtdb_value::coord::TimedCut as Cut, rtdb_log::writer_seal::WriterSeal,
}};

use super::*;
use crate::{ColdParked, ReadTo, ReclaimedKeys, Restored, Roll, SegmentReading};

impl WritePipeline {
    pub async fn tx_status(&self, key: &[u8]) -> Result<Receipt> {
        let key = key.to_vec();
        self.ordered(move |db| Box::pin(async move { db.writes().tx_status(&key).await })).await
    }

    /// `TxStatus` for a receipt anchored at `anchor`, read at the shard owning that place (`Writes::tx_status_at`).
    pub async fn tx_status_at(&self, key: &[u8], anchor: rtdb_value::id::Place) -> Result<Receipt> {
        let key = key.to_vec();
        self.ordered(move |db| Box::pin(async move { db.writes().tx_status_at(&key, anchor).await })).await
    }

    pub async fn tx_status_scoped(&self, key: &[u8], labels: &LabelScope, receipt_namespace: [u8; 32]) -> Result<Receipt> {
        let (key, labels) = (key.to_vec(), labels.clone());
        self.ordered(move |db| Box::pin(async move {
            db.writes().tx_status_scoped(&key, ScopedTransact { labels: &labels, receipt_namespace }).await
        })).await
    }

    pub async fn original_custody_receipt(&self, key: &[u8], basis: Basis) -> Result<Receipt> {
        let key = key.to_vec();
        self.ordered(move |db| Box::pin(async move { db.writes().original_custody_receipt(&key, basis).await })).await
    }

    pub async fn original_writer_receipt(&self, key: &[u8], basis: Basis) -> Result<Receipt> {
        let key = key.to_vec();
        self.ordered(move |db| Box::pin(async move { db.writes().original_writer_receipt(&key, basis).await })).await
    }

    pub async fn store_writer_handoff_receipt(&self, handoff: StoreWriterHandoff) -> Result<Receipt> {
        self.ordered(move |db| Box::pin(async move { db.writes().store_writer_handoff_receipt(handoff).await })).await
    }

    pub async fn managed_appointment_ready(&self, appointment: &ManagedAppointment) -> Result<bool> {
        let appointment = appointment.clone();
        self.ordered(move |db| Box::pin(async move { db.writes().managed_appointment_ready(&appointment).await })).await
    }

    pub async fn managed_appointment_status(&self, appointment: &ManagedAppointment, key: &[u8]) -> Result<Receipt> {
        let (appointment, key) = (appointment.clone(), key.to_vec());
        self.ordered(move |db| Box::pin(async move { db.writes().managed_appointment_status(&appointment, &key).await })).await
    }

    pub async fn applied_head(&self) -> Result<HeadState> {
        self.ordered(|db| Box::pin(async move { Ok(db.head()) })).await
    }

    pub async fn replayed_head(&self) -> Result<HeadState> {
        self.ordered(|db| Box::pin(async move {
            let applied = db.head().cut();
            db.head_at(applied).await?;
            Ok(db.head())
        })).await
    }

    pub async fn assign_follower(&self, owner: &Arc<()>) -> Result<HeadState> {
        let owner = Arc::clone(owner);
        self.ordered(move |db| Box::pin(async move {
            db.assign_follower(&owner).await?;
            db.follower_head(&owner)
        })).await
    }

    pub async fn follower_head(&self, owner: &Arc<()>) -> Result<HeadState> {
        let owner = Arc::clone(owner);
        self.ordered(move |db| Box::pin(async move { db.follower_head(&owner) })).await
    }

    /// [`MultiDatabase::follower_shard_heads`](crate::MultiDatabase::follower_shard_heads).
    pub async fn follower_shard_heads(&self, owner: &Arc<()>) -> Result<Vec<(rtdb_format::log_record::shard::ShardId, HeadState, Version)>> {
        let owner = Arc::clone(owner);
        self.ordered(move |db| Box::pin(async move { db.follower_shard_heads(&owner).await })).await
    }

    pub async fn follower_progress(&self, owner: &Arc<()>) -> Result<(Basis, u64)> {
        let owner = Arc::clone(owner);
        self.ordered(move |db| Box::pin(async move { db.follower_writer_head(&owner).await })).await
    }

    pub async fn check_follower_store_basis(&self, owner: &Arc<()>, basis: Basis, ranges: &[KeyRange]) -> Result<()> {
        let (owner, ranges) = (Arc::clone(owner), ranges.to_vec());
        self.ordered(move |db| Box::pin(async move { db.check_follower_store_basis(&owner, basis, &ranges).await })).await
    }

    pub async fn erase_inflight(
        &self, positions: Vec<u64>,
    ) -> Result<(EraseInflight, BTreeMap<u64, EraseInflight>, Arc<dyn rtdb_log::WitnessSource>)> {
        self.ordered(move |db| Box::pin(async move {
            let erasure = db.erasure();
            let (current, witnesses) = erasure.erase_inflight();
            let mut bounds = BTreeMap::new();
            for position in positions {
                bounds.insert(position, erasure.recorded_inflight(position).await?);
            }
            Ok((current, bounds, witnesses))
        })).await
    }

    pub async fn supports_timed_store_append(&self) -> Result<bool> {
        self.ordered(|db| Box::pin(async move { Ok(db.write_view().supports_timed_store_append()) })).await
    }

    pub async fn require_store_basis_retained(&self, basis: Basis) -> Result<()> {
        self.ordered(move |db| Box::pin(async move { db.store_retention().require_store_basis_retained(basis) })).await
    }

    pub async fn check_local_store_basis(&self, basis: Basis, ranges: &[KeyRange], turn: Option<&StoreReadTurn>) -> Result<()> {
        let (ranges, turn) = (ranges.to_vec(), turn.cloned());
        self.ordered(move |db| Box::pin(async move { db.check_local_store_basis(basis, &ranges, turn.as_ref()).await })).await
    }

    pub async fn enter_local_store_read(&self, at: At) -> Result<StoreReadTurn> {
        self.ordered(move |db| Box::pin(async move { db.store_retention().enter_local_store_read(at).await })).await
    }

    pub async fn enter_local_store_watch(&self, after: Basis) -> Result<StoreReadTurn> {
        self.ordered(move |db| Box::pin(async move { db.store_retention().enter_local_store_watch(after).await })).await
    }

    pub async fn adapter_writer(&self) -> Result<AdapterWriter> {
        self.ordered(|db| Box::pin(async move { db.writes().adapter_writer().await })).await
    }

    pub async fn adapter_handoff(&self, from_epoch: Option<u64>) -> Result<AdapterHandoff> {
        self.after_cut(move |db| Box::pin(async move { db.seat_lifecycle().adapter_handoff(from_epoch).await })).await
    }

    pub async fn adapter_tip_seal(&self) -> Result<Option<WriterSeal>> {
        self.ordered(|db| Box::pin(async move { db.write_view().tip_seal().await })).await
    }

    pub async fn adapter_exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        self.ordered(move |db| Box::pin(async move {
            let view = db.write_view();
            if let Some(seal) = view.exact_seal(position).await? { return Ok(Some(seal)); }
            Ok(view.adapter_cut_evidence(position).await?.map(|(_, seal)| seal))
        })).await
    }

    pub async fn adapter_frame_digest(&self, position: u64) -> Result<[u8; 32]> {
        self.ordered(move |db| Box::pin(async move { db.write_view().adapter_frame_digest(position).await })).await
    }

    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<([u8; 32], WriterSeal)>> {
        self.ordered(move |db| Box::pin(async move { db.write_view().adapter_cut_evidence(position).await })).await
    }

    pub async fn require_scope_in_pool(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        let pool = pool.map(str::to_owned);
        self.ordered(move |db| Box::pin(async move { db.require_scope_in_pool(writer_epoch, pool.as_deref()).await })).await
    }

    pub async fn hold_feed(&self, name: &str, after: u64, until: Timestamp) -> Result<Cut> {
        let name = name.to_owned();
        self.ordered(move |db| Box::pin(async move { db.forks().hold_feed(&name, after, until).await })).await
    }

    pub async fn erase_rows(&self, request: EraseRows) -> Result<ErasedRows> {
        self.ordered(move |db| Box::pin(async move { db.erase_rows(request).await })).await
    }

    pub async fn observe_head(&self) -> Result<()> {
        self.ordered(|db| Box::pin(async move { db.seat_status().observe_head().await })).await
    }

    pub async fn roll(&self) -> Result<Roll> {
        self.ordered(|db| Box::pin(async move { db.seat_lifecycle().roll().await })).await
    }

    pub async fn withdraw(&self) -> Result<Option<Withdrawn>> {
        self.after_cut(|db| Box::pin(async move { Ok(db.seat_lifecycle().withdraw().await) })).await
    }

    pub async fn park_cold(&self) -> Result<ColdParked> {
        self.after_cut(|db| Box::pin(async move { db.seat_lifecycle().park_cold().await })).await
    }

    pub async fn seal_parked(&self, parked: ColdParked) -> Result<Versioned<Head>> {
        self.ordered(move |db| Box::pin(async move { db.seat_lifecycle().seal_parked(parked).await })).await
    }

    pub async fn fork_image(
        &self, child: Uuid, from: ForkFrom, window: Option<Duration>, window_cap: Duration,
        selection: Option<(ForkFilter, Cut)>,
    ) -> Result<ColdImage> {
        let staging = rtdb_store::directory::registers::fork_staging::WritingForkStaging::current();
        self.after_cut(move |db| Box::pin(async move {
            let image = async move {
                let mut forks = db.forks();
                let origin = forks.fork_root(child, from).await?;
                let window = window.unwrap_or(origin.point.window).min(window_cap);
                match selection {
                    Some((filter, cut)) => forks.filtered_birth(child, &origin, window, &filter, cut).await,
                    None => forks.shared_birth(child, &origin, window).await,
                }
            };
            match staging {
                Some(staging) => staging.run(image).await,
                None => image.await,
            }
        })).await
    }

    pub async fn restore_cap_time(&self, position: u64) -> Result<Option<Timestamp>> {
        self.ordered(move |db| Box::pin(async move { db.fork_history().restore_cap_time(position).await })).await
    }

    pub async fn set_history_window(&self, window: Duration) -> Result<()> {
        self.ordered(move |db| Box::pin(async move {
            if db.history_window() == window { return Ok(()); }
            db.set_history_window(window).await
        })).await
    }

    pub async fn edit_census_register(&self, declaration: rtdb_format::census::CensusRegister) -> Result<()> {
        self.ordered(move |db| Box::pin(db.edit_census_register(declaration))).await
    }

    pub async fn apply_lineage_masks(&self) -> Result<bool> {
        self.ordered(|db| Box::pin(async move { db.apply_lineage_masks().await })).await
    }

    pub async fn restore_points(&self) -> Result<(Timestamp, Duration, RestorableRange)> {
        self.ordered(|db| Box::pin(async move {
            let range = db.fork_history().restorable_range().await?;
            Ok((db.history_floor(), db.history_window(), range))
        })).await
    }

    pub async fn history_floor(&self) -> Result<Timestamp> {
        self.ordered(|db| Box::pin(async move { Ok(db.history_floor()) })).await
    }

    pub async fn owing(&self) -> Result<Owing> {
        self.ordered(|db| Box::pin(async move { db.erasure().owing(false).await })).await
    }

    pub async fn obligations(&self) -> Result<ObligationSet> {
        self.ordered(|db| Box::pin(async move { db.erasure().obligations().await })).await
    }

    pub async fn reclaim_keys(&self) -> Result<ReclaimedKeys> {
        self.ordered(|db| Box::pin(async move { db.erasure_work().reclaim_keys().await })).await
    }

    pub async fn witness_beacon(&self) -> Result<()> {
        self.ordered(|db| Box::pin(async move { db.writes().witness_beacon().await })).await
    }

    pub async fn read_suspended(&self, to: ReadTo, retry_from: Option<u64>) -> Result<Option<SegmentReading>> {
        self.ordered(move |db| Box::pin(async move { db.write_view().read_suspended(to, retry_from).await })).await
    }

    pub async fn release_segments(&self, through: u64) -> Result<()> {
        self.ordered(move |db| Box::pin(async move {
            db.seat_lifecycle().release_segments(through);
            Ok(())
        })).await
    }

    pub async fn admit_writes(&self, admission: WriterAdmission) -> Result<()> {
        self.ordered(move |db| Box::pin(async move {
            db.seat_lifecycle().admit_writes(admission);
            Ok(())
        })).await
    }

    pub async fn settled_head(&self) -> Result<Option<(u64, [u8; 32], Option<WriterSeal>)>> {
        self.ordered(|db| Box::pin(async move {
            let view = db.write_view();
            let Some((position, frame)) = view.settled_frame().await? else { return Ok(None) };
            Ok(Some((position, frame, view.exact_seal(position).await?)))
        })).await
    }

    pub async fn source_start(&self) -> Result<Option<(SourceBinding, SourceStart)>> {
        self.ordered(|db| Box::pin(async move { Ok(SourceStart::running(&db.head().meta)) })).await
    }

    pub async fn writer_source_start(&self) -> Result<Option<(SourceBinding, SourceStart)>> {
        self.ordered(|db| Box::pin(async move {
            db.authority()?;
            Ok(SourceStart::running(&db.head().meta))
        })).await
    }

    pub async fn source_at_newest_root(&self) -> Result<Option<(SourceBinding, SourceStart)>> {
        self.ordered(|db| Box::pin(async move {
            db.forks().load_newest_root().await?;
            Ok(SourceStart::running(&db.head().meta))
        })).await
    }

    pub async fn retained_root(&self, at: Option<u64>) -> Result<(u64, Digest)> {
        self.after_cut(move |db| Box::pin(async move { db.forks().retained_root(at).await })).await
    }

    pub async fn fork_at(&self, child: LineageDbId, at: u64) -> Result<(u64, Digest)> {
        self.after_cut(move |db| Box::pin(async move { db.forks().fork(child, at).await })).await
    }

    pub async fn pin_time(&self, name: &str, time: Timestamp, expires: Timestamp) -> Result<HeldPin> {
        let name = name.to_owned();
        self.ordered(move |db| Box::pin(async move { db.forks().pin_time(&name, time, expires).await })).await
    }

    pub async fn release_pin(&self, name: &str) -> Result<()> {
        let name = name.to_owned();
        self.ordered(move |db| Box::pin(async move { db.forks().release_pin(&name).await })).await
    }

    pub async fn restore_to(&self, time: Timestamp, keep_undone: Option<String>) -> Result<Restored> {
        self.after_cut(move |db| Box::pin(async move { db.forks().restore_to(time, keep_undone).await })).await
    }

    pub async fn accept_job(&self, request: JobRequest, reply: JobReply) -> Result<Option<Decision>> {
        self.after_cut(move |db| Box::pin(async move { db.flush_writer().accept_job(&request, reply).await })).await
    }
}
