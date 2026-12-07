use rtdb_fold_persisted::meta::FoldMetaView;
use rtdb_log::no_writer;
use rtdb_format::log_record::{Record, StorePurgeClock};
use rtdb_store::read::KeyRange;
use rtdb_fold_persisted::store::{StoreView};
use rtdb_fold_persisted::meta::store_rows::store_table;
use rtdb_fold_persisted::table_catalog::Admission;
use rtdb_store::writer::StoreWriterClaim;
use rtdb_fold_persisted::persisted::{ReadKey, prefetch};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, coord::Cut as Basis};

use super::store_hold::StoreRetention;
use super::{AppendAuthority, Lsn, segment_log_error, next};

impl StoreRetention<'_> {
    /// Advisory preflight at the settled Multi writer prefix. Durable
    /// publication must repeat admission under its fenced append authority.
    pub async fn check_store_purge_floor(
        &mut self, since: Basis, keep_from: u64, retention_micros: i64, reads: &[KeyRange], writer: Option<StoreWriterClaim>,
    ) -> Result<()> {
        self.admit_store_purge_floor(since, keep_from, retention_micros, reads, writer).await.map(|_| ())
    }

    /// Orders the exclusive upper bound on versions eligible for reclamation.
    /// Recovery and reader obligations can still retain versions below it.
    pub async fn publish_store_purge_floor(
        &mut self, since: Basis, keep_from: u64, retention_micros: i64, reads: &[KeyRange], writer: Option<StoreWriterClaim>,
    ) -> Result<()> {
        if let Some((writer_epoch, clock)) = self.admit_store_purge_floor(since, keep_from, retention_micros, reads, writer).await? {
            let head = self.database.state().transactions.head();
            self.database.flush_read().advance_restorable_floor(
                writer_epoch, head.cut().system_time, head.meta.readable_window(), keep_from,
            ).await?;
            self.database.writes().append_control(writer_epoch, Record::StorePurgeReclaim { since, keep_from: rtdb_value::coord::Version(keep_from), clock }).await?;
        }
        Ok(())
    }

    async fn admit_store_purge_floor(
        &mut self, since: Basis, keep_from: u64, retention_micros: i64, reads: &[KeyRange], writer: Option<StoreWriterClaim>,
    ) -> Result<Option<(AppendAuthority, StorePurgeClock)>> {
        self.database.refresh().await?;
        let writer_epoch = self.settled_store_writer()?;
        let state = self.database.state();
        let head = state.head;
        let log_floor = state.floor;

        let basis = state.transactions.head();
        let meta = &basis.meta;
        meta.require_store_writer(writer.map(|claim| (since.database_id(), claim.fence, claim.generation, claim.claim)))?;
        meta.check_store_purge_basis(since, keep_from)?;
        if !reads.is_empty() {
            let keys = reads.iter().map(|range| {
                range.check()?;
                Ok(ReadKey::Range { table: store_table(), lo: range.start.clone(), hi: range.end.clone().unwrap_or_default() })
            }).collect::<Result<_>>()?;
            let mut admission = Admission::read(&self.database.options.memory)?;
            let read_set = prefetch(basis, &self.database.buffers, &keys, basis.cut(), &mut admission).await?;
            StoreView::new(&read_set, meta, basis.cut(), basis.snapshot.lineage_keys()).check_store_purge_guards(since, keep_from, reads)?;
        }
        if since.position() < state.store_purge_floor {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired",
                "The purge basis precedes the effective Store floor"));
        }
        let time = self.database.keeper_time().await?;
        let clock = StorePurgeClock { census_micros: retention_micros, lower_bound_micros: time.lower.0 };
        if !clock.covers_census() {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.store/purge-clock",
                "The writer's lower clock bound has not certified the retention census"));
        }
        if keep_from <= state.store_purge_floor && keep_from <= meta.store_history_floor() {
            self.require_store_writer_prefix(writer_epoch, head).await?;
            return Ok(None);
        }
        self.database.refresh().await?;
        if self.database.authority()?.epoch != writer_epoch.epoch || self.database.state().head != head || self.database.state().floor != log_floor {
            return Err(prefix_unsettled("The writer epoch, log head, or retention floor changed during purge admission"));
        }
        self.require_store_writer_prefix(writer_epoch, head).await?;
        self.database.reader_leases.observe(time);
        self.database.reader_leases.check_floor(keep_from)?;
        self.check_pinned_store_floor(keep_from).await?;
        // The log compares the next slot and writer fence when the caller appends.
        Ok(Some((writer_epoch, clock)))
    }

    /// A pin keeps the Store's history from its time, so that a fork at the pin's time is always restorable: the floor
    /// may not pass the last batch at or before the oldest pin.
    async fn check_pinned_store_floor(&self, keep_from: u64) -> Result<()> {
        let head = self.database.state().transactions.head().clone();
        for (_, pin) in head.meta.live_pins(None) {
            let held = match pin.after {
                Some(after) => after,
                None => rtdb_fold_persisted::persisted::batch_at(&head, &self.database.buffers, pin.time).await?,
            };
            if keep_from > held {
                return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.store/pinned", "A pin holds the Store's history below the purge floor"));
            }
        }
        Ok(())
    }

    pub(super) async fn require_store_writer_prefix(&mut self, writer_epoch: AppendAuthority, head: Lsn) -> Result<()> {
        // A successor can fence the writer without adding any log record.
        let Some(confirmed) = self.database.db_log.fresh_head().await.and_then(|head| head.held_at(writer_epoch.epoch)).map_err(segment_log_error)? else {
            self.database.seat.epoch = None;
            self.database.writes().withdraw_writer();
            return Err(no_writer());
        };
        if confirmed != head {
            tracing::debug!(database = %self.database.options.database, epoch = ?writer_epoch.epoch, applied = ?head, ?confirmed,
                "The quorum-confirmed log head differs from the writer's applied head");
            return Err(prefix_unsettled("The quorum-confirmed log head differs from the writer's applied head"));
        }
        self.database.require_authority(writer_epoch)
    }

    pub(super) fn settled_store_writer(&self) -> Result<AppendAuthority> {
        let writer_epoch = self.database.authority()?;
        self.database.erasure().require_armed_erasure()?;
        let state = self.database.state();
        let writer = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?;
        if writer.acknowledged != state.head {
            return Err(prefix_unsettled("The writer's acknowledged and applied log positions differ"));
        }
        if writer.next != next(state.head)? {
            return Err(prefix_unsettled("The writer has reserved a log position beyond the applied prefix"));
        }
        if state.transactions.recover_pending().is_some() {
            return Err(prefix_unsettled("A transaction on the applied log prefix is awaiting settlement"));
        }
        Ok(writer_epoch)
    }
}

fn prefix_unsettled(reason: &'static str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, "rtdb.store/writer-prefix-unsettled", reason)
}
