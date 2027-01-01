//! The park of a writer: it stops, flushes, cuts a root exact at the head, and puts the log at rest on it.
//!
//! The log parks itself for the writer that holds it. So everything that the parked database needs is stored before: the root,
//! the proofs of its records, and what the control plane must do for it while nobody serves it.

use rtdb_fold_contract::obligations::Disposition;
use rtdb_history::attachment::due::{DueSet, ReportPosition};
use rtdb_log::{CommittedPacket, Generation, MutationError, RtdbLog, StorageRefusal, VerifiedAppend, errors::no_writer};
use rtdb_reclaim_ledger::collection::{CollectionRecords, ParkAdmission};
use rtdb_storage_encoding::coord::{Lsn, Version, WriterEpoch};
use rtdb_value::error::{Anomaly, Result};

use super::{AppendAuthority, WriterCore, flush::CutRoot, seat::{SeatLifecycle, SeatStatus}};
use crate::home_log::ends_writer;

#[path = "park_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod park_step;
use park_step::Rest;

/// The cut that a parked database rests at.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParkedEnd {
    pub through: Lsn,
    pub version: Version,
    /// The latest time that a restore may name.
    pub time_micros: Option<i64>,
    /// The newest masking record of the log.
    pub last_masking: Lsn,
}

/// A log that its writer put at rest.
#[derive(Clone, Debug)]
pub struct ColdParked {
    /// The generation that the writer parked from.
    pub generation: Generation,
    pub end: ParkedEnd,
    /// The last append of the tenure. `None` where the writer appended nothing.
    pub last: Option<VerifiedAppend>,
    pub due: DueSet,
    pub owes_maintenance: bool,
    /// The first record past a suspension's fence that commits more than erasure.
    pub non_erase_at: Option<u64>,
}

/// A park whose root and proofs are stored.
struct Prepared {
    root: CutRoot,
    end: ParkedEnd,
    due: DueSet,
    owes_maintenance: bool,
    non_erase_at: Option<u64>,
    /// Taken by the writer that cut the root. Only that writer can park the log on it and register it.
    admission: ParkAdmission,
}

impl SeatStatus<'_> {
    /// The present hold of the writer of `epoch`, and the packet of its tenure that ends at `through`. Refuses an end that an
    /// earlier writer committed.
    pub(super) async fn committed_tenure(&self, epoch: WriterEpoch, through: Lsn) -> Result<(Generation, CommittedPacket)> {
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        if !park_step::holds_tenure(seat.closed(), seat.authority().epoch.0, epoch.0) { return Err(no_writer()); }
        let packet = self.database.write_view().applied_packet(through).await?.ok_or_else(no_writer)?;
        let own = packet.frame(through).is_some_and(|frame| park_step::of_tenure(frame.epoch.0, epoch.0));
        if !park_step::packet_at_end(packet.last().0, through.0, own) { return Err(no_writer()); }
        Ok((seat.generation(), packet))
    }
}

impl WriterCore {
    /// Returns the single writer's authority once home holds the full history for a park.
    pub(super) async fn prepare_park(&mut self) -> Result<AppendAuthority> {
        self.refresh().await?;
        Ok(self.settled_prefix()?.authority)
    }
}

impl SeatLifecycle<'_> {
    /// Stops admitting writes, flushes, stores a root exact at the head, reports what the database will owe, and puts its log at
    /// rest on that root. Then no writer is left here.
    ///
    /// A refusal leaves the writer serving, also one of the control plane, which nothing may outlive: a parked database has
    /// nobody else to say what it owes. Once the log was asked to park and did not answer, the seat is left, and whoever comes
    /// next asks the log. A root register that already covers a cut past the head refuses `rtdb/root-regressed` before that.
    pub async fn park_cold(&mut self) -> Result<ColdParked> {
        let writer_epoch = self.database.prepare_park().await?;
        let opened = self.begin_parking()?;
        let parked = self.park_opened(writer_epoch, opened).await;
        // The seat is left where the log is at rest, and where nobody knows.
        self.end_parking(self.database.seat.phase.writer().is_none());
        parked
    }

    async fn park_opened(&mut self, writer_epoch: AppendAuthority, opened: Lsn) -> Result<ColdParked> {
        let prepared = self.prepare_rest(writer_epoch, opened).await?;
        let Prepared { root, end, due, owes_maintenance, non_erase_at, admission } = prepared;
        let store = std::sync::Arc::clone(&self.database.store);
        let stored = root.store(store.as_ref(), self.database.options.database, writer_epoch).await?;
        self.report_due(writer_epoch, &due).await?;
        let seat = std::sync::Arc::clone(self.database.db_log.seat().ok_or_else(no_writer)?);
        let generation = seat.generation();
        let parked = seat.park(end.through, stored.image.digest()).await;
        let rest = park_step::rest(reply_of(&parked));
        if let (Rest::Stays, Err(refused)) = (rest, parked) { return Err(refused.anomaly()); }
        let last = seat.last_append();
        self.withdraw().await;
        parked.map_err(MutationError::anomaly)?;
        // The log is at rest, so no failure from here on says that it is not.
        self.register_rest(writer_epoch, admission, stored).await.map_err(Anomaly::with_prior_use_unknown)?;
        Ok(ColdParked { generation, end, last, due, owes_maintenance, non_erase_at })
    }

    /// Everything of a park that can still be refused without a trace in the log.
    async fn prepare_rest(&mut self, writer_epoch: AppendAuthority, opened: Lsn) -> Result<Prepared> {
        self.database.erasure_work().finish_owed_erasure().await?;
        if self.owes_masks() { self.database.apply_lineage_masks().await?; }
        let owes_maintenance = self.database.flush_writer().flush_down(writer_epoch).await?;
        self.database.refresh().await?;
        if !self.database.flush_read().settled_for_flush(writer_epoch)? {
            return Err(Anomaly::from_code(crate::errors::PARK_UNSETTLED,
                "A write is still applying or awaiting settlement; park again once it settles"));
        }
        self.database.flush_writer().cover_before_park(writer_epoch).await?;
        self.database.flush_writer().log_punctures(writer_epoch).await?;
        self.database.flush_writer().open_for_checkpoint(writer_epoch).await?;
        let end = self.database.require_prefix()?.head;
        let non_erase_at = self.database.write_view().non_erase_through(end).await?;
        // The register's own refusal would come once the log is at rest, where every later wake would meet it again.
        let admission = CollectionRecords::new(self.database.store.as_ref())
            .admit_park(self.database.options.database, writer_epoch.epoch, end.0).await?;
        self.archive_through(writer_epoch, end).await?;
        let (root, end, due) = self.park_root(writer_epoch, opened, end).await?;
        Ok(Prepared { root, end, due, owes_maintenance, non_erase_at, admission })
    }

    /// Whether an ancestor's erase is unresolved, or no record of this database names it yet.
    fn owes_masks(&self) -> bool {
        self.database.erasure_reader.reading().is_some_and(|read| {
            read.erasures().has_unresolved()
                || self.database.unapplied_lineage_masks(read.mark()).map_or(false, |erases| !erases.is_empty())
        })
    }

    /// Tells the control plane what the parked database will owe, where one listens.
    async fn report_due(&self, writer_epoch: AppendAuthority, due: &DueSet) -> Result<()> {
        let Some(reporter) = self.database.options.due_reporter.clone() else { return Ok(()) };
        reporter.report(self.database.options.database, ReportPosition::before_park(writer_epoch.epoch.0), due).await?;
        Ok(())
    }

    /// Stores the proofs that only this writer holds. A gap that an earlier writer left does not hold up the park. It keeps the
    /// records of the parked log, as it does under a writer.
    async fn archive_through(&self, writer_epoch: AppendAuthority, end: Lsn) -> Result<()> {
        let feed = self.database.archive_feed(writer_epoch);
        feed.archive(end).await?;
        if let Some(at) = self.database.archive_source().first_unarchived(self.database.log().as_ref(), end).await? { feed.report_gap(at); }
        Ok(())
    }

    async fn park_root(&mut self, writer_epoch: AppendAuthority, opened: Lsn, end: Lsn) -> Result<(CutRoot, ParkedEnd, DueSet)> {
        let version = self.database.require_prefix()?.stream.version(end)?;
        let chain = self.database.flush_read().chain_at(version).await?;
        let last_masking = Lsn(park_step::masked_through(self.database.require_prefix()?.last_masking().0, end.0));
        let history_floor = self.database.floor_in_force().await?.position;
        let applied = &self.database.require_prefix()?.transactions.head().meta;
        let (reached, window) = (applied.head().system_time, applied.readable_window());
        let lane = self.database.history_lane(reached, window).await?;
        let root = self.database.flush_writer().cut_root(writer_epoch, end, chain, last_masking, history_floor, lane, Vec::new()).await?;
        let (_, due) = self.database.erasure().due_report(park_step::root_moved(root.through.0, opened.0), Disposition::Parked).await?;
        let time = self.database.fork_history().restore_cap_time(version).await?;
        Ok((root, ParkedEnd { through: end, version, time_micros: time.map(|time| time.0), last_masking }, due))
    }

    async fn register_rest(
        &self, writer_epoch: AppendAuthority, admission: ParkAdmission, stored: super::flush::StoredCut,
    ) -> Result<()> {
        let log = self.database.log();
        let installed = log.durable_root(self.database.db_log.database_id()).await.map_err(StorageRefusal::anomaly)?
            .ok_or_else(|| Anomaly::gone("The database has no log"))?;
        self.database.flush_read().register_parked_root(writer_epoch, &installed, admission, stored).await?;
        let _ = self.database.write_view().drop_parked_history(log.as_ref(), &installed).await;
        Ok(())
    }
}

/// What the log said of the park, as the verdict on the writer reads it.
fn reply_of(parked: &std::result::Result<(), MutationError>) -> park_step::Reply {
    match parked {
        Ok(()) => park_step::Reply::Parked,
        Err(MutationError::Unknown) => park_step::Reply::Unknown,
        Err(MutationError::Refused(why)) => park_step::Reply::Refused { ends: ends_writer(*why) },
    }
}
