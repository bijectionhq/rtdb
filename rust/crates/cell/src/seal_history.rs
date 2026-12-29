//! The kept history of a database as a client pages through it: its committed packets, and its restores from the newest back.
//!
//! Every answer rests on packets of the archive, because the log gives its records without a proof. So a page ends where the
//! archive ends, and a record that is committed and not archived yet is unsealable until it is.

use futures::TryStreamExt as _;
use rtdb_cell_registers::{
    pool_logs::ScopedLog,
    records::{ControlRecords, Departure, RouteGeneration},
};
use rtdb_domain::placement::DbRef;
use rtdb_log::{CommittedPacket, StorageRefusal};
use rtdb_reclaim_ledger::receipt_seals::{self, KeptRestore};
use rtdb_seal_history::{ChainEnd, HistoryError, RestoreChainPage};
use rtdb_storage_encoding::{coord::{DatabaseId, Lsn, Version}, restore_interval::{RestoreMark, UndoneSpan}};
use rtdb_store::register::{Cell, Db, Pool};

use crate::floor_evidence::{FloorEvidence, birth_packet, raised_floor, restorable_floor};
use crate::head_evidence;
use crate::observed::Observed;

pub use crate::stored_seal_history::StoredSealHistory;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restore_walk;

use page_step::{Begin, RestoreSource, begin, ends};
use restore_walk::{Next, RestoreWalk};

type Result<T> = std::result::Result<T, HistoryError<RouteGeneration>>;

impl StoredSealHistory {
    /// The archived packet that holds the record of `db` at `at`. `None` says that it is not archived, and not that nothing was
    /// committed there.
    pub async fn packet_at(&self, log: &ScopedLog, db: Db, at: Lsn) -> rtdb_value::error::Result<Option<CommittedPacket>> {
        self.archive(log, db).cut(at).await
    }

    /// The restore whose record is at `at`.
    async fn restore_at(&self, log: &ScopedLog, db: Db, at: Lsn) -> Result<KeptRestore> {
        receipt_seals::restore_opening(&self.store, &self.domain, db.0, at, log.log.as_ref()).await?.ok_or(HistoryError::Unsealable)
    }

    /// The restore whose record made `version`.
    async fn restore_of(&self, log: &ScopedLog, db: Db, version: Version) -> Result<KeptRestore> {
        receipt_seals::restore_marker(&self.store, &self.domain, db.0, version, log.log.as_ref()).await?.ok_or(HistoryError::Unsealable)
    }
}

/// One database in one pool, whose kept history is read.
pub struct SealHistoryRead {
    records: ControlRecords,
    cell: Cell,
    pool: Pool,
    log: ScopedLog,
    db: Db,
}

impl SealHistoryRead {
    pub(crate) fn new(records: ControlRecords, cell: Cell, pool: Pool, log: ScopedLog, db: Db) -> Self {
        Self { records, cell, pool, log, db }
    }

    pub fn address(&self) -> DbRef { self.log.scope.db(self.db.0) }

    /// At most `max` whole packets that follow the record at `after`, in order and without a gap. `Lsn(0)` is before the birth.
    /// The packet that holds `through` ends the page, also where it goes on beyond it.
    pub async fn page(&self, history: &StoredSealHistory, after: Lsn, through: Lsn, max: usize) -> Result<Vec<CommittedPacket>> {
        if !page_step::anchor(after.0, through.0) { return Err(HistoryError::Discontinuous); }
        self.check_kept(history, after, through).await?;
        let packets = history.archive(&self.log, self.db).packets_after(after, through, max).await?;
        // The floor may have passed the page while the archive was read.
        self.check_kept(history, after, through).await?;
        if packets.is_empty() && page_step::expects_packets(after.0, through.0, max) { return Err(HistoryError::Unsealable); }
        let mut at = after;
        for packet in &packets {
            if !page_step::follows(at.0, packet.first().0) { return Err(HistoryError::Discontinuous); }
            at = packet.last();
        }
        Ok(packets)
    }

    /// The database as the pool has it. Another pool answers for one that left.
    async fn observe(&self) -> Result<Observed> {
        let observed = head_evidence::observe(&self.records, &self.cell, &self.log, self.db).await?;
        observed.record.value.require_not_moving()?;
        if !observed.left() { return Ok(observed); }
        Err(match self.records.departure(&self.cell, &self.pool, self.db, observed.life()).await? {
            Departure::Moved(route) => HistoryError::Moved { pool: route.pool, route_generation: route.generation },
            Departure::Gone => HistoryError::Retired(0),
        })
    }

    /// Refuses a page that begins below the floor or has an end that a restore undid.
    async fn check_kept(&self, history: &StoredSealHistory, after: Lsn, through: Lsn) -> Result<()> {
        let observed = self.observe().await?;
        if let Some((floor, _)) = raised_floor(&self.log, &observed, Some(history)).await?
            && let Some(end) = page_step::retired_at(after.0, floor.0)
        {
            return Err(HistoryError::Retired(end));
        }
        let Some(last) = observed.record.value.last_restore().committed else { return Ok(()) };
        let last = history.restore_at(&self.log, self.db, Lsn(last.frame)).await?;
        let asked = ends(after.0, through.0);
        for boundary in asked.first.into_iter().chain(asked.last).map(Lsn) {
            let version = self.version_at(history, boundary).await?;
            if let Some(mark) = self.undone(history, last.clone(), version).await? { return Err(HistoryError::Undone(mark)); }
        }
        Ok(())
    }

    /// The version of the record at `at`. It decides only which answer is refused, so the word of the log is enough where the
    /// archive does not have the record yet.
    async fn version_at(&self, history: &StoredSealHistory, at: Lsn) -> Result<Version> {
        if let Some(packet) = history.packet_at(&self.log, self.db, at).await? {
            return packet.frame(at).map(|frame| frame.cut.version()).ok_or(HistoryError::Discontinuous);
        }
        let mut frames = self.log.log.read(DatabaseId::from(self.db.0), at, at).map_err(StorageRefusal::anomaly)?;
        let (_, frame) = frames.try_next().await.map_err(StorageRefusal::anomaly)?.ok_or(HistoryError::Unsealable)?;
        Ok(frame.cut.version())
    }

    /// The newest restore that undid `version`, looked for from `restore` back. The markers fall along the chain, so none before
    /// the first one at or below `version` can cover it.
    async fn undone(&self, history: &StoredSealHistory, mut restore: KeptRestore, version: Version) -> Result<Option<RestoreMark>> {
        loop {
            let fields = &restore.opening.fields;
            if !page_step::marker_can_undo(fields.marker_version.0, version.0) { return Ok(None); }
            if (UndoneSpan { cap: fields.cap_position.0, marker: fields.marker_version.0 }).contains(version.0) {
                return Ok(Some(fields.link().mark()));
            }
            let Some(previous) = fields.previous_marker else { return Ok(None) };
            restore = history.restore_of(&self.log, self.db, previous).await?;
        }
    }

    /// At most `max` restores of a live database, from the newest one back, or from the one that made `from_marker`.
    /// `writer_epoch` is the epoch that a caller bound its read to.
    pub async fn restore_chain(
        &self, history: &StoredSealHistory, writer_epoch: Option<u64>, from_marker: Option<u64>, max: usize,
    ) -> Result<RestoreChainPage<KeptRestore, FloorEvidence>> {
        let observed = self.observe().await?;
        let ended = match &observed.standing {
            rtdb_cell_registers::standing::Standing::Ended(decision) => Some(crate::observed::end_position(decision)),
            rtdb_cell_registers::standing::Standing::Live { .. } => None,
        };
        if let RestoreSource::Retired(end) = page_step::restore_source(ended) { return Err(HistoryError::Retired(end)); }
        if let Some(epoch) = writer_epoch { head_evidence::require_scope(&self.log, &observed, epoch)?; }
        let last = match observed.record.value.last_restore().committed {
            Some(last) => Some(history.restore_at(&self.log, self.db, Lsn(last.frame)).await?),
            None => None,
        };
        let floor = observed.record.value.retained().floor.position;
        let start = match begin(from_marker, floor, last.as_ref().map(|last| last.marker_version().0)) {
            Begin::At(marker) => Version(marker),
            Begin::NothingRestored => return Ok(RestoreChainPage { entries: Vec::new(), end: ChainEnd::Birth }),
            Begin::NoMarker => return Err(HistoryError::Discontinuous),
            Begin::Unknown => return Err(HistoryError::Unsealable),
        };
        self.walk_restores(history, &observed, last.as_ref(), RestoreWalk::from(start, floor, max)).await
    }

    async fn walk_restores(
        &self, history: &StoredSealHistory, observed: &Observed, last: Option<&KeptRestore>, mut walk: RestoreWalk,
    ) -> Result<RestoreChainPage<KeptRestore, FloorEvidence>> {
        let mut entries = Vec::new();
        let end = loop {
            let marker = match walk.next() {
                Next::Read(marker) => marker,
                Next::More(marker) => break ChainEnd::More(marker),
                Next::Birth => break ChainEnd::Birth,
                Next::Floor => {
                    let birth = birth_packet(&self.log, observed, Some(history)).await?;
                    break ChainEnd::Floor(restorable_floor(&self.log, observed, birth.as_ref(), Some(history)).await?);
                }
            };
            let entry = match page_step::head_restore(marker.0, last.map(|entry| (entry.marker_version().0, entry))) {
                Some(entry) => entry.clone(),
                None => self.predecessor(history, marker).await?,
            };
            walk = walk.take(&entry.opening.fields).ok_or(HistoryError::Discontinuous)?;
            entries.push(entry);
        };
        Ok(RestoreChainPage { entries, end })
    }

    /// The restore that made `version`, which a later restore names as the one before it.
    pub async fn predecessor(&self, history: &StoredSealHistory, version: Version) -> Result<KeptRestore> {
        history.restore_of(&self.log, self.db, version).await
    }
}
