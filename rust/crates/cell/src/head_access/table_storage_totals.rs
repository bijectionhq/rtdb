use rtdb_fold_persisted::{census::TableTotals, durable_roots::{ColdRoot, StoredRoots}};
use rtdb_log::scoped_head::HeadObservation;
use rtdb_cell_registers::standing::{HeldSuspension, Standing};
use rtdb_database::delivery::cleared::NoErasable;
use rtdb_storage_encoding::coord::TerminalCut;
use rtdb_value::timestamp::Timestamp;

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod totals_step;
use totals_step::HeadFate;

#[derive(Debug)]
pub enum TotalsContents {
    Exact(TableTotals),
    WriterQuarantined,
}

/// Where totals were read. A recorded head also names its position in the log, which differs from the version on a
/// database that was imported.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TotalsCut {
    pub version: Version,
    pub log_position: Option<Lsn>,
    pub time_micros: Option<i64>,
}

#[derive(Debug)]
pub struct TotalsAt {
    pub version: u64,
    pub cut: TotalsCut,
    /// Every batch above `cut` is timed at or after this moment. Without totals it is only the time of the read.
    pub as_of: Timestamp,
    pub contents: TotalsContents,
}

#[derive(Debug)]
pub enum StorageTotals {
    At(TotalsAt),
    HeadChanged(ChangedHead),
}

#[derive(Debug)]
pub struct ChangedHead {
    pub version: u64,
    pub cut: TotalsCut,
    pub held: Option<HeldSuspension>,
}

/// The totals at one cut, before the masks they stand under are confirmed.
struct Counted {
    version: u64,
    cut: TotalsCut,
    as_of: Timestamp,
    tables: TableTotals,
    /// Absent for an empty birth root, which counted no row.
    reader: Option<rtdb_writer::WriterHandle>,
}

impl Counted {
    /// The totals at the durable end of the log of an awake database.
    ///
    /// The order of the log proves `as_of`: `RecordOrder::check` refuses a batch whose time lies below the one of its
    /// predecessor, so no batch above the cut has an earlier time than the last one in the totals. That holds for a batch
    /// in flight and for one of a later writer. The end itself is a fresh quorum round, so it holds every commit that was
    /// acknowledged before. Where the segment was replaced meanwhile the read refuses `rtdb/head-moved`, and the head is read
    /// again.
    async fn awake(log: &DatabaseLog, observed: &HeadObservation, inventory: Option<&FootprintInventory>) -> Result<Self> {
        let opener = &inventory.ok_or_else(no_inventory)?.0;
        let reader = opener.reader_at_head(log.clone(), observed.head.clone(), opener.store().as_ref()).await?;
        // It reads the masks afresh as well, and the totals below stand under them.
        if reader.pending_lineage_masks().await? { return Err(masks_changed()); }
        let (tables, as_of) = reader.table_totals_at(None).await?;
        let head = reader.applied_frontier().await?;
        let cut = TotalsCut {
            version: head.version, log_position: None, time_micros: head.cut.predecessor_time().map(|time| time.0),
        };
        Ok(Self { version: observed.head.version.0, cut, as_of, tables, reader: Some(reader) })
    }

    async fn release(self) -> Result<Cleared<StorageTotals>> {
        let Self { version, cut, as_of, tables, reader } = self;
        let totals = StorageTotals::At(TotalsAt { version, cut, as_of, contents: TotalsContents::Exact(tables) });
        let Some(reader) = reader else { return Ok(Cleared::unerasable(totals, NoErasable::TableTotals)) };
        Cleared::under_recorded_masks(totals, &reader, cut.version.0).await?.ok_or_else(masks_changed)
    }
}

/// What a recorded head says of its totals: the cut, and the totals where they are asked for.
struct RecordedRead {
    cut: TotalsCut,
    totals: Option<RecordedTotals>,
}

struct RecordedTotals {
    tables: TableTotals,
    moment_time: Timestamp,
    reader: Option<rtdb_writer::WriterHandle>,
}

fn no_inventory() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::STORAGE_UNAVAILABLE, "The root of the table totals is unavailable on this node")
}

fn unread_totals() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::STORAGE_UNAVAILABLE, "The totals of the recorded head were not read")
}

fn masks_changed() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::MASKS_CHANGED, "The table totals await an erase-aware cut")
}

fn head_changing() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::HEAD_CHANGING, "The database's recorded head changed while its table totals were read")
}

impl HeadAccess {
    /// The live rows and the bytes of each table of a database, at one cut. Totals leave only while the masks they were computed under still hold every committed
    /// erase of the family, checked last. They refuse `rtdb.census/masks-changed` otherwise, until the writer commits the
    /// inherited mask and so advances the head.
    ///
    /// `expected` is the head that the totals belong to, for a caller that holds a park or a suspension of it. An awake
    /// database needs none: its totals name their own cut.
    pub async fn table_storage_totals(
        &self, pool: &str, database: AdmittedDatabase, expected: Option<u64>, inventory: Option<&FootprintInventory>,
    ) -> Result<Cleared<StorageTotals>> {
        let db = Db(database.uuid());
        let here = Pool::new(pool);
        let pool = self.logs.of(&here).await?;
        for _ in 0..3 {
            if let Some(totals) = self.totals_of_head(&here, &pool, db, expected, inventory).await? {
                return Ok(totals);
            }
        }
        Err(head_changing())
    }

    /// The totals of the head as it stands now, or `None` where the head moved during the read.
    async fn totals_of_head(
        &self, here: &Pool, pool: &rtdb_log::PoolLog, db: Db, expected: Option<u64>, inventory: Option<&FootprintInventory>,
    ) -> Result<Option<Cleared<StorageTotals>>> {
        let observed = head_evidence::observe(pool, db).await?;
        if !totals_step::is_asked_head(expected, observed.head.version.0) {
            return self.changed_head(here, pool, db, observed, inventory).await.map(Some);
        }
        self.ended_or_moved(here, db, &observed.head).await?;
        if !matches!(observed.head.value, Head::Open { .. }) {
            return self.recorded_totals(here, pool, db, &observed, inventory).await;
        }
        match self.awake_totals(here, pool, db, &observed, inventory).await {
            Err(error) if error.code == rtdb_log::errors::HEAD_MOVED => Ok(None),
            totals => totals.map(Some),
        }
    }

    /// The totals of a head that no writer appends behind, or `None` where the head moved during the read. Nothing is in
    /// flight there, and the fence is durable before the head is looked at again, so whoever wakes the database reads it.
    async fn recorded_totals(
        &self, here: &Pool, pool: &rtdb_log::PoolLog, db: Db, observed: &HeadObservation,
        inventory: Option<&FootprintInventory>,
    ) -> Result<Option<Cleared<StorageTotals>>> {
        let log = pool.database(db.0);
        let quarantined = self.is_quarantined_at(&log, db, observed).await?;
        let read = totals_at(&log, observed, inventory, !quarantined).await;
        let counted = if quarantined || self.incident_pending(db).await? { None } else {
            let RecordedRead { cut, totals } = read?;
            let RecordedTotals { tables, moment_time, reader } = totals.ok_or_else(unread_totals)?;
            let keepers = rtdb_log::KeeperTime::new(&log).witness().await?.upper();
            let read_time = totals_step::read_time(keepers.0, moment_time.0);
            let as_of = Timestamp(self.registers.control_records().advance_census_fence(&self.cell, db, read_time).await?);
            Some(Counted { version: observed.head.version.0, cut, as_of, tables, reader })
        };
        let current = head_evidence::observe(pool, db).await?;
        if !totals_step::stood_still(observed.head.version.0, current.head.version.0) { return Ok(None); }
        self.ended_or_moved(here, db, &current.head).await?;
        Ok(Some(match counted {
            Some(counted) => counted.release().await?,
            None => unknown_totals(&log, observed, inventory).await?,
        }))
    }

    /// The totals of an awake database. No writer waits for it: the totals are read on a copy ([`Counted::awake`]).
    async fn awake_totals(
        &self, here: &Pool, pool: &rtdb_log::PoolLog, db: Db, observed: &HeadObservation,
        inventory: Option<&FootprintInventory>,
    ) -> Result<Cleared<StorageTotals>> {
        let log = pool.database(db.0);
        if self.is_quarantined_at(&log, db, observed).await? { return unknown_totals(&log, observed, inventory).await; }
        let read = Counted::awake(&log, observed, inventory).await;
        if self.incident_pending(db).await? { return unknown_totals(&log, observed, inventory).await; }
        let counted = read?;
        self.ended_or_moved(here, db, &head_evidence::observe(pool, db).await?.head).await?;
        counted.release().await
    }

    async fn incident_pending(&self, db: Db) -> Result<bool> {
        Ok(self.registers.control_records().quarantine(&self.cell, db).await?.is_some_and(|record| record.active()))
    }

    async fn is_quarantined_at(&self, log: &DatabaseLog, db: Db, observed: &HeadObservation) -> Result<bool> {
        Ok(Standing::read_live(log, &observed.head).await?.is_quarantined() || self.incident_pending(db).await?)
    }

    async fn changed_head(
        &self, here: &Pool, pool: &rtdb_log::PoolLog, db: Db, mut observed: HeadObservation, inventory: Option<&FootprintInventory>,
    ) -> Result<Cleared<StorageTotals>> {
        let log = pool.database(db.0);
        for _ in 0..3 {
            self.ended_or_moved(here, db, &observed.head).await?;
            let version = observed.head.version.0;
            let held = Standing::read_live(&log, &observed.head).await?.held_at(db, version, recorded_cut(&observed).position);
            let read = totals_at(&log, &observed, inventory, false).await;
            observed = head_evidence::observe(pool, db).await?;
            if totals_step::stood_still(version, observed.head.version.0) {
                let RecordedRead { cut, .. } = read?;
                let changed = StorageTotals::HeadChanged(ChangedHead { version, cut, held });
                return Ok(Cleared::unerasable(changed, NoErasable::TableTotals));
            }
        }
        Err(head_changing())
    }
}

/// The recorded cut of a quarantined database, without totals.
async fn unknown_totals(
    log: &DatabaseLog, observed: &HeadObservation, inventory: Option<&FootprintInventory>,
) -> Result<Cleared<StorageTotals>> {
    let RecordedRead { cut, .. } = totals_at(log, observed, inventory, false).await?;
    let as_of = rtdb_log::KeeperTime::new(log).witness().await?.upper();
    let at = TotalsAt { version: observed.head.version.0, cut, as_of, contents: TotalsContents::WriterQuarantined };
    Ok(Cleared::unerasable(StorageTotals::At(at), NoErasable::TableTotals))
}

impl HeadAccess {
    /// Refuses a read of `db` in `here` whose head ended: `Moved{pool, generation}` from the route when it moved pools,
    /// `Gone` otherwise.
    pub(super) async fn ended_or_moved(&self, here: &Pool, db: Db, head: &logkeeper_proto::Versioned<Head>) -> Result<()> {
        let log = self.logs.of(here).await?.database(db.0);
        log.require_not_moving(head).await.map_err(rtdb_log::log_error)?;
        let ended = match &head.value {
            Head::Ended { .. } => true,
            Head::Sealed { .. } | Head::Open { .. } => false,
        };
        match totals_step::head_fate(rtdb_cell_registers::pool_name::holder(head)? != *here, ended) {
            HeadFate::Moved => Err(self.registers.control_records().departure(&self.cell, here, db, head).await?.refusal()),
            HeadFate::Ended => Err(Anomaly::ended()),
            HeadFate::Here => Ok(()),
        }
    }
}

fn recorded_cut(observed: &HeadObservation) -> TerminalCut {
    TerminalCut { position: observed.head.value.recorded().0, time_micros: observed.cut.time_micros }
}

async fn totals_at(
    log: &DatabaseLog, observed: &HeadObservation, inventory: Option<&FootprintInventory>, totals: bool,
) -> Result<RecordedRead> {
    let TerminalCut { position, time_micros } = recorded_cut(observed);
    let at = |version| TotalsCut { version, log_position: Some(Lsn(position)), time_micros };
    let opener = &inventory.ok_or_else(no_inventory)?.0;
    if totals_step::inspect_birth_step(position, matches!(observed.head.value, Head::Sealed { .. })) {
        let store = opener.store();
        if let Some(image) = StoredRoots(store.as_ref()).image_of_head(&log.db, &observed.head).await?
            && let ColdRoot::Empty { lost: None, .. } = image.decode()?
        {
            let totals = totals.then(|| RecordedTotals {
                tables: TableTotals::new(), moment_time: Timestamp::MIN, reader: None,
            });
            return Ok(RecordedRead { cut: at(Version(0)), totals });
        }
    }
    let reader = opener.recorded_reader_at_head(log.clone(), observed.head.clone()).await?;
    let cut = at(reader.applied_frontier().await?.version);
    if !totals { return Ok(RecordedRead { cut, totals: None }); }
    let (tables, moment_time) = reader.table_totals_at(time_micros.map(Timestamp)).await?;
    Ok(RecordedRead { cut, totals: Some(RecordedTotals { tables, moment_time, reader: Some(reader) }) })
}

#[cfg(test)]
mod tests;
