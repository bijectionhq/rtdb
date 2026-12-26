use rtdb_fold_persisted::{census::Aggregate, durable_roots::{ColdImage, ColdRoot}};
use rtdb_format::census::CensusRegister;
use rtdb_log::scoped_head::HeadObservation;
use rtdb_cell_records::standing::{HeldSuspension, Standing};
use rtdb_database::delivery::cleared::NoErasable;
use rtdb_value::coord::TerminalCut;
use rtdb_value::timestamp::Timestamp;

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod logical_census_step;
use logical_census_step::HeadFate;

#[derive(Debug)]
pub enum CensusContents {
    Exact(Aggregate),
    WriterQuarantined,
}

/// What a census is asked for.
#[derive(Clone, Copy, Debug, Default)]
pub struct CensusAsk {
    /// The head that the totals belong to, for a caller that holds a park or a suspension of it. An awake database needs
    /// none: its totals name their own cut.
    pub expected: Option<u64>,
    /// The time below which no batch may be missing from the totals.
    pub final_at: Option<Timestamp>,
}

impl CensusAsk {
    /// The totals of exactly the head at `version`.
    pub fn of_head(version: u64) -> Self { Self { expected: Some(version), final_at: None } }
}

/// Where a census was read. A recorded head also names its position in the log, which differs from the version on a
/// database that was imported.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CensusCut {
    pub version: Version,
    pub log_position: Option<Lsn>,
    pub time_micros: Option<i64>,
}

#[derive(Debug)]
pub struct CensusAt {
    pub version: u64,
    pub cut: CensusCut,
    pub register: CensusRegister,
    /// Every batch above `cut` is timed at or after this moment. Without totals it is only the time of the read.
    pub as_of: Timestamp,
    pub contents: CensusContents,
}

#[derive(Debug)]
pub enum Census {
    At(CensusAt),
    /// A batch timed before the moment asked for can still follow `cut`.
    NotFinal { version: u64, cut: CensusCut, as_of: Timestamp },
    HeadChanged(CensusHead),
}

#[derive(Debug)]
pub struct CensusHead {
    pub version: u64,
    pub cut: CensusCut,
    pub held: Option<HeldSuspension>,
    pub register: CensusRegister,
}

/// The totals at one cut, before the masks they stand under are confirmed.
struct Counted {
    version: u64,
    cut: CensusCut,
    register: CensusRegister,
    as_of: Timestamp,
    aggregate: Aggregate,
    /// Absent for an empty birth root, which counted no row.
    reader: Option<rtdb_writer::WriterHandle>,
}

impl Counted {
    /// The totals at the durable end of the log of an awake database.
    ///
    /// The order of the log proves `as_of`: `RecordOrder::check` refuses a batch whose census time lies below the one of its
    /// predecessor, so no batch above the cut has an earlier time than the last one in the totals. That holds for a batch
    /// in flight and for one of a later writer. The end itself is a fresh quorum round, so it holds every commit that was
    /// acknowledged before. Where the segment was replaced meanwhile the read refuses `rtdb/head-moved`, and the head is read
    /// again.
    async fn awake(log: &DatabaseLog, observed: &HeadObservation, inventory: Option<&FootprintInventory>) -> Result<Self> {
        let opener = &inventory.ok_or_else(no_inventory)?.0;
        let reader = opener.reader_at_head(log.clone(), observed.head.clone(), opener.store().as_ref()).await?;
        // It reads the masks afresh as well, and the totals below stand under them.
        if reader.pending_lineage_masks().await? { return Err(masks_changed()); }
        let register = reader.applied_census_register().await?;
        let (aggregate, as_of) = reader.recorded_census_at(None).await?;
        let head = reader.applied_frontier().await?;
        let cut = CensusCut {
            version: head.version, log_position: None, time_micros: head.cut.predecessor_time().map(|time| time.0),
        };
        Ok(Self { version: observed.head.version.0, cut, register, as_of, aggregate, reader: Some(reader) })
    }

    /// The writer grants no time below `mark` to a batch above it, so the totals are final up to there if they hold it.
    fn marked(self, mark: rtdb_writer::writer::IdleMark) -> Self {
        let as_of = logical_census_step::final_after_mark(self.cut.version.0, mark.at.0, self.as_of.0, mark.time.0);
        Self { as_of: Timestamp(as_of), ..self }
    }

    async fn release(self, ask: CensusAsk) -> Result<Cleared<Census>> {
        let Self { version, cut, register, as_of, aggregate, reader } = self;
        if !logical_census_step::is_final(ask.final_at.map(|at| at.0), as_of.0) {
            return Ok(Cleared::unerasable(Census::NotFinal { version, cut, as_of }, NoErasable::CensusRegister));
        }
        let census = Census::At(CensusAt { version, cut, register, as_of, contents: CensusContents::Exact(aggregate) });
        let Some(reader) = reader else { return Ok(Cleared::unerasable(census, NoErasable::CensusRegister)) };
        Cleared::under_recorded_masks(census, &reader, cut.version.0).await?.ok_or_else(masks_changed)
    }
}

/// What a recorded head says of its census: the register, and the totals where they are asked for.
struct RecordedRead {
    cut: CensusCut,
    register: CensusRegister,
    totals: Option<RecordedTotals>,
}

struct RecordedTotals {
    aggregate: Aggregate,
    moment_time: Timestamp,
    reader: Option<rtdb_writer::WriterHandle>,
}

fn no_inventory() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::STORAGE_UNAVAILABLE, "The census root is unavailable on this node")
}

fn unread_totals() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::STORAGE_UNAVAILABLE, "The totals of the recorded census were not read")
}

fn masks_changed() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::MASKS_CHANGED, "The census is awaiting an erase-aware cut")
}

fn head_changing() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::HEAD_CHANGING, "The database's recorded head changed while its census was read")
}

impl HeadAccess {
    /// The census of a database. Totals leave only while the masks they were computed under still hold every committed
    /// erase of the family, checked last. They refuse `rtdb.census/masks-changed` otherwise, until the writer commits the
    /// inherited mask and so advances the head.
    pub async fn logical_census(
        &self, pool: &str, database: AdmittedDatabase, ask: CensusAsk, inventory: Option<&FootprintInventory>,
    ) -> Result<Cleared<Census>> {
        let db = Db(database.uuid());
        let here = Pool::new(pool);
        let pool = self.logs.of(&here).await?;
        for _ in 0..3 {
            if let Some(census) = self.census_of_head(&here, &pool, db, ask, inventory).await? {
                return Ok(census);
            }
        }
        Err(head_changing())
    }

    /// The census of the head as it stands now, or `None` where the head moved during the read.
    async fn census_of_head(
        &self, here: &Pool, pool: &rtdb_log::PoolLog, db: Db, ask: CensusAsk, inventory: Option<&FootprintInventory>,
    ) -> Result<Option<Cleared<Census>>> {
        let observed = head_evidence::observe(pool, db).await?;
        if !logical_census_step::is_asked_head(ask.expected, observed.head.version.0) {
            return self.changed_census_head(here, pool, db, observed, inventory).await.map(Some);
        }
        self.ended_or_moved(here, db, &observed.head).await?;
        if !matches!(observed.head.value, Head::Hot { .. }) {
            return self.recorded_census(here, pool, db, &observed, ask, inventory).await;
        }
        match self.awake_census(here, pool, db, &observed, ask, inventory).await {
            Err(error) if error.code == rtdb_log::errors::HEAD_MOVED => Ok(None),
            census => census.map(Some),
        }
    }

    /// The census of a head that no writer appends behind, or `None` where the head moved during the read. Nothing is in
    /// flight there, and the fence is durable before the head is looked at again, so whoever wakes the database reads it.
    async fn recorded_census(
        &self, here: &Pool, pool: &rtdb_log::PoolLog, db: Db, observed: &HeadObservation, ask: CensusAsk,
        inventory: Option<&FootprintInventory>,
    ) -> Result<Option<Cleared<Census>>> {
        let log = pool.database(db.0);
        let quarantined = self.census_quarantined(&log, db, observed).await?;
        let read = census_at(&log, observed, inventory, !quarantined).await;
        let counted = if quarantined || self.incident_pending(db).await? { None } else {
            let RecordedRead { cut, register, totals } = read?;
            let RecordedTotals { aggregate, moment_time, reader } = totals.ok_or_else(unread_totals)?;
            let keepers = rtdb_log::KeeperTime::new(&log).witness().await?.upper();
            let read_time = logical_census_step::read_time(keepers.0, moment_time.0);
            let as_of = Timestamp(self.registers.control_records().advance_census_fence(&self.cell, db, read_time).await?);
            Some(Counted { version: observed.head.version.0, cut, register, as_of, aggregate, reader })
        };
        let current = head_evidence::observe(pool, db).await?;
        if !logical_census_step::stood_still(observed.head.version.0, current.head.version.0) { return Ok(None); }
        self.ended_or_moved(here, db, &current.head).await?;
        Ok(Some(match counted {
            Some(counted) => counted.release(ask).await?,
            None => unknown_census(&log, observed, inventory).await?,
        }))
    }

    /// The census of an awake database. No writer waits for it: the totals are read on a copy ([`Counted::awake`]). Only a
    /// quiet database is asked for a mark of the time, and only where its last batch lies before the moment asked for.
    async fn awake_census(
        &self, here: &Pool, pool: &rtdb_log::PoolLog, db: Db, observed: &HeadObservation, ask: CensusAsk,
        inventory: Option<&FootprintInventory>,
    ) -> Result<Cleared<Census>> {
        let log = pool.database(db.0);
        if self.census_quarantined(&log, db, observed).await? { return unknown_census(&log, observed, inventory).await; }
        let mut read = Counted::awake(&log, observed, inventory).await;
        let short = logical_census_step::needs_mark(ask.final_at.map(|at| at.0), read.as_ref().ok().map(|counted| counted.as_of.0));
        if short && let Some(mark) = self.idle_mark(here, db, inventory).await {
            read = Counted::awake(&log, observed, inventory).await.map(|counted| counted.marked(mark));
        }
        if self.incident_pending(db).await? { return unknown_census(&log, observed, inventory).await; }
        let counted = read?;
        self.ended_or_moved(here, db, &head_evidence::observe(pool, db).await?.head).await?;
        counted.release(ask).await
    }

    /// Asks the writer of a quiet database for the time. `None` where it wrote a moment ago or cannot be reached: then the
    /// last batch says up to when the totals are final.
    async fn idle_mark(&self, here: &Pool, db: Db, inventory: Option<&FootprintInventory>) -> Option<rtdb_writer::writer::IdleMark> {
        let through = Version(u64::MAX);
        let seat = self.owner_time_seats.get().and_then(std::sync::Weak::upgrade)
            .filter(|seats| seats.pool().as_str() == here.as_str()).and_then(|seats| seats.held(db));
        let marked = match (seat, inventory.and_then(|inventory| inventory.1.as_ref())) {
            (Some(seat), _) => seat.advance_idle_owner_time(Version(0), through).await,
            (None, Some(beacon)) => beacon.request(DatabaseId::from(db.0), through).await,
            (None, None) => return None,
        };
        marked.unwrap_or_else(|error| {
            tracing::debug!(database = %db.0, code = %error.code.name, "No writer marked the time for a census");
            None
        })
    }

    async fn incident_pending(&self, db: Db) -> Result<bool> {
        Ok(self.registers.control_records().quarantine(&self.cell, db).await?.is_some_and(|record| record.active()))
    }

    async fn census_quarantined(&self, log: &DatabaseLog, db: Db, observed: &HeadObservation) -> Result<bool> {
        Ok(Standing::read_live(log, &observed.head).await?.is_quarantined() || self.incident_pending(db).await?)
    }

    async fn changed_census_head(
        &self, here: &Pool, pool: &rtdb_log::PoolLog, db: Db, mut observed: HeadObservation, inventory: Option<&FootprintInventory>,
    ) -> Result<Cleared<Census>> {
        let log = pool.database(db.0);
        for _ in 0..3 {
            self.ended_or_moved(here, db, &observed.head).await?;
            let version = observed.head.version.0;
            let held = Standing::read_live(&log, &observed.head).await?.held_at(db, version, recorded_cut(&observed).position);
            let read = census_at(&log, &observed, inventory, false).await;
            observed = head_evidence::observe(pool, db).await?;
            if logical_census_step::stood_still(version, observed.head.version.0) {
                let RecordedRead { cut, register, .. } = read?;
                let changed = Census::HeadChanged(CensusHead { version, cut, held, register });
                return Ok(Cleared::unerasable(changed, NoErasable::CensusRegister));
            }
        }
        Err(head_changing())
    }
}

/// The census of a quarantined database: its register at the recorded cut, without totals.
async fn unknown_census(
    log: &DatabaseLog, observed: &HeadObservation, inventory: Option<&FootprintInventory>,
) -> Result<Cleared<Census>> {
    let RecordedRead { cut, register, .. } = census_at(log, observed, inventory, false).await?;
    let as_of = rtdb_log::KeeperTime::new(log).witness().await?.upper();
    let census = CensusAt { version: observed.head.version.0, cut, register, as_of, contents: CensusContents::WriterQuarantined };
    Ok(Cleared::unerasable(Census::At(census), NoErasable::CensusRegister))
}

impl HeadAccess {
    /// Refuses a read of `db` in `here` whose head ended: `Moved{pool, generation}` from the route when it moved pools,
    /// `Gone` otherwise.
    pub(super) async fn ended_or_moved(&self, here: &Pool, db: Db, head: &logkeeper_contract::Versioned<Head>) -> Result<()> {
        let log = self.logs.of(here).await?.database(db.0);
        log.require_not_moving(head).await.map_err(rtdb_log::log_error)?;
        let ended = match &head.value {
            Head::End { .. } => true,
            Head::Cold(_) | Head::Hot { .. } => false,
        };
        match logical_census_step::head_fate(head.pool.name.as_str() != here.as_str(), ended) {
            HeadFate::Moved => Err(self.registers.control_records().departure(&self.cell, here, db, head).await?.refusal()),
            HeadFate::Ended => Err(Anomaly::ended()),
            HeadFate::Here => Ok(()),
        }
    }
}

fn recorded_cut(observed: &HeadObservation) -> TerminalCut {
    TerminalCut { position: observed.head.value.recorded().0, time_micros: observed.cut.time_micros }
}

async fn census_at(
    log: &DatabaseLog, observed: &HeadObservation, inventory: Option<&FootprintInventory>, totals: bool,
) -> Result<RecordedRead> {
    let TerminalCut { position, time_micros } = recorded_cut(observed);
    let at = |version| CensusCut { version, log_position: Some(Lsn(position)), time_micros };
    if position == 0
        && let Some(image) = ColdImage::of_cold_head(&observed.head.value)
        && let ColdRoot::Empty { lost: None, census, .. } = image.decode()?
    {
        let totals = totals.then(|| RecordedTotals {
            aggregate: Aggregate::empty(census.clone()), moment_time: Timestamp::MIN, reader: None,
        });
        return Ok(RecordedRead { cut: at(Version(0)), register: census, totals });
    }
    let reader = inventory.ok_or_else(no_inventory)?.0.recorded_reader_at_head(log.clone(), observed.head.clone()).await?;
    let cut = at(reader.applied_frontier().await?.version);
    let register = reader.applied_census_register().await?;
    if !totals { return Ok(RecordedRead { cut, register, totals: None }); }
    let (aggregate, moment_time) = reader.recorded_census_at(time_micros.map(Timestamp)).await?;
    Ok(RecordedRead { cut, register, totals: Some(RecordedTotals { aggregate, moment_time, reader: Some(reader) }) })
}

#[cfg(test)]
mod tests;
