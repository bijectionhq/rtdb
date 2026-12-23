use rtdb_fold_persisted::{census::Aggregate, durable_roots::{ColdImage, ColdRoot}};
use rtdb_format::census::CensusRegister;
use rtdb_log::scoped_head::HeadObservation;
use rtdb_cell_records::standing::{HeldSuspension, Standing};
use rtdb_database::delivery::cleared::NoErasable;
use rtdb_value::coord::TerminalCut;
use rtdb_value::timestamp::Timestamp;

use super::*;

#[derive(Debug)]
pub enum CensusContents {
    Exact(Aggregate),
    WriterQuarantined,
}

#[derive(Debug)]
pub struct CensusAt {
    pub version: u64,
    pub cut: TerminalCut,
    pub register: CensusRegister,
    pub as_of: Timestamp,
    pub contents: CensusContents,
}

#[derive(Debug)]
pub enum Census {
    At(CensusAt),
    HeadChanged(CensusHead),
}

#[derive(Debug)]
pub struct CensusHead {
    pub version: u64,
    pub cut: TerminalCut,
    pub held: Option<HeldSuspension>,
    pub register: CensusRegister,
}

/// The totals of a recorded head and the moment they hold at, with the reader that computed them. An empty birth root
/// has no reader: it counted no row.
struct RecordedTotals {
    aggregate: Aggregate,
    moment_time: Timestamp,
    reader: Option<rtdb_writer::WriterHandle>,
}

impl HeadAccess {
    /// The census of the database's recorded head. Totals leave only while the masks they were computed under still hold
    /// every committed erase of the family, checked last. They refuse `rtdb.census/masks-changed` otherwise, until the
    /// writer commits the inherited mask and so advances the head.
    pub async fn logical_census(
        &self, pool: &str, database: AdmittedDatabase, expected: u64, inventory: Option<&FootprintInventory>,
    ) -> Result<Cleared<Census>> {
        let database = database.uuid();
        let db = Db(database);
        let here = Pool::new(pool);
        let pool = self.logs.of(&here).await?;
        let log = pool.database(database);
        let observed = head_evidence::observe(&pool, db).await?;
        let version = observed.head.version.0;
        if version != expected { return self.changed_census_head(&here, &pool, db, observed, inventory).await; }
        self.ended_or_moved(&here, db, &observed.head).await?;
        let cut = recorded_cut(&observed);
        let quarantine = self.registers.control_records();
        let incident_pending = || async {
            Ok::<_, Anomaly>(quarantine.quarantine(&self.cell, db).await?.is_some_and(|record| record.active()))
        };
        let initially_quarantined = Standing::read_live(&log, &observed.head).await?.is_quarantined() || incident_pending().await?;
        let data = census_at(&log, &observed, inventory, !initially_quarantined).await;
        let quarantined = initially_quarantined || incident_pending().await?;
        let read_time = rtdb_log::KeeperTime::new(&log).witness().await?.upper();
        let (register, totals, as_of) = match (data, quarantined) {
            (Ok((register, Some(totals))), false) => {
                let target = read_time.max(totals.moment_time);
                let fenced = Timestamp(self.registers.control_records().advance_census_fence(&self.cell, db, target.0).await?);
                (register, Some(totals), fenced)
            }
            (Err(_), true) => {
                let (register, _) = census_at(&log, &observed, inventory, false).await?;
                (register, None, read_time)
            }
            (Ok((register, _)), true) => (register, None, read_time),
            (Err(error), false) => return Err(error),
            (Ok((register, None)), false) => (register, None, read_time),
        };
        let current = head_evidence::observe(&pool, db).await?;
        if current.head.version.0 != version { return self.changed_census_head(&here, &pool, db, current, inventory).await; }
        self.ended_or_moved(&here, db, &current.head).await?;
        let census = |contents| Census::At(CensusAt { version, cut, register, as_of, contents });
        if quarantined {
            return Ok(Cleared::unerasable(census(CensusContents::WriterQuarantined), NoErasable::CensusRegister));
        }
        let Some(RecordedTotals { aggregate, reader, .. }) = totals else {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::STORAGE_UNAVAILABLE, "The totals of the recorded census were not read"));
        };
        let census = census(CensusContents::Exact(aggregate));
        let Some(reader) = reader else { return Ok(Cleared::unerasable(census, NoErasable::CensusRegister)) };
        Cleared::under_recorded_masks(census, &reader, cut.position).await?.ok_or_else(|| Anomaly::from_code(
            rtdb_cell_records::errors::MASKS_CHANGED, "The recorded census is awaiting an erase-aware cut",
        ))
    }

    async fn changed_census_head(
        &self, here: &Pool, pool: &rtdb_log::PoolLog, db: Db, mut observed: HeadObservation, inventory: Option<&FootprintInventory>,
    ) -> Result<Cleared<Census>> {
        let log = pool.database(db.0);
        for _ in 0..3 {
            self.ended_or_moved(here, db, &observed.head).await?;
            let version = observed.head.version.0;
            let cut = recorded_cut(&observed);
            let held = Standing::read_live(&log, &observed.head).await?.held_at(db, version, cut.position);
            let register = census_at(&log, &observed, inventory, false).await;
            observed = head_evidence::observe(pool, db).await?;
            if observed.head.version.0 == version {
                let changed = Census::HeadChanged(CensusHead { version, cut, held, register: register?.0 });
                return Ok(Cleared::unerasable(changed, NoErasable::CensusRegister));
            }
        }
        Err(Anomaly::from_code(rtdb_cell_records::errors::HEAD_CHANGING, "The database's recorded head changed while reading its suspension"))
    }
}

impl HeadAccess {
    /// Refuses a read of `db` in `here` whose head ended: `Moved{pool, generation}` from the route when it moved pools,
    /// `Gone` otherwise.
    pub(super) async fn ended_or_moved(&self, here: &Pool, db: Db, head: &logkeeper_contract::Versioned<Head>) -> Result<()> {
        let log = self.logs.of(here).await?.database(db.0);
        log.require_not_moving(head).await.map_err(rtdb_log::log_error)?;
        if head.pool.name.as_str() != here.as_str() {
            return Err(self.registers.control_records().departure(&self.cell, here, db, head).await?.refusal());
        }
        match &head.value {
            Head::End { .. } => Err(Anomaly::ended()),
            Head::Cold(_) | Head::Hot { .. } => Ok(()),
        }
    }
}

fn recorded_cut(observed: &HeadObservation) -> TerminalCut {
    TerminalCut { position: observed.head.value.recorded().0, time_micros: observed.cut.time_micros }
}

async fn census_at(
    log: &DatabaseLog, observed: &HeadObservation, inventory: Option<&FootprintInventory>, totals: bool,
) -> Result<(CensusRegister, Option<RecordedTotals>)> {
    let position = observed.head.value.recorded().0;
    if position == 0
        && let Some(image) = ColdImage::of_cold_head(&observed.head.value)
        && let ColdRoot::Empty { lost: None, census, .. } = image.decode()?
    {
        let aggregate = totals.then(|| RecordedTotals {
            aggregate: Aggregate::empty(census.clone()), moment_time: Timestamp::MIN, reader: None,
        });
        return Ok((census, aggregate));
    }
    let inventory = inventory.ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::STORAGE_UNAVAILABLE, "The recorded census root is unavailable on this node"))?;
    let reader = inventory.0.recorded_reader_at_head(log.clone(), observed.head.clone()).await?;
    let register = reader.applied_census_register().await?;
    if !totals { return Ok((register, None)); }
    let (aggregate, moment_time) = reader.recorded_census_at(observed.cut.time_micros.map(Timestamp)).await?;
    Ok((register, Some(RecordedTotals { aggregate, moment_time, reader: Some(reader) })))
}

#[cfg(test)]
mod tests;
