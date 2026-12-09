use rtdb_fold_persisted::{census::Aggregate, placed_roots::{ColdImage, ColdRoot}};
use rtdb_format::census::CensusRegister;
use rtdb_log::scoped_head::HeadObservation;
pub use crate::records::HeldSuspension;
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

impl HeadAccess {
    pub async fn logical_census(
        &self, pool: &str, database: Uuid, expected: u64, inventory: Option<&FootprintInventory>,
    ) -> Result<Census> {
        let db = Db(database);
        let here = Pool::new(pool);
        let pool = self.logs.of(&here)?;
        let log = pool.database(database);
        let observed = head_evidence::observe(&pool, db).await?;
        let version = observed.head.version.0;
        if version != expected { return self.changed_census_head(&here, &pool, db, observed, inventory).await; }
        self.ended_or_moved(&here, db, &observed.head.value).await?;
        let suspensions = self.registers.control_records();
        let retired = || async {
            Ok::<_, Anomaly>(suspensions.suspension(&self.cell, db).await?
                .is_some_and(|record| version <= record.value.retired_through()))
        };
        if retired().await? {
            return Err(Anomaly::gone(format!("A resume retired head version {version}")));
        }
        let cut = recorded_cut(&observed);
        let quarantine = self.registers.control_records();
        let quarantined = || async {
            Ok::<_, Anomaly>(quarantine.quarantine(&self.cell, db).await?.is_some_and(|record| record.active()))
        };
        let initially_quarantined = quarantined().await?;
        let data = census_at(&log, &observed, inventory, !initially_quarantined).await;
        let quarantined = initially_quarantined || quarantined().await?;
        let read_time = rtdb_log::KeeperTime::new(&log).witness(crate::due_runner::fresh_nonce()).await?.upper();
        let (register, aggregate, as_of) = match (data, quarantined) {
            (Ok((register, Some((aggregate, moment_time)))), false) => {
                let target = read_time.max(moment_time);
                let fenced = Timestamp(self.registers.control_records().advance_census_fence(&self.cell, db, target.0).await?);
                (register, Some(aggregate), fenced)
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
        self.ended_or_moved(&here, db, &current.head.value).await?;
        if retired().await? {
            return Err(Anomaly::gone(format!("A resume retired head version {version}")));
        }
        let contents = if quarantined {
            CensusContents::WriterQuarantined
        } else {
            CensusContents::Exact(aggregate.expect("an admitted census asks for totals"))
        };
        Ok(Census::At(CensusAt { version, cut, register, as_of, contents }))
    }

    async fn changed_census_head(
        &self, here: &Pool, pool: &rtdb_log::PoolLog, db: Db, mut observed: HeadObservation, inventory: Option<&FootprintInventory>,
    ) -> Result<Census> {
        let suspensions = self.registers.control_records();
        for _ in 0..3 {
            self.ended_or_moved(here, db, &observed.head.value).await?;
            let version = observed.head.version.0;
            let cut = recorded_cut(&observed);
            let held = suspensions.suspension(&self.cell, db).await?
                .and_then(|record| record.value.held_identity(db, version, cut.position));
            let register = census_at(&pool.database(db.0), &observed, inventory, false).await;
            observed = head_evidence::observe(pool, db).await?;
            if observed.head.version.0 == version {
                return Ok(Census::HeadChanged(CensusHead { version, cut, held, register: register?.0 }));
            }
        }
        Err(Anomaly::from_code(crate::errors::HEAD_CHANGING, "The database's recorded head changed while reading its suspension"))
    }
}

impl HeadAccess {
    /// Refuses a read of `db` in `here` whose head ended: `Moved{pool, generation}` from the route when it moved pools,
    /// `Gone` otherwise.
    pub(super) async fn ended_or_moved(&self, here: &Pool, db: Db, head: &Head) -> Result<()> {
        match head {
            Head::End { cause: EndCause::Moved { .. }, .. } => {
                Err(self.registers.control_records().departure(&self.cell, here, db).await?.refusal())
            }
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
) -> Result<(CensusRegister, Option<(Aggregate, Timestamp)>)> {
    let position = observed.head.value.recorded().0;
    if position == 0
        && let Some(image) = ColdImage::of_cold_head(&observed.head.value)
        && let ColdRoot::Empty { lost: None, census, .. } = image.decode()?
    {
        let aggregate = totals.then(|| (Aggregate::empty(census.clone()), Timestamp::MIN));
        return Ok((census, aggregate));
    }
    let inventory = inventory.ok_or_else(|| Anomaly::from_code(crate::errors::STORAGE_UNAVAILABLE, "The recorded census root is unavailable on this node"))?;
    let reader = inventory.0.recorded_reader_at_head(log.clone(), observed.head.clone()).await?;
    let register = reader.applied_head().await?.meta.census_register().clone();
    let aggregate = if totals {
        let aggregate = reader.recorded_census_at(observed.cut.time_micros.map(Timestamp)).await?;
        if !reader.confirm_recorded_masks(position).await? {
            return Err(Anomaly::from_code(crate::errors::MASKS_CHANGED, "The recorded census is awaiting an erase-aware cut"));
        }
        Some(aggregate)
    } else {
        None
    };
    Ok((register, aggregate))
}

#[cfg(test)]
mod tests;
