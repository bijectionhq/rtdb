//! The source Cell's production [`BarrierReservation`]: the recovery witness's only `reserve_barrier` caller.
//!
//! A barrier's census is every database with a birth record in this Cell, whatever pool serves it: a Cell-pool
//! database (such as the Cell catalog's root database) and an installation database alike, so a whole-Cell manifest
//! never omits one. A database whose head has ended has no history left to recover and leaves the census.
//! Each serving database enters at its committed cut, read from durable state (`DatabaseOpener::committed_cut`) through
//! its log in the pool its route names ([`CellDatabaseLogs`]), so the holding node's export at that cut reaches it
//! exactly under the same writer epoch.
//! No database with a birth record is ever left out silently: one that no route names (a birth, move or replacement
//! in flight, or a disposal between its route and its birth record) and one parked `Cold` (no seat, so no writer
//! tenure signs its cut) refuse the reservation before the witness records anything, naming the database
//! (`rtdb/uncertified-coverage`), and the next pass retries.
//! Commits after the reservation stay above the cut; effects with causes above a certified position wait for its
//! coverage, which keeps the per-database cuts dependency-closed.

use std::{num::NonZeroU64, sync::Arc};

use async_trait::async_trait;
use logkeeper_contract::Head;
use rtdb_cell_records::records::ControlRecords;
use rtdb_keys::family_head::recovery::{
    cell::{BarrierDatabase, CellBarrier},
    witness::RecoveryWitness,
};
use rtdb_log::database_scope::DatabaseLog;
use rtdb_store::register::{Cell, Db};
use rtdb_value::error::{Anomaly, BusyKind, Kind, Result};

use super::shipping::BarrierReservation;
use crate::{PoolLogs, databases::WriterDatabases};

/// The fixed region pair and history root every barrier of this Cell names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BarrierPlacement {
    pub source_region: String,
    pub partner_region: String,
    /// The literal history-bucket root under which each barrier's prefix is `<root>/<cell>/<barrier>`.
    pub root: String,
}

/// Each database of this Cell's log, in the pool its route names, so the designated recovery node reads every database
/// whichever pool serves it.
#[derive(Clone)]
pub struct CellDatabaseLogs {
    cell: Cell,
    records: ControlRecords,
    pools: Arc<dyn PoolLogs>,
}

impl CellDatabaseLogs {
    pub fn new(cell: Cell, records: ControlRecords, pools: Arc<dyn PoolLogs>) -> Self {
        Self { cell, records, pools }
    }

    /// The log of `db` in its routed pool; `None` when no route names it.
    pub async fn routed(&self, db: Db) -> Result<Option<DatabaseLog>> {
        let Some(route) = self.records.read_route(&self.cell, db).await? else { return Ok(None) };
        Ok(Some(self.pools.of(&route.value.pool).await?.database(db.0)))
    }
}

/// Passive Object over this Cell's birth records, its database logs and the recovery witness.
pub struct WitnessBarriers {
    witness: Arc<RecoveryWitness>,
    cell: Cell,
    placement: BarrierPlacement,
    logs: CellDatabaseLogs,
    databases: Arc<dyn WriterDatabases>,
    records: ControlRecords,
}

impl WitnessBarriers {
    pub fn new(
        witness: Arc<RecoveryWitness>, cell: Cell, placement: BarrierPlacement, logs: CellDatabaseLogs,
        databases: Arc<dyn WriterDatabases>, records: ControlRecords,
    ) -> Result<Self> {
        let BarrierPlacement { source_region, partner_region, root } = &placement;
        if source_region.is_empty() || source_region == partner_region || root.is_empty() || root.ends_with('/') {
            return Err(fault("A recovery barrier needs two distinct regions and a literal history root"));
        }
        Ok(Self { witness, cell, placement, logs, databases, records })
    }

    /// Every serving database of this Cell at its committed cut, in database order; refused while any database with
    /// a birth record is unrouted or parked.
    async fn census(&self) -> Result<Vec<BarrierDatabase>> {
        let mut census = Vec::new();
        for db in self.records.named_databases(&self.cell).await? {
            let Some(log) = self.logs.routed(db).await? else { return Err(uncertifiable(db, Uncertifiable::Unrouted)) };
            let head = log.head().await.map_err(rtdb_log::log_error)?;
            match &head.value {
                Head::End { .. } => continue,
                Head::Cold(_) => return Err(uncertifiable(db, Uncertifiable::Parked)),
                Head::Hot { .. } => {}
            }
            let cut = self.databases.opener().committed_cut(log, head).await?;
            census.push(BarrierDatabase {
                database: db.0,
                writer_epoch: NonZeroU64::new(cut.writer_epoch.0)
                    .ok_or_else(|| fault("A committed record names writer epoch zero"))?,
                position: cut.position.0,
                recorded_time: cut.recorded_time,
            });
        }
        Ok(census)
    }
}

#[async_trait]
impl BarrierReservation for WitnessBarriers {
    /// The barrier is the witness time of a fresh Cell observation, so successive reservations only grow and every
    /// later barrier advances the current publication.
    async fn reserve(&self, cell: &str) -> Result<NonZeroU64> {
        if cell != self.cell.as_str() {
            return Err(fault("The barrier reservation serves only its own Cell"));
        }
        let view = self.witness.view(cell).await?;
        let barrier = u64::try_from(view.now.0).ok().and_then(NonZeroU64::new)
            .ok_or_else(|| fault("The recovery witness time is not a barrier"))?;
        let databases = self.census().await?;
        let BarrierPlacement { source_region, partner_region, root } = &self.placement;
        self.witness.reserve_barrier(&CellBarrier {
            cell: cell.to_owned(),
            source_region: source_region.clone(),
            partner_region: partner_region.clone(),
            prefix: barrier_prefix(root, cell, barrier),
            barrier,
            databases,
        }).await?;
        Ok(barrier)
    }
}

/// Why a database with a birth record cannot enter this pass's census.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Uncertifiable {
    /// No route names it, so no log or holder of it can be read.
    Unrouted,
    /// Its head is `Cold`: no node holds its seat, so no writer tenure can sign its cut until it wakes.
    Parked,
}

/// The pass refuses rather than publish a whole-Cell manifest without the database.
fn uncertifiable(db: Db, why: Uncertifiable) -> Anomaly {
    let reason = match why {
        Uncertifiable::Unrouted => "has a birth record but no route",
        Uncertifiable::Parked => "is parked, and no writer tenure signs its cut until it wakes",
    };
    Anomaly::from_code(
        Kind::Busy(BusyKind::UncertifiedCoverage).code(),
        format!("Database {} {reason}; the recovery pass refuses rather than omit it from the Cell manifest", db.0),
    )
}

fn barrier_prefix(root: &str, cell: &str, barrier: NonZeroU64) -> String {
    format!("{root}/{cell}/{:020}", barrier.get())
}

fn fault(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME_FAULT, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_barrier_names_its_own_literal_prefix_under_the_cell() {
        let barrier = NonZeroU64::new(1_700_000_000_000_000).unwrap();
        assert_eq!(barrier_prefix("recovery", "source", barrier), "recovery/source/00001700000000000000");
        let later = NonZeroU64::new(barrier.get() + 1).unwrap();
        assert_ne!(barrier_prefix("recovery", "source", barrier), barrier_prefix("recovery", "source", later));
    }

    #[test]
    fn an_unrouted_or_parked_database_refuses_the_pass_by_name() {
        let db = Db(uuid::Uuid::from_u128(0xc01d));
        for why in [Uncertifiable::Unrouted, Uncertifiable::Parked] {
            let refused = uncertifiable(db, why);
            assert!(refused.is(&Kind::Busy(BusyKind::UncertifiedCoverage)));
            assert!(refused.to_string().contains(&db.0.to_string()), "the refusal names the database");
        }
    }
}
