//! The source Cell's production [`BarrierReservation`]: the recovery witness's only `reserve_barrier` caller.
//!
//! The census includes every routed live database with a birth record, including the Cell catalog root.
//! Open databases enter at their durable committed cut. Sealed databases enter with the certified image selected by their
//! exact parked checkpoint. A database whose cut cannot be read enters by name alone, and keeps the certified cut it had: a born
//! database with no route has no writer authority, and a head or a parked image can fail to answer. A birth record without a
//! database, whose head slot is proved empty, stays out.

use rtdb_domain::time::TimeOracle;
use rtdb_value::error::public;
use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU64, sync::Arc};

use async_trait::async_trait;
use {logkeeper_contract::CheckpointEvidence, logkeeper_proto::{Head, Cause}};
use rtdb_cell_registers::records::ControlRecords;
use rtdb_recovery_proof::cell::{BarrierDatabase, CellBarrier, CellRecoveryView, DatabaseCut};
use rtdb_dr_recovery::family_head::recovery::{witness::{ParkBinding, RecoveryWitness}};
use rtdb_log::{database_scope::DatabaseLog, scoped_head::HeadObservation};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use super::{
    pass_step::{Held, Park, park_first, park_refreshed},
    shipping::{BarrierReservation, ImageHolders},
};
use rtdb_cell_registers::pool_logs::PoolLogs;
use crate::{databases::WriterDatabases, lifecycle::desk::GenesisDatabase};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod barrier_step;

/// The fixed region pair and history root every barrier of this Cell names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BarrierPlacement {
    pub source_region: String,
    pub partner_region: String,
    /// The literal history-bucket root under which each barrier's prefix is `<root>/<cell>/<barrier>`.
    pub root: String,
}

impl BarrierPlacement {
    pub(super) fn cell_prefix(&self, cell: &Cell) -> String {
        format!("{}/{}", self.root, cell.as_str())
    }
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
        Ok(self.routed_pool(db).await?.map(|(_, log)| log))
    }

    pub(crate) async fn routed_pool(&self, db: Db) -> Result<Option<(Pool, DatabaseLog)>> {
        let Some(route) = self.records.read_route(&self.cell, db).await? else { return Ok(None) };
        let pool = route.value.pool;
        let log = self.in_pool(&pool, db).await?;
        Ok(Some((pool, log)))
    }

    async fn in_pool(&self, pool: &Pool, db: Db) -> Result<DatabaseLog> {
        Ok(self.pools.of(pool).await?.database(db.0))
    }
}

/// The databases of the Cell as one pass found them.
#[derive(Default)]
struct Census {
    databases: Vec<BarrierDatabase>,
    parked: BTreeMap<uuid::Uuid, DatabaseCut>,
    unread: BTreeSet<uuid::Uuid>,
}

/// The cut at which one database enters the census, with its certified image if it is parked.
struct Placed {
    at: BarrierDatabase,
    parked: Option<DatabaseCut>,
}

/// Passive Object over this Cell's birth records, its database logs and the recovery witness.
pub struct WitnessBarriers {
    witness: Arc<RecoveryWitness>,
    cell: Cell,
    placement: BarrierPlacement,
    logs: CellDatabaseLogs,
    databases: Arc<dyn WriterDatabases>,
    records: ControlRecords,
    holders: Arc<dyn ImageHolders>,
    clock: Arc<dyn TimeOracle>,
}

impl WitnessBarriers {
    pub fn new(
        witness: Arc<RecoveryWitness>, cell: Cell, placement: BarrierPlacement, logs: CellDatabaseLogs,
        databases: Arc<dyn WriterDatabases>, records: ControlRecords, holders: Arc<dyn ImageHolders>, clock: Arc<dyn TimeOracle>,
    ) -> Result<Self> {
        let BarrierPlacement { source_region, partner_region, root } = &placement;
        let same_region = source_region == partner_region;
        if !barrier_step::placement_stands(source_region.is_empty(), same_region, root.is_empty(), root.ends_with('/')) {
            return Err(fault("A recovery barrier needs two distinct regions and a literal history root"));
        }
        Ok(Self { witness, cell, placement, logs, databases, records, holders, clock })
    }

    /// One database that cannot be read does not end the pass of the others.
    async fn census(&self) -> Result<Census> {
        let mut census = Census::default();
        for db in self.records.named_databases(&self.cell).await? {
            match self.placed(db).await {
                Ok(Some(Placed { at, parked })) => {
                    if let Some(cut) = parked { census.parked.insert(db.0, cut); }
                    census.databases.push(at);
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(
                        cell = %self.cell.as_str(), database = %db.0, code = %error.code.name,
                        "a database gets no new recovery image in this pass and keeps the one it had"
                    );
                    census.unread.insert(db.0);
                }
            }
        }
        Ok(census)
    }

    /// `None` for a database that ended, and for a birth record that has none behind it.
    async fn placed(&self, db: Db) -> Result<Option<Placed>> {
        let Some(log) = self.logs.routed(db).await? else {
            if self.unborn(db).await? { return Ok(None); }
            return Err(uncertifiable(db, Uncertifiable::Unrouted));
        };
        let head = observe(&log).await?;
        match &head.head.value {
            Head::Ended { .. } => Ok(None),
            Head::Sealed { .. } => {
                let cut = self.certified_park(db, &log, head).await?;
                Ok(Some(Placed { at: BarrierDatabase::from(&cut), parked: Some(cut) }))
            }
            Head::Open { .. } => {
                let cut = super::exporter(self.databases.opener()).committed_cut(log, head.into_head()).await?;
                let at = BarrierDatabase {
                    database: db.0,
                    writer_epoch: NonZeroU64::new(cut.writer_epoch.0)
                        .ok_or_else(|| fault("A committed record names writer epoch zero"))?,
                    position: cut.position.0,
                    recorded_time: cut.recorded_time,
                };
                Ok(Some(Placed { at, parked: None }))
            }
        }
    }

    async fn stands(&self, db: Db) -> Result<bool> {
        let Some(log) = self.logs.routed(db).await? else {
            return Ok(barrier_step::still_stands(false, self.unborn(db).await?));
        };
        Ok(barrier_step::still_stands(matches!(observe(&log).await?.head.value, Head::Ended { .. }), false))
    }

    /// Whether the birth record of `db`, which no route names, has no database behind it. The head slot in the pool of the birth
    /// is create-only, so an empty or a fenced one proves that nothing was born under the id by this read. A birth that
    /// follows it is as new to this pass as a record that follows the listing. A pool that no record names proves nothing.
    async fn unborn(&self, db: Db) -> Result<bool> {
        let Some(birth) = self.records.named(&self.cell, db).await?.map(|record| record.value) else { return Ok(false) };
        let pool = match birth.provisioned.as_ref().map(|reserved| &reserved.pool) {
            Some(pool) => Some(pool.clone()),
            None => GenesisDatabase::awaited_in(&self.records, &self.cell, db, &birth).await?,
        };
        let Some(pool) = pool else { return Ok(false) };
        match self.logs.in_pool(&pool, db).await?.observe_head().await {
            Ok(_) => Ok(false),
            Err(Cause::NotFound) => Ok(true),
            Err(refusal) if rtdb_log::refusal::is_retired_unborn(&refusal) => Ok(true),
            Err(error) => Err(rtdb_log::log_error(error)),
        }
    }

    async fn certified_park(
        &self, db: Db, log: &DatabaseLog, head: HeadObservation,
    ) -> Result<DatabaseCut> {
        let view = self.witness.view(self.cell.as_str(), &[db.0]).await?;
        let held = self.reusable_park(db, &head, &view).await?;
        let serves = match &held {
            Some(cut) => Held::Serves { due: rotation_due(cut, &view) || self.uncovering_erase_ended(db, cut).await? },
            None => Held::Nothing,
        };
        if let (Park::Keep, Some(cut)) = (park_first(serves), held) {
            return Ok(cut);
        }
        let refresh = self.holders.refresh_park(db, head.head.version.0).await;
        if let Some(cut) = self.refreshed_park(db, log).await? {
            if let Err(error) = &refresh {
                tracing::warn!(
                    cell = %self.cell.as_str(), database = %db.0, code = %error.code.name,
                    "a parked database keeps an old recovery image, and a region loss brings nothing of it back once that image expires"
                );
            }
            return Ok(cut);
        }
        refresh?;
        Err(uncertifiable(db, Uncertifiable::Parked))
    }

    /// The certified image of a parked database after its refresh.
    /// The reply can be lost after parking, or a candidate can decline before seating. Only the
    /// Sealed head that is actually present may still contribute an eligible certificate.
    async fn refreshed_park(&self, db: Db, log: &DatabaseLog) -> Result<Option<DatabaseCut>> {
        let Some(log_after) = self.logs.routed(db).await? else { return Err(uncertifiable(db, Uncertifiable::Unrouted)) };
        if log_after.db != log.db {
            return Err(uncertifiable(db, Uncertifiable::Parked));
        }
        let head = observe(&log_after).await?;
        let view = self.witness.view(self.cell.as_str(), &[db.0]).await?;
        let held = self.reusable_park(db, &head, &view).await?;
        let serves = if held.is_some() { Held::Serves { due: false } } else { Held::Nothing };
        Ok(match park_refreshed(serves) {
            Park::Keep => held,
            Park::Refresh | Park::Uncovered => None,
        })
    }

    /// Whether the park image names an open erase of whole rows that has its receipt now. No import accepts that image, and one
    /// made now covers the database again. A park is not woken for an erase that is still open.
    async fn uncovering_erase_ended(&self, db: Db, cut: &DatabaseCut) -> Result<bool> {
        match cut.open_erase {
            Some(erase) => super::exporter(self.databases.opener()).erase_has_receipt(db.0, erase).await,
            None => Ok(false),
        }
    }

    /// The certified image of this exact parked checkpoint, while its bucket lives, its family head stands and no floor passed it.
    async fn reusable_park(
        &self, db: Db, head: &HeadObservation, view: &CellRecoveryView,
    ) -> Result<Option<DatabaseCut>> {
        let Some(park) = park_binding(db, head) else { return Ok(None) };
        let Some(cut) = self.witness.parked_cut(self.cell.as_str(), &park).await? else { return Ok(None) };
        let floor = rtdb_log::restorable_floor::RestorableFloor::from_head(&head.head).map_err(rtdb_log::log_error)?;
        Ok((barrier_step::reaches_floor(cut.covered_version, floor.position) && reusable(&cut, view)).then_some(cut))
    }
}

async fn observe(log: &DatabaseLog) -> Result<HeadObservation> {
    let head = log.observe_head().await.map_err(rtdb_log::log_error)?;
    rtdb_log::checked_head(log, &head.head.value)?;
    Ok(head)
}

fn park_binding(db: Db, head: &HeadObservation) -> Option<ParkBinding> {
    let Head::Sealed { .. } = &head.head.value else { return None };
    let checkpoint = head.head.value.checkpoint()?;
    let CheckpointEvidence::Sealed { genesis, .. } = &checkpoint.evidence else { return None };
    Some(ParkBinding {
        database: db.0,
        segment: genesis.id().0,
        root: checkpoint.opaque_root_digest,
        through: checkpoint.through.0,
    })
}

/// Whether the bucket of `cut` lives and no floor passed it, which an import checks too.
fn reusable(cut: &DatabaseCut, view: &CellRecoveryView) -> bool {
    let live = view.live_buckets.iter().find(|live| live.bucket == cut.bucket);
    live.is_some_and(|live| cut.check_live(live, view.now).is_ok())
}

fn rotation_due(cut: &DatabaseCut, view: &CellRecoveryView) -> bool {
    view.live_buckets.iter().any(|live| {
        let (bucket, held) = (&live.bucket, &cut.bucket);
        let same_line = bucket.database == held.database && bucket.class == held.class;
        barrier_step::takes_over(same_line, bucket.epoch.get(), held.epoch.get(), bucket.start.0, view.now.0, bucket.expires_at.0)
    })
}

#[async_trait]
impl BarrierReservation for WitnessBarriers {
    /// The witness numbers the barriers, so every later one advances the current publication whatever a clock says.
    /// The number comes before the census, so a pass that is overtaken cannot put its older cuts over newer ones.
    async fn reserve(&self, cell: &str) -> Result<NonZeroU64> {
        if cell != self.cell.as_str() {
            return Err(fault("The barrier reservation serves only its own Cell"));
        }
        let begun = self.clock.time_window().await?.lower().timestamp();
        let barrier = self.witness.next_barrier(cell).await?;
        let Census { databases, parked, unread } = self.census().await?;
        let BarrierPlacement { source_region, partner_region, .. } = &self.placement;
        self.witness.reserve_barrier(&CellBarrier {
            cell: cell.to_owned(),
            source_region: source_region.clone(),
            partner_region: partner_region.clone(),
            prefix: self.placement.cell_prefix(&self.cell),
            barrier,
            census: begun,
            databases,
            parked,
            unread,
        }).await?;
        Ok(barrier)
    }

    async fn accepted(&self, cell: &str, cuts: &[DatabaseCut]) -> Result<BTreeSet<uuid::Uuid>> {
        let databases: Vec<_> = cuts.iter().map(|cut| cut.bucket.database).collect();
        let view = self.witness.view(cell, &databases).await?;
        Ok(cuts.iter().filter(|cut| barrier_step::is_importable(cut.open_erase.is_some(), reusable(cut, &view))).map(|cut| cut.bucket.database).collect())
    }

    async fn unlisted(&self, cell: &str, known: &BTreeSet<uuid::Uuid>) -> Result<BTreeSet<uuid::Uuid>> {
        if cell != self.cell.as_str() { return Err(fault("The barrier reservation serves another Cell")); }
        let mut unlisted = BTreeSet::new();
        for db in self.records.named_databases(&self.cell).await? {
            if known.contains(&db.0) { continue; }
            let stands = self.stands(db).await;
            if let Err(error) = &stands {
                tracing::warn!(cell, database = %db.0, code = %error.code.name, "a database without a recovery image can't be read, so it counts as one");
            }
            if barrier_step::is_owed_an_image(stands.ok()) { unlisted.insert(db.0); }
        }
        Ok(unlisted)
    }
}

/// Why this pass certifies no cut of a database with a birth record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Uncertifiable {
    /// No route names it, so no log or holder of it can be read.
    Unrouted,
    /// The latest Sealed head has no eligible park publication.
    Parked,
}

/// The manifest names the database as one that this pass did not certify.
fn uncertifiable(db: Db, why: Uncertifiable) -> Anomaly {
    let reason = match why {
        Uncertifiable::Unrouted => "has a birth record but no route",
        Uncertifiable::Parked => "has no current certificate for its parked checkpoint",
    };
    Anomaly::from_code(
        public::UNCERTIFIED_COVERAGE.code(),
        format!("Database {} {reason}, so this recovery pass does not certify it", db.0),
    )
}

fn fault(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME_FAULT, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unrouted_or_parked_database_is_refused_by_name() {
        let db = Db(uuid::Uuid::from_u128(0xc01d));
        for why in [Uncertifiable::Unrouted, Uncertifiable::Parked] {
            let refused = uncertifiable(db, why);
            assert!(refused.has_detail(public::UNCERTIFIED_COVERAGE));
            assert!(refused.to_string().contains(&db.0.to_string()), "the refusal names the database");
        }
    }

    #[test]
    fn rotation_refreshes_a_park_when_the_successor_becomes_current() {
        use rtdb_domain::storage_domain::StorageDomain;
        use rtdb_recovery_proof::{Window, cell::{LiveBucket, WriterGeneration}};
        use rtdb_dr_recovery::family_head::recovery::buckets::BucketSchedule;
        use rtdb_storage_encoding::coord::Version;
        use uuid::Uuid;

        let window = Window { width_micros: NonZeroU64::new(10).unwrap(), window_micros: NonZeroU64::new(40).unwrap() };
        let schedule = BucketSchedule::new(
            StorageDomain::new("domain").unwrap(), "standard".into(), window, ["a".into(), "b".into()],
        ).unwrap();
        let (database, founder) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let old = schedule.covering(database, founder, Timestamp(10)).unwrap();
        let next = schedule.covering(database, founder, Timestamp(20)).unwrap();
        let cut = DatabaseCut {
            open_erase: None,
            held_rows: rtdb_recovery_proof::HeldRows::NotKnown,
            bucket: old.clone(),
            writer_epoch: NonZeroU64::MIN,
            covered_position: 5,
            covered_version: 12,
            covered_time: Timestamp(4),
            bucket_time: Timestamp(11),
            certificate_locator: "recovery/source/park/one/certificate".into(),
            certificate_digest: [9; 32],
        };
        let mut view = CellRecoveryView {
            cell: "source".into(),
            head: rtdb_recovery_proof::IssuerMark { issuer: founder, position: 0, chain: [0; 32] },
            now: Timestamp(19),
            latest: None,
            live_buckets: vec![
                LiveBucket { bucket: old, window, restorable_floor: Version(12) },
                LiveBucket { bucket: next.clone(), window, restorable_floor: Version(12) },
            ],
            writer: WriterGeneration::Serving { generation: NonZeroU64::MIN, admitted_loss: None },
        };
        assert!(reusable(&cut, &view));
        assert!(!rotation_due(&cut, &view));

        view.now = Timestamp(20);
        assert!(rotation_due(&cut, &view));
        assert!(reusable(&cut, &view));
        let refreshed = DatabaseCut {
            bucket: next, bucket_time: view.now, writer_epoch: NonZeroU64::new(2).unwrap(),
            covered_position: 6, covered_version: 13, ..cut
        };
        assert!(reusable(&refreshed, &view));
        assert!(!rotation_due(&refreshed, &view));
        view.live_buckets[1].restorable_floor = Version(14);
        assert!(!reusable(&refreshed, &view));
    }

}
