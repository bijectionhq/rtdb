//! The source Cell's recovery bucket lifecycle: the recovery witness's only `register_bucket`, `advance_floor` and
//! `close_bucket` caller.
//!
//! For every database with a birth record in this Cell whose head has not ended, each pass makes sure the bucket that
//! covers the witness time and its successor exist: it creates their regional and escrow generations in the storage
//! domain's key home ([`BucketGenerations`]), then registers each in the witness with the class window and the
//! database's restorable floor.
//! The successor exists before its width begins, so a capture at a width boundary always finds a live bucket.
//! As the writer raises the database's restorable floor (the head annex's retained-history boundary), each pass raises
//! the floor of that database's live buckets to it, so no certificate ever offers a cut below retained history.
//! A live bucket at or past its fixed expiry is destroyed: its generations are tombstoned in both key buckets first,
//! then the witness closes it, so a retried pass finishes a destruction an interrupted one left undone and a closed
//! epoch is never registered again.
//! A database whose head ended keeps its buckets until they expire.

use std::{sync::Arc, time::Duration};

use logkeeper_contract::Head;
use rtdb_cell_records::records::ControlRecords;
use rtdb_keys::family_head::recovery::{
    Window,
    buckets::{BucketGenerations, BucketSchedule},
    cell::LiveBucket,
    witness::RecoveryWitness,
};
use rtdb_log::{database_scope::PoolLog, restorable_floor::RestorableFloor};
use rtdb_store::register::Cell;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::databases::WriterDatabases;

/// Every period a shipping pass may take, so its newest coverage stays live: `2 · shipper < window − width`.
/// The lifecycle pass itself runs more often than once per width, so the successor bucket always precedes its start.
pub fn check_cadence(window: Window, lifecycle: Duration, shipper: Duration) -> Result<()> {
    let micros = |period: Duration| u64::try_from(period.as_micros()).unwrap_or(u64::MAX);
    let lifetime = window.window_micros.get().saturating_sub(window.width_micros.get());
    if lifecycle.is_zero() || shipper.is_zero()
        || micros(lifecycle) >= window.width_micros.get()
        || micros(shipper).saturating_mul(2) >= lifetime
    {
        return Err(fault("The recovery bucket class cannot keep this Cell covered at these periods"));
    }
    Ok(())
}

/// Active Object: owns the recovery buckets of one source Cell.
pub struct RecoveryBuckets {
    witness: Arc<RecoveryWitness>,
    cell: Cell,
    schedule: BucketSchedule,
    generations: Arc<BucketGenerations>,
    period: Duration,
    logs: PoolLog,
    databases: Arc<dyn WriterDatabases>,
    records: ControlRecords,
}

/// What one database contributes to a pass.
struct Census {
    database: Uuid,
    founder: Uuid,
    floor: u64,
}

impl RecoveryBuckets {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        witness: Arc<RecoveryWitness>, cell: Cell, schedule: BucketSchedule, generations: Arc<BucketGenerations>,
        period: Duration, shipper_period: Duration, logs: PoolLog, databases: Arc<dyn WriterDatabases>,
        records: ControlRecords,
    ) -> Result<Self> {
        check_cadence(schedule.window(), period, shipper_period)?;
        Ok(Self { witness, cell, schedule, generations, period, logs, databases, records })
    }

    pub async fn run(self, cancel: CancellationToken) {
        let mut ticks = tokio::time::interval(self.period);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = cancel.cancelled() => return,
                _ = ticks.tick() => {}
            }
            tokio::select! {
                () = cancel.cancelled() => return,
                pass = tokio::time::timeout(self.period, self.pass()) => match pass {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => tracing::warn!(cell = %self.cell.as_str(), %error, "recovery bucket pass did not settle"),
                    Err(_) => tracing::warn!(cell = %self.cell.as_str(), "recovery bucket pass exceeded its period"),
                },
            }
        }
    }

    /// One pass over the Cell. A failure on one database leaves the others' buckets settled and is reported.
    pub async fn pass(&self) -> Result<()> {
        let cell = self.cell.as_str();
        let view = self.witness.view(cell).await?;
        let mut first_error = None;
        for database in self.census().await? {
            if let Err(error) = self.settle_database(&database, view.now, &view.live_buckets).await {
                tracing::warn!(cell, database = %database.database, %error, "recovery buckets did not settle");
                first_error.get_or_insert(error);
            }
        }
        for live in expired(&view.live_buckets, view.now) {
            if let Err(error) = self.close(live).await {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    async fn census(&self) -> Result<Vec<Census>> {
        let mut census = Vec::new();
        for db in self.records.named_databases(&self.cell).await? {
            let head = self.logs.database(db.0).head().await.map_err(rtdb_log::log_error)?;
            if matches!(head.value, Head::End { .. }) {
                continue;
            }
            let floor = RestorableFloor::from_head(&head).map_err(|_| fault("A database head carries no readable restorable floor"))?;
            let founder = self.databases.opener().founder(db.0).await?;
            census.push(Census { database: db.0, founder, floor: floor.position });
        }
        Ok(census)
    }

    async fn settle_database(&self, at: &Census, now: Timestamp, live: &[LiveBucket]) -> Result<()> {
        let current = self.schedule.covering(at.database, at.founder, now)?;
        let next = self.schedule.at_epoch(
            at.database, at.founder, current.epoch.checked_add(1).ok_or_else(|| fault("Recovery bucket epoch exhausted"))?,
        )?;
        for bucket in [&current, &next] {
            if live.iter().any(|live| live.bucket == *bucket) {
                continue;
            }
            self.generations.create(bucket).await?;
            self.witness.register_bucket(self.cell.as_str(), bucket, self.schedule.window(), at.floor).await?;
        }
        for live in floors_to_raise(live, at.database, at.floor) {
            self.witness.advance_floor(self.cell.as_str(), &live.bucket, at.floor).await?;
        }
        Ok(())
    }

    async fn close(&self, live: &LiveBucket) -> Result<()> {
        self.generations.destroy(&live.bucket).await?;
        self.witness.close_bucket(self.cell.as_str(), &live.bucket).await
    }
}

/// Live buckets of `database` whose restorable floor is below the database's retained-history floor.
fn floors_to_raise(live: &[LiveBucket], database: Uuid, floor: u64) -> impl Iterator<Item = &LiveBucket> {
    live.iter().filter(move |live| live.bucket.database == database && live.restorable_floor < floor)
}

/// Live buckets at or past their fixed expiry at the witness time `now`.
fn expired(live: &[LiveBucket], now: Timestamp) -> impl Iterator<Item = &LiveBucket> {
    live.iter().filter(move |live| now >= live.bucket.expires_at)
}

fn fault(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME_FAULT, message)
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use rtdb_keys::StorageDomain;

    use super::*;

    fn window(width: u64, window: u64) -> Window {
        Window { width_micros: NonZeroU64::new(width).unwrap(), window_micros: NonZeroU64::new(window).unwrap() }
    }

    fn live(schedule: &BucketSchedule, database: u128, at: i64, floor: u64) -> LiveBucket {
        LiveBucket {
            bucket: schedule.covering(Uuid::from_u128(database), Uuid::from_u128(9), Timestamp(at)).unwrap(),
            window: schedule.window(),
            restorable_floor: floor,
        }
    }

    #[test]
    fn the_cadence_keeps_two_shipping_periods_inside_each_buckets_live_tail() {
        let class = window(10_000_000, 40_000_000);
        assert!(check_cadence(class, Duration::from_secs(5), Duration::from_secs(14)).is_ok());
        assert!(check_cadence(class, Duration::from_secs(5), Duration::from_secs(15)).is_err(), "2 · 15 s is not below 30 s");
        assert!(check_cadence(class, Duration::from_secs(10), Duration::from_secs(1)).is_err(),
            "a lifecycle pass once per width can miss the successor's start");
        assert!(check_cadence(class, Duration::ZERO, Duration::from_secs(1)).is_err());
    }

    #[test]
    fn a_pass_raises_only_its_databases_lower_floors_and_closes_only_expired_buckets() {
        let schedule = BucketSchedule::new(
            StorageDomain::new("domain").unwrap(), "standard".into(), window(10, 40), ["a".into(), "b".into()],
        ).unwrap();
        let buckets = [live(&schedule, 1, 0, 3), live(&schedule, 1, 10, 7), live(&schedule, 2, 0, 1)];
        let raised: Vec<_> = floors_to_raise(&buckets, Uuid::from_u128(1), 5).map(|live| live.bucket.epoch.get()).collect();
        assert_eq!(raised, vec![1]);
        assert_eq!(expired(&buckets, Timestamp(39)).count(), 0);
        let closed: Vec<_> = expired(&buckets, Timestamp(40)).map(|live| (live.bucket.database, live.bucket.epoch.get())).collect();
        assert_eq!(closed, vec![(Uuid::from_u128(1), 1), (Uuid::from_u128(2), 1)]);
    }
}
