//! The source Cell's recovery bucket lifecycle: the recovery witness's only `register_bucket`, `advance_floor` and
//! `close_bucket` caller.
//!
//! Each pass takes one online round of the keepers' clock, and no host clock decides anything here.
//! For every database with a birth record in this Cell whose head has not ended, it makes sure the bucket that
//! covers the round's ceiling and its successor exist: it creates their regional and escrow generations in the storage
//! domain's key home ([`BucketGenerations`]), then registers each in the witness with the class window and the
//! database's restorable floor.
//! The successor exists before its width begins, so a capture at a width boundary always finds a live bucket.
//! As the writer raises the database's restorable floor (the head annex's retained-history boundary), each pass raises
//! the floor of that database's live buckets to it, so no certificate ever offers a cut below retained history.
//! The expired buckets end beside the look at the databases. A head or a pool that gives no answer holds up
//! its own databases, and no key that is due.
//! A live bucket is destroyed only when the whole round lies at or past its fixed expiry ([`ExpiredBucket`]): its generations
//! are tombstoned in both key buckets first, then the witness closes it ([`DestroyedBucket`]), so a retried pass finishes a destruction an interrupted one left undone and a closed
//! epoch is never registered again.
//! No head carries a reason to keep a key longer: a key seals images of one bucket alone, and nobody reads them past its expiry.
//! A legal hold keeps the log and the files of its database, and never an image.
//! A database whose head ended keeps its buckets until they expire.
//! Each database's head is read in the pool its route names ([`CellDatabaseLogs`]), whichever pool serves it.

use std::{convert::Infallible, num::NonZeroU64, sync::Arc, time::Duration};

use futures::{StreamExt as _, stream};
use {logkeeper_proto::Head, logkeeper_law::OnlineBounds};
use rtdb_cell_registers::records::ControlRecords;
use rtdb_effects::plan::drive;
use rtdb_recovery_proof::{Bucket, Window, cell::LiveBucket};
use rtdb_dr_recovery::family_head::recovery::{
    buckets::{BucketGenerations, BucketSchedule, DestroyedBucket, ExpiredBucket}, cell::KeeperClock,
    witness::RecoveryWitness,
};
use rtdb_log::restorable_floor::RestorableFloor;
use rtdb_store::register::{Cell, Db};
use rtdb_storage_encoding::coord::Version;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    barrier::CellDatabaseLogs,
    bucket_run::{self, Act, End, Told, Unfinished},
    buckets_step::first_failure,
    pass_step::{Needs, OVERDUE_AFTER, bucket_needs, cadence_covers, overdue, raise_floor},
};
use crate::databases::WriterDatabases;
use rtdb_cell_registers::passes::run_job;
use crate::passes::Ticked;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bucket_ledger_step;

use bucket_ledger_step::Overdue;

/// How many heads a pass reads at a time.
const HEADS_AT_ONCE: usize = 32;

/// The part of a period after which a pass gives the head of one database up. With [`HEADS_AT_ONCE`] a pass then gets past about
/// two hundred databases that give no answer.
const HEAD_READS: u32 = 8;

/// How many expired buckets end at a time. Many of them share a page of the witness, and each change of a page has a bounded
/// number of attempts.
const ENDS_AT_ONCE: usize = 8;

/// Every period a shipping pass may take, so its newest coverage stays live: `2 · shipper < window − width`.
/// The lifecycle pass itself runs more often than once per width, so the successor bucket always precedes its start.
pub fn check_cadence(window: Window, lifecycle: Duration, shipper: Duration) -> Result<()> {
    let (width, lives) = (window.width_micros.get(), window.window_micros.get());
    if !cadence_covers(lifecycle.as_nanos(), shipper.as_nanos(), width, lives) {
        return Err(fault("The recovery bucket class cannot keep this Cell covered at these periods"));
    }
    Ok(())
}

/// Active Object: owns the recovery buckets of one source Cell.
pub struct RecoveryBuckets {
    ledger: BucketLedger,
    period: Duration,
    logs: CellDatabaseLogs,
    databases: Arc<dyn WriterDatabases>,
    records: ControlRecords,
    clock: Arc<dyn KeeperClock>,
    monotonic: Arc<dyn bijection_effects::Monotonic>,
}

/// The witness and key-home half of a pass: given the Cell's census, it registers, raises and closes buckets.
struct BucketLedger {
    witness: Arc<RecoveryWitness>,
    cell: Cell,
    schedule: BucketSchedule,
    generations: Arc<BucketGenerations>,
}

/// What one database contributes to a pass.
struct Census {
    database: Uuid,
    founder: Uuid,
    floor: Version,
}

impl RecoveryBuckets {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        witness: Arc<RecoveryWitness>, cell: Cell, schedule: BucketSchedule, generations: Arc<BucketGenerations>,
        period: Duration, shipper_period: Duration, logs: CellDatabaseLogs, databases: Arc<dyn WriterDatabases>,
        records: ControlRecords, clock: Arc<dyn KeeperClock>, monotonic: Arc<dyn bijection_effects::Monotonic>,
    ) -> Result<Self> {
        check_cadence(schedule.window(), period, shipper_period)?;
        Ok(Self { ledger: BucketLedger { witness, cell, schedule, generations }, period, logs, databases, records, clock, monotonic })
    }

    pub async fn run(self, cancel: CancellationToken) {
        let this = &self;
        run_job(Ticked::new(this.monotonic.as_ref(), this.period, || async move {
            match bijection_effects::within(this.monotonic.as_ref(), this.period, this.pass()).await.ok_or(()) {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::warn!(cell = %this.ledger.cell.as_str(), code = %error.code.name, "recovery bucket pass did not settle"),
                Err(_) => tracing::warn!(cell = %this.ledger.cell.as_str(), "recovery bucket pass exceeded its period"),
            }
        }), cancel.cancelled()).await;
    }

    /// One pass over the Cell: the databases get their next buckets, and beside that the expired buckets lose their keys. A
    /// failure on one database or bucket leaves the others settled and is reported.
    pub async fn pass(&self) -> Result<()> {
        let now = self.clock.round().await?;
        let live = self.ledger.witness.live_buckets(self.ledger.cell.as_str()).await?;
        let (settled, ended) = futures::join!(self.settle(&live, now), self.ledger.end_expired(&live, now));
        first_failure(settled, ended)
    }

    /// Gives every database of the Cell its buckets.
    async fn settle(&self, live: &[LiveBucket], now: OnlineBounds) -> Result<()> {
        let databases = self.records.named_databases(&self.ledger.cell).await?;
        let mut heads = stream::iter(databases.into_iter().map(|db| async move {
            let observed = bijection_effects::within(self.monotonic.as_ref(), self.period / HEAD_READS, self.observed(db)).await.ok_or(())
                .unwrap_or_else(|_| Err(fault("The head of a database gave no answer in time")));
            (db, observed)
        })).buffer_unordered(HEADS_AT_ONCE);
        let mut outcome = Ok(());
        while let Some((db, observed)) = heads.next().await {
            outcome = first_failure(outcome, self.settle_observed(db, observed, live, now).await);
        }
        outcome
    }

    async fn settle_observed(&self, db: Db, observed: Result<Option<Census>>, live: &[LiveBucket], now: OnlineBounds) -> Result<()> {
        match observed {
            Ok(None) => Ok(()),
            Ok(Some(database)) => self.ledger.settle(&database, live, now).await,
            Err(error) => {
                tracing::warn!(
                    cell = %self.ledger.cell.as_str(), database = %db.0, code = %error.code.name,
                    "the head of a database gave no answer, so it gets no new recovery bucket in this pass"
                );
                Err(error)
            }
        }
    }

    /// `None` for a database that has no route or has ended.
    async fn observed(&self, db: Db) -> Result<Option<Census>> {
        let Some(log) = self.logs.routed(db).await? else { return Ok(None) };
        let head = log.head().await.map_err(rtdb_log::log_error)?;
        if matches!(head.value, Head::Ended { .. }) {
            return Ok(None);
        }
        let floor = RestorableFloor::from_head(&head).map_err(|_| fault("A database head carries no readable restorable floor"))?;
        let founder = self.databases.opener().founder(db.0).await?;
        Ok(Some(Census { database: db.0, founder, floor: Version(floor.position) }))
    }
}

impl BucketLedger {
    async fn settle(&self, database: &Census, live: &[LiveBucket], now: OnlineBounds) -> Result<()> {
        // An expired bucket ends meanwhile, and nothing is certified in it any more.
        let live: Vec<_> = live.iter()
            .filter(|live| bucket_ledger_step::is_settled_with(live.bucket.database == database.database, ExpiredBucket::of(live, now).is_some()))
            .cloned().collect();
        let settled = self.settle_database(database, Timestamp(now.latest_begin_us()), &live).await;
        if let Err(error) = &settled {
            tracing::warn!(cell = %self.cell.as_str(), database = %database.database, code = %error.code.name, "recovery buckets did not settle");
        }
        settled
    }

    /// Ends every bucket of `live` that has expired. A bucket that fails keeps no other one from its end.
    async fn end_expired(&self, live: &[LiveBucket], now: OnlineBounds) -> Result<()> {
        self.tell_overdue(live, now);
        let futs: Vec<_> = live.iter().map(|bucket| self.end(bucket, now)).collect();
        stream::iter(futs).buffer_unordered(ENDS_AT_ONCE)
            .collect::<Vec<Result<End>>>().await.into_iter().map(|ended| ended.map(drop)).collect()
    }

    /// Tells an operator before the pass tries again, because an attempt that hangs is cut off with the pass.
    fn tell_overdue(&self, live: &[LiveBucket], now: OnlineBounds) {
        let late = live.iter().map(|live| live.bucket.expires_at.0)
            .filter(|expires_at| overdue(*expires_at, now.earliest_end_us(), OVERDUE_AFTER))
            .fold(None, |held, expires_at| Some(bucket_ledger_step::with_overdue(held, expires_at)));
        if let Some(Overdue { oldest, buckets }) = late {
            tracing::error!(
                target: "rtdb::incident", cell = %self.cell.as_str(), buckets, oldest_expiry = oldest,
                "Keys of recovery images are still there one day after their expiry, so images that should be unreadable are not"
            );
        }
    }

    async fn settle_database(&self, at: &Census, now: Timestamp, live: &[LiveBucket]) -> Result<()> {
        let current = self.schedule.covering(at.database, at.founder, now)?;
        let epoch = bucket_ledger_step::next_epoch(current.epoch.get()).and_then(NonZeroU64::new)
            .ok_or_else(|| fault("Recovery bucket epoch exhausted"))?;
        let next = self.schedule.at_epoch(at.database, at.founder, epoch)?;
        for bucket in [&current, &next] {
            self.open(bucket, live.iter().any(|live| live.bucket == *bucket), at.floor).await?;
        }
        for live in floors_to_raise(live, at.database, at.floor) {
            self.witness.advance_floor(self.cell.as_str(), &live.bucket, at.floor).await?;
        }
        Ok(())
    }

    /// Creates the keys of `bucket` and then registers it, unless it is `registered` already.
    async fn open(&self, bucket: &Bucket, registered: bool, floor: Version) -> Result<()> {
        let mut keys = false;
        loop {
            match bucket_needs(registered, keys) {
                Needs::Keys => {
                    self.generations.create(bucket).await?;
                    keys = true;
                }
                Needs::Registration => {
                    self.witness.register_bucket(self.cell.as_str(), bucket, self.schedule.window(), floor).await?;
                    return Ok(());
                }
                Needs::Nothing => return Ok(()),
            }
        }
    }

    /// Ends `live` if its expiry has passed for certain at `now`.
    async fn end(&self, live: &LiveBucket, now: OnlineBounds) -> Result<End> {
        let port = |act| async move { Ok::<_, Infallible>(self.act(live, now, act).await.unwrap_or_else(Told::Failed)) };
        let Ok(end) = drive(bucket_run::begin(), port).await;
        end.map_err(|unfinished| match unfinished {
            Unfinished::Failed(why) => {
                tracing::warn!(
                    cell = %self.cell.as_str(), database = %live.bucket.database, epoch = live.bucket.epoch, code = %why.code.name,
                    "an expired recovery bucket did not end; the next pass goes on"
                );
                why
            }
            Unfinished::Unsettled => fault("An act on a recovery bucket got the answer to another one"),
        })
    }

    async fn act(
        &self, live: &LiveBucket, now: OnlineBounds, act: Act<ExpiredBucket, DestroyedBucket>,
    ) -> Result<Told<ExpiredBucket, DestroyedBucket, Anomaly>> {
        Ok(match act {
            // `Past` stays true, so the round of the pass serves every bucket.
            Act::Judge => ExpiredBucket::of(live, now).map_or(Told::Lives, Told::Expired),
            Act::Destroy(expired) => Told::Destroyed(self.generations.destroy(expired).await?),
            Act::Close(destroyed) => {
                self.witness.close_bucket(self.cell.as_str(), &destroyed).await?;
                Told::Closed
            }
        })
    }
}

/// Live buckets of `database` whose restorable floor is below the database's retained-history floor.
fn floors_to_raise(live: &[LiveBucket], database: Uuid, floor: Version) -> impl Iterator<Item = &LiveBucket> {
    live.iter().filter(move |live| raise_floor(live.bucket.database.as_u128(), database.as_u128(), live.restorable_floor.0, floor.0))
}

fn fault(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME_FAULT, message)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicI64;

    use rtdb_effects::manual::SharedWall;
    use rtdb_keys::{BucketKeyService, GenerationState, KeyService};
    use rtdb_dr_recovery::family_head::recovery::{
        buckets::generation_name, cell::keeper_rounds::round_at, witness::{WitnessTime, memory::MemoryWitnessTable},
    };
    use rtdb_domain::storage_domain::StorageDomain;

    use super::*;

    fn window(width: u64, window: u64) -> Window {
        Window { width_micros: NonZeroU64::new(width).unwrap(), window_micros: NonZeroU64::new(window).unwrap() }
    }

    fn live(schedule: &BucketSchedule, database: u128, at: i64, floor: u64) -> LiveBucket {
        LiveBucket {
            bucket: schedule.covering(Uuid::from_u128(database), Uuid::from_u128(9), Timestamp(at)).unwrap(),
            window: schedule.window(),
            restorable_floor: Version(floor),
        }
    }

    #[test]
    fn a_later_settlement_never_replaces_the_first_failure() {
        assert_eq!(first_failure(Err(1), Err(2)), Err(1));
        assert_eq!(first_failure(Err(1), Ok(())), Err(1));
        assert_eq!(first_failure(Ok(()), Err(2)), Err(2));
        assert_eq!(first_failure::<u8>(Ok(()), Ok(())), Ok(()));
    }

    #[test]
    fn the_cadence_keeps_two_shipping_periods_inside_each_buckets_live_tail() {
        let class = window(10_000_000, 40_000_000);
        assert!(check_cadence(class, Duration::from_secs(5), Duration::from_secs(14)).is_ok());
        assert!(check_cadence(class, Duration::from_secs(5), Duration::from_secs(15)).is_err(), "2 · 15 s is not below 30 s");
        assert!(check_cadence(class, Duration::from_secs(10), Duration::from_secs(1)).is_err(),
            "a lifecycle pass once per width can miss the successor's start");
        assert!(check_cadence(class, Duration::ZERO, Duration::from_secs(1)).is_err());
        assert!(check_cadence(class, Duration::from_secs(1), Duration::ZERO).is_err());
        let tick = Duration::from_nanos(1);
        assert!(check_cadence(window(1, 2), tick, tick).is_err());
        assert!(check_cadence(window(2, 3), tick, tick).is_ok());
        assert!(check_cadence(class, Duration::MAX, tick).is_err());
        assert!(check_cadence(class, tick, Duration::MAX).is_err());
    }

    #[test]
    fn a_pass_raises_only_its_databases_lower_floors() {
        let schedule = BucketSchedule::new(
            StorageDomain::new("domain").unwrap(), "standard".into(), window(10, 40), ["a".into(), "b".into()],
        ).unwrap();
        let buckets = [live(&schedule, 1, 0, 3), live(&schedule, 1, 10, 7), live(&schedule, 1, 20, 5), live(&schedule, 2, 0, 1)];
        let raised: Vec<_> = floors_to_raise(&buckets, Uuid::from_u128(1), Version(5)).map(|live| live.bucket.epoch.get()).collect();
        assert_eq!(raised, vec![1]);
    }

    const CELL: &str = "source";
    const DATABASE: Uuid = Uuid::from_u128(1);
    const FOUNDER: Uuid = Uuid::from_u128(9);

    struct Pass {
        ledger: BucketLedger,
        clock: Arc<AtomicI64>,
        service: Arc<dyn KeyService>,
        _keys: tempfile::TempDir,
    }

    impl Pass {
        /// A ledger over an in-memory witness whose Cell is enrolled, and a file key home, at witness time 0.
        async fn open() -> Self {
            let domain = StorageDomain::new("domain").unwrap();
            let schedule = BucketSchedule::new(domain.clone(), "standard".into(), window(10, 40), ["a".into(), "b".into()]).unwrap();
            let clock = Arc::new(AtomicI64::new(0));
            let table = MemoryWitnessTable::new(["a", "b", "c"]);
            let witness = Arc::new(RecoveryWitness::new(
                table.replica("a"), WitnessTime::new(SharedWall::over(Arc::clone(&clock)), Duration::ZERO),
            ));
            witness.enroll_cell(CELL, Uuid::from_u128(2), NonZeroU64::MIN).await.unwrap();
            let keys = tempfile::tempdir().unwrap();
            let (service, retirement) = BucketKeyService::files(domain.clone(), keys.path(), Default::default(), &rtdb_effects::system::effects()).await.unwrap().with_retirement();
            let generations = Arc::new(BucketGenerations::new(domain, Arc::new(retirement)));
            Self {
                ledger: BucketLedger { witness, cell: Cell::new(CELL.to_owned()), schedule, generations },
                clock,
                service,
                _keys: keys,
            }
        }

        async fn at(&self, now: i64, floor: u64) -> Vec<LiveBucket> {
            self.with_host_clock(now, now, floor).await
        }

        /// One pass at keeper time `now` on a host whose clock reads `host`.
        async fn with_host_clock(&self, now: i64, host: i64, floor: u64) -> Vec<LiveBucket> {
            self.clock.store(host, std::sync::atomic::Ordering::SeqCst);
            let (now, live) = (round_at(now), self.ledger.witness.live_buckets(CELL).await.unwrap());
            let database = Census { database: DATABASE, founder: FOUNDER, floor: Version(floor) };
            let (settled, ended) = futures::join!(self.ledger.settle(&database, &live, now), self.ledger.end_expired(&live, now));
            settled.and(ended).unwrap();
            self.ledger.witness.live_buckets(CELL).await.unwrap()
        }

        async fn states(&self, bucket: &Bucket) -> Vec<GenerationState> {
            let [first, second] = &bucket.regional_keys;
            let mut states = Vec::new();
            for generation in [first.generation, second.generation, bucket.escrow] {
                states.push(self.service.state(generation_name(generation)).await.unwrap());
            }
            states
        }
    }

    fn epochs(live: &[LiveBucket]) -> Vec<(u64, u64)> {
        live.iter().map(|live| (live.bucket.epoch.get(), live.restorable_floor.0)).collect()
    }

    #[tokio::test]
    async fn a_host_clock_that_runs_fast_destroys_no_live_bucket_and_registers_no_later_one() {
        let pass = Pass::open().await;
        let first = pass.at(0, 3).await[0].bucket.clone();
        let live = pass.with_host_clock(5, first.expires_at.0 * 100, 4).await;
        assert_eq!(epochs(&live), vec![(1, 4), (2, 4)]);
        assert!(pass.states(&first).await.iter().all(|state| *state == GenerationState::Live));
        // The next pass, on a host whose clock is right, destroys nothing either.
        assert_eq!(epochs(&pass.at(6, 5).await), vec![(1, 5), (2, 5)]);
        assert!(pass.states(&first).await.iter().all(|state| *state == GenerationState::Live));
    }

    /// The keys of an expired bucket go without a look at any database.
    #[tokio::test]
    async fn expired_keys_go_without_an_answer_of_any_database() {
        let pass = Pass::open().await;
        let first = pass.at(0, 3).await[0].bucket.clone();
        let live = pass.ledger.witness.live_buckets(CELL).await.unwrap();
        pass.ledger.end_expired(&live, round_at(first.expires_at.0)).await.unwrap();
        assert!(pass.states(&first).await.iter().all(|state| *state == GenerationState::Destroyed));
        assert!(pass.ledger.witness.live_buckets(CELL).await.unwrap().iter().all(|live| live.bucket != first));
    }

    #[tokio::test]
    async fn a_full_pass_registers_raises_destroys_and_never_registers_a_closed_epoch_again() {
        let pass = Pass::open().await;

        // The covering bucket and its successor are registered at the database's floor, their generations live.
        let live = pass.at(0, 3).await;
        assert_eq!(epochs(&live), vec![(1, 3), (2, 3)]);
        let first = live[0].bucket.clone();
        assert!(pass.states(&first).await.iter().all(|state| *state == GenerationState::Live));

        // A raised retained-history floor raises every live bucket of the database; a repeated pass is idempotent.
        assert_eq!(epochs(&pass.at(5, 7).await), vec![(1, 7), (2, 7)]);
        assert_eq!(epochs(&pass.at(5, 7).await), vec![(1, 7), (2, 7)]);

        // At its expiry the first bucket's generations are tombstoned and the witness closes it; later epochs stay.
        let live = pass.at(first.expires_at.0, 7).await;
        assert!(live.iter().all(|live| live.bucket.epoch.get() > 1), "{:?}", epochs(&live));
        assert!(pass.states(&first).await.iter().all(|state| *state == GenerationState::Destroyed));

        // A closed epoch is never registered again, in the witness or in the key home.
        assert!(pass.ledger.witness.register_bucket(CELL, &first, pass.ledger.schedule.window(), Version(7)).await.is_err());
        assert!(pass.ledger.generations.create(&first).await.is_err());
        assert!(pass.ledger.witness.live_buckets(CELL).await.unwrap().iter().all(|live| live.bucket != first));
    }
}
