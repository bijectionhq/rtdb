//! The databases a process follows for pool reads (Monitor Object).
//!
//! A pool read of a database this process does not write is served from a followed handle: a read-only seat whose
//! replica folds the database's log as it grows ([`crate::replica`]). `Followers` holds at most `capacity` of them,
//! opened on first read and kept while they are read; the least recently read is dropped first, which ends its replica.
//! One open runs per database at a time, and every concurrent reader of it waits on that open. A replica that ended
//! (its database was parked when it opened, its log could not be read for long, or it latched a log regression) is dropped
//! at once, read or not: it holds the database's decoded rows, and it applies no erasure any more. The next read
//! follows the database afresh from its current head.

use std::{collections::BTreeMap, sync::{Arc, Weak}};

use parking_lot::Mutex;
use rtdb_budget::lru::Lru;
use rtdb_database::{
    DatabaseHandle, ScopeFilter,
    replica::{
        AppliedHead, DEFAULT_PUSH_FEED_CAPACITY, PublishOutcome, PushBatchNotification, PushSubscription,
        ReplicaHandle, ReplicaPushFeed,
    },
};
use rtdb_cell_registers::{pool_logs::ScopedLog, records::ControlRecords};
use rtdb_served::claims::ClaimKeeper;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::DatabaseOpener;
use tokio::sync::{OnceCell, Semaphore};

use crate::observed::{LogPlace, Observed};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod followers_step;
use followers_step::{self as step, Opened};

type Slot<T> = OnceCell<(Arc<DatabaseHandle>, T)>;

struct Cache<T> {
    ready: Lru<DatabaseId, Arc<Slot<T>>>,
    opening: BTreeMap<DatabaseId, Weak<Slot<T>>>,
}

/// The evidence captured with an open belongs to the same slot as its replica.
pub struct Followers<T = ()> {
    followed: Arc<Mutex<Cache<T>>>,
    permits: Semaphore,
}

impl Followers {
    pub async fn follow<F>(&self, db_id: DatabaseId, open: impl FnOnce() -> F) -> Result<Arc<DatabaseHandle>>
    where F: Future<Output = Result<DatabaseHandle>> {
        self.follow_with(db_id, || async { Ok((open().await?, ())) }).await.map(|pair| pair.0)
    }
}

impl<T: Clone + Send + Sync + 'static> Followers<T> {
    /// Bounds resident replicas and concurrent opens independently.
    pub fn new(capacity: usize) -> Self {
        let capacity = step::seats(capacity, Semaphore::MAX_PERMITS);
        Self {
            followed: Arc::new(Mutex::new(Cache { ready: Lru::new(capacity), opening: BTreeMap::new() })),
            permits: Semaphore::new(capacity),
        }
    }

    pub(crate) async fn follow_with<F>(
        &self, db_id: DatabaseId, open: impl FnOnce() -> F,
    ) -> Result<(Arc<DatabaseHandle>, T)>
    where F: Future<Output = Result<(DatabaseHandle, T)>> {
        let existing = {
            let mut cache = self.followed.lock();
            if let Some(pair) = cache.resident(db_id) { return Ok(pair); }
            cache.opening.get(&db_id).and_then(Weak::upgrade)
        };
        let (slot, permit) = match existing {
            Some(slot) => (slot, None),
            None => {
                let permit = self.open_permit().await;
                let mut cache = self.followed.lock();
                if let Some(pair) = cache.resident(db_id) { return Ok(pair); }
                cache.opening.retain(|_, slot| step::has_holders(slot.strong_count()));
                if let Some(slot) = cache.opening.get(&db_id).and_then(Weak::upgrade) {
                    (slot, None)
                } else {
                    let slot = Arc::new(OnceCell::new());
                    cache.opening.insert(db_id, Arc::downgrade(&slot));
                    (slot, Some(permit))
                }
            }
        };
        let pair = slot.get_or_try_init(|| async {
            // A waiter can take over after a cancelled or failed initializer.
            let _permit = match permit {
                Some(permit) => permit,
                None => self.open_permit().await,
            };
            open().await.map(|(handle, evidence)| (Arc::new(handle), evidence))
        }).await?;
        let mut cache = self.followed.lock();
        let current = step::holds_slot(cache.opening.get(&db_id).map(|current| current.ptr_eq(&Arc::downgrade(&slot))));
        match step::settle(current, pair.0.follower_ended()) {
            Opened::Superseded => {}
            Opened::Ended => { cache.opening.remove(&db_id); }
            Opened::Kept => {
                cache.opening.remove(&db_id);
                cache.ready.insert(db_id, Arc::clone(&slot), 1);
                rtdb_effects::task::spawn(Self::release_at_end(Arc::downgrade(&self.followed), db_id, Arc::downgrade(&slot), pair.0.follower_end()));
            }
        }
        Ok(pair.clone())
    }

    /// Drops `slot` once its replica ended. It owns neither the cache nor the replica.
    async fn release_at_end(cache: Weak<Mutex<Cache<T>>>, db_id: DatabaseId, slot: Weak<Slot<T>>, end: impl Future<Output = ()>) {
        end.await;
        let Some(cache) = cache.upgrade() else { return };
        let mut cache = cache.lock();
        if step::holds_slot(cache.ready.get_mut(&db_id).map(|resident| std::ptr::eq(Arc::as_ptr(resident), slot.as_ptr()))) {
            cache.ready.remove(&db_id);
        }
    }

    #[allow(clippy::expect_used, reason = "Nothing closes this semaphore, and an open without a permit would pass the limit.")]
    async fn open_permit(&self) -> tokio::sync::SemaphorePermit<'_> {
        self.permits.acquire().await.expect("the follower monitor owns its semaphore")
    }

    /// Stops following without allowing an earlier open to reinstall itself.
    pub fn forget(&self, db_id: DatabaseId) {
        let mut cache = self.followed.lock();
        cache.ready.remove(&db_id);
        cache.opening.remove(&db_id);
    }

    pub(crate) fn discard(&self, db_id: DatabaseId, handle: &Arc<DatabaseHandle>) {
        let mut cache = self.followed.lock();
        if step::holds_slot(cache.ready.get_mut(&db_id).and_then(|slot| slot.get()).map(|pair| Arc::ptr_eq(&pair.0, handle))) {
            cache.ready.remove(&db_id);
        }
    }

    /// Whether a replica of `db_id` is retained and still follows.
    pub(crate) fn follows(&self, db_id: DatabaseId) -> bool { self.followed.lock().resident(db_id).is_some() }

    /// How many replicas are retained and still follow.
    pub fn active(&self) -> usize {
        let mut count = 0;
        self.followed.lock().ready.retain(|_, slot| {
            let live = step::follows(slot.get().map(|pair| pair.0.follower_ended()));
            count = step::counted(count, live);
            live
        });
        count
    }
}

impl<T: Clone> Cache<T> {
    fn resident(&mut self, db_id: DatabaseId) -> Option<(Arc<DatabaseHandle>, T)> {
        let pair = self.ready.get_mut(&db_id)?.get()?;
        if step::follows(Some(pair.0.follower_ended())) { return Some(pair.clone()); }
        self.ready.remove(&db_id);
        None
    }
}

/// The scope check of a followed reader of a database the reading process does not write: the pool the caller's capability
/// names, what the standing and the log say of the database now, and the writer epoch it names. It asks the records of the
/// cell and the log of the pool, never a seat, so a node and a follower check alike.
pub(crate) struct StandingScope {
    pub(crate) pool: Pool,
    pub(crate) log: ScopedLog,
    pub(crate) records: ControlRecords,
    pub(crate) db: Db,
}

#[async_trait::async_trait]
impl rtdb_database::ScopeFilter for StandingScope {
    async fn check(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        self.require_pool(pool)?;
        self.checked(writer_epoch).await.map(drop)
    }
}

impl StandingScope {
    pub(crate) fn require_pool(&self, pool: Option<&str>) -> Result<()> {
        if !step::pool_admitted(pool.map(|pool| pool == self.pool.as_str())) {
            return Err(Anomaly::from_code(rtdb_writer::errors::WORKLOAD_GRANT, "The workload grant names a different writer pool"));
        }
        Ok(())
    }

    /// The database, while `writer_epoch` is the epoch that serves it.
    pub(crate) async fn checked(&self, writer_epoch: u64) -> Result<Observed> {
        let observed = self.live().await?;
        crate::head_evidence::require_scope(&self.log, &observed, writer_epoch)?;
        Ok(observed)
    }

    /// The database that a suspension stands over. No epoch is asked for, because the epoch of a suspended database serves
    /// nobody.
    pub(crate) async fn suspended(&self) -> Result<Observed> {
        let observed = self.live().await?;
        observed.standing.require_unquarantined(self.db)?;
        if !observed.standing.is_suspended() {
            return Err(Anomaly::from_code(rtdb_value::errors::FOLLOWER_UNAVAILABLE, "The suspension was lifted during the read"));
        }
        Ok(observed)
    }

    async fn live(&self) -> Result<Observed> {
        let observed = Observed::read(&self.records, &self.cell(), &self.log, self.db).await?
            .ok_or_else(|| Anomaly::gone("The database does not exist"))?;
        self.require_live(&observed).await?;
        Ok(observed)
    }

    fn cell(&self) -> Cell { Cell::new(self.log.scope.cell.as_str()) }

    /// Refuses a database that ended, that is moving, or that the log of this pool does not have.
    async fn require_live(&self, observed: &Observed) -> Result<()> {
        if observed.standing.is_ended() { return Err(Anomaly::gone("The database has ended")); }
        observed.record.value.require_not_moving()?;
        match &observed.log {
            LogPlace::Writing(_) | LogPlace::Parked { .. } => Ok(()),
            LogPlace::Over { .. } => Err(crate::head_evidence::end_unsettled(self.db)),
            LogPlace::Returning => Err(crate::observed::coming_back(self.db)),
            LogPlace::Absent =>
                Err(self.records.departure(&self.cell(), &self.pool, self.db, observed.life()).await?.refusal()),
        }
    }
}

/// A read-only seat of a pool database opened at one observation: its pool, scope and standing are checked on the observation
/// the seat opens at (`CutView` CV6), and the scope check rechecks later reads.
pub(crate) struct CheckedReader {
    pub(crate) seat: rtdb_writer::WriterHandle,
    pub(crate) scope: Arc<StandingScope>,
    pub(crate) observed: Observed,
}

/// Opens a read-only seat at what the cell and the log say of the database now, or at `observed` when the caller already read
/// it, after the one scope check (CV6): the follower's open and a cut view's `HeadSelector::Latest` and
/// `HeadSelector::Observed` share it.
pub(crate) async fn checked_reader(scope: StandingScope, opener: &DatabaseOpener, observed: Option<Observed>) -> Result<CheckedReader> {
    let observed = match observed {
        Some(observed) => {
            scope.require_live(&observed).await?;
            observed
        }
        None => scope.live().await?,
    };
    observed.standing.require_unquarantined(scope.db)?;
    let buffers = opener.buffers();
    let seat = opener.reader_at_head(scope.log.clone(), observed.clone(), buffers.object_store().as_ref()).await?;
    Ok(CheckedReader { seat, scope: Arc::new(scope), observed })
}

/// Opens a pool follower at the checked database, with the scope check for subsequent reads, and answers the writer epoch that
/// it opened under. `claims` keeps every position that it shows. Only [`crate::pool_reads::PoolReads`] opens one, for the repeated bounded reads it keeps it for; a one-off
/// read opens a cut view instead ([`crate::cut_views::CutViews::open_cut_view`]).
pub(crate) async fn open_pool_follower(
    scope: StandingScope, opener: &DatabaseOpener, claims: ClaimKeeper,
) -> Result<(DatabaseHandle, u64)> {
    let CheckedReader { seat, scope, observed } = checked_reader(scope, opener, None).await?;
    Ok((DatabaseHandle::follow_pool(Arc::new(seat), scope, claims).await?, observed.writer_epoch()))
}

/// Only tests use this hub: no process sends a notification, and a follower learns of new frames from its poll.
///
/// Non-blocking per-database push-tail hub (Monitor Object) routing quorum-authenticated committed batch
/// notifications to local follower replicas.
///
/// Publishing is strictly synchronous and O(1): slow or disconnected subscribers never stall the writer, instead
/// receiving `PushRecv::Lagged` and falling back cleanly to a read of the log.
#[derive(Clone, Debug)]
pub struct FollowerPushHub {
    capacity: usize,
    feeds: Arc<Mutex<BTreeMap<DatabaseId, ReplicaPushFeed>>>,
}

impl Default for FollowerPushHub {
    fn default() -> Self {
        Self::new(DEFAULT_PUSH_FEED_CAPACITY)
    }
}

impl FollowerPushHub {
    /// Creates a push hub whose per-database bounded channels each hold at most `capacity.max(1)` notifications.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: step::feed_capacity(capacity),
            feeds: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    /// Subscribes a follower replica of `db_id` to future committed batch notifications.
    pub fn subscribe(&self, db_id: DatabaseId) -> PushSubscription {
        let mut feeds = self.feeds.lock();
        feeds.entry(db_id).or_insert_with(|| ReplicaPushFeed::new(self.capacity)).subscribe()
    }

    /// Publishes a committed batch notification without ever blocking or awaiting subscribers.
    pub fn publish(&self, notification: PushBatchNotification) -> PublishOutcome {
        let db_id = notification.database();
        let mut feeds = self.feeds.lock();
        let Some(feed) = feeds.get(&db_id) else {
            return PublishOutcome::NoSubscribers;
        };
        let outcome = feed.publish(notification);
        if outcome == PublishOutcome::NoSubscribers {
            feeds.remove(&db_id);
        }
        outcome
    }

    /// The number of live follower subscriptions currently listening for `db_id`.
    pub fn subscriber_count(&self, db_id: DatabaseId) -> usize {
        self.feeds.lock().get(&db_id).map_or(0, ReplicaPushFeed::subscriber_count)
    }

    /// Prunes databases whose last subscriber has dropped, returning the number of channels removed.
    pub fn prune_idle(&self) -> usize {
        let mut feeds = self.feeds.lock();
        let before = feeds.len();
        feeds.retain(|_, feed| step::has_holders(feed.subscriber_count()));
        step::pruned(before, feeds.len())
    }
}

/// Only tests open one ([`open_push_replica`]).
/// A push-tailing followed replica opened at a checked database, paired with its scope authority.
pub struct PushFollowedReplica {
    _owner: Arc<()>,
    _writes: Arc<rtdb_writer::WriterHandle>,
    replica: ReplicaHandle,
    scope: Arc<StandingScope>,
    observed: Observed,
}

impl PushFollowedReplica {
    pub fn replica(&self) -> &ReplicaHandle { &self.replica }
    /// What the replica opened at.
    pub fn observed(&self) -> &Observed { &self.observed }
    pub fn applied(&self) -> AppliedHead { self.replica.applied() }
    pub fn head(&self) -> Result<rtdb_fold_persisted::head::HeadState> { self.replica.head() }

    pub fn ended(&self) -> bool {
        let applied = self.replica.applied();
        step::replica_ended(applied.ended, applied.fault.is_some())
    }

    pub async fn admitted(&self, min_cut: u64, until: bijection_effects::Tick) -> Result<rtdb_fold_persisted::head::HeadState> {
        self.replica.admitted(min_cut, until).await
    }

    pub async fn progress(&self) -> Result<rtdb_database::replica::ReplicaProgress> {
        self.replica.progress().await
    }

    pub async fn check_scope(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        self.scope.check(writer_epoch, pool).await
    }
}

/// Only tests call this.
/// Opens a push-tailing pool follower at the checked database, waking immediately on the [`PushBatchNotification`]s from
/// `push` and falling back cleanly to the log on `Lagged` or channel close.
pub async fn open_push_replica(
    pool: &Pool,
    log: &ScopedLog,
    records: &ControlRecords,
    opener: &DatabaseOpener,
    db_id: DatabaseId,
    claims: ClaimKeeper,
    push: PushSubscription,
) -> Result<PushFollowedReplica> {
    let scope = StandingScope { pool: pool.clone(), log: log.clone(), records: records.clone(), db: Db(db_id.uuid()) };
    let CheckedReader { seat, scope, observed } = checked_reader(scope, opener, None).await?;
    let writes = Arc::new(seat);
    let owner = Arc::new(());
    let seed = writes.assign_follower(&owner).await?;
    let replica = ReplicaHandle::spawn_with_push(seed, claims, writes.monotonic(), push).await?;
    Ok(PushFollowedReplica { _owner: owner, _writes: writes, replica, scope, observed })
}

#[cfg(test)]
mod tests {
    use rtdb_value::timestamp::Timestamp;
    use uuid::Uuid;

    use super::*;
    use crate::test_support::{claims, hosted_cell::HostedCell};

    #[tokio::test]
    async fn a_followed_database_is_opened_once_and_shared_by_its_readers() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(3);
        cell.create(id).await;
        let _writer = cell.writer(id, 1).await;
        let followers = Followers::new(4);
        let opens = std::sync::atomic::AtomicUsize::new(0);
        let (opens, cell) = (&opens, &cell);
        let open = move || async move {
            opens.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            DatabaseHandle::follow(std::sync::Arc::new(cell.reader(id).await), claims::kept()).await
        };
        let first = followers.follow(DatabaseId::from(id), open).await.unwrap();
        let second = followers.follow(DatabaseId::from(id), open).await.unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(opens.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert!(first.follows());
    }

    #[tokio::test]
    async fn concurrent_parked_readers_share_one_open_without_retaining_the_ended_replica() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(6);
        cell.create(id).await;
        let followers = Followers::new(1);
        let gate = Semaphore::new(0);
        let open = || async {
            gate.acquire().await.unwrap().forget();
            DatabaseHandle::follow(Arc::new(cell.reader(id).await), claims::kept()).await
        };
        let mut first = Box::pin(followers.follow(DatabaseId::from(id), open));
        let mut second = Box::pin(followers.follow(DatabaseId::from(id), || async { panic!("duplicate open") }));
        assert!(futures::poll!(first.as_mut()).is_pending());
        assert!(futures::poll!(second.as_mut()).is_pending());
        gate.add_permits(1);
        let (first, second) = futures::try_join!(first, second).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert!(first.follower_ended());
        assert_eq!(followers.active(), 0);
        let weak = Arc::downgrade(&first);
        drop((first, second));
        assert!(weak.upgrade().is_none());
    }

    #[tokio::test]
    async fn an_ended_replica_leaves_memory_though_nobody_reads_its_database_again() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(7);
        cell.create(id).await;
        let writer = cell.writer(id, 1).await;
        let followers = Followers::new(4);
        let handle = followers.follow(DatabaseId::from(id), || async { DatabaseHandle::follow(Arc::new(cell.reader(id).await), claims::kept()).await }).await.unwrap();
        let (weak, end) = (Arc::downgrade(&handle), handle.follower_end());
        drop(handle);
        assert!(weak.upgrade().is_some(), "a followed database is kept for its next reader");
        cell.park(id, &writer).await;
        drop(writer);
        end.await;
        for _ in 0..1_000 {
            if weak.upgrade().is_none() { return; }
            tokio::task::yield_now().await;
        }
        panic!("an ended replica stayed in the cache");
    }

    #[tokio::test]
    async fn the_least_recently_read_database_is_dropped_past_capacity() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let (one, two) = (Uuid::from_u128(4), Uuid::from_u128(5));
        cell.create(one).await;
        cell.create(two).await;
        let _first_writer = cell.writer(one, 1).await;
        let _second_writer = cell.writer(two, 1).await;
        let followers = Followers::new(1);
        let cell = &cell;
        let open = |id: Uuid| move || async move { DatabaseHandle::follow(std::sync::Arc::new(cell.reader(id).await), claims::kept()).await };
        let first = followers.follow(DatabaseId::from(one), open(one)).await.unwrap();
        followers.follow(DatabaseId::from(two), open(two)).await.unwrap();
        let reopened = followers.follow(DatabaseId::from(one), open(one)).await.unwrap();
        assert!(!Arc::ptr_eq(&first, &reopened), "past capacity the least recently read database was dropped and opened again");
    }

    fn put_table(key: u8, table: &str) -> rtdb_tx::transact::GuardedWrite {
        use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
        use rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value};
        GuardedWrite {
            adapter: None,
            request_digest: None,
            request_memory: None,
            anchor: Default::default(),
            key: rtdb_domain::retry_identity::RetryIdentity::perpetual([key.max(1); 16]).unwrap(),
            require: vec![],
            window: Window::default(),
            guards: vec![],
            otherwise: Effects::default(),
            requires: vec![],
            then: RowEffect::Put {
                table: TableRef::new("public", table),
                rows: vec![Row {
                    id: EntityId::Integer(i64::from(key)),
                    valid: None,
                    cells: [("k".into(), TxCell::Value(Value::Utf8(table.into())))].into(),
                }],
                if_absent: false,
            }
            .into(),
        }
    }

    #[tokio::test]
    async fn push_tailing_replica_wakes_immediately_on_a_notification_and_ignores_one_of_another_database() {
        use std::time::{Duration, Instant};
        use rtdb_storage_encoding::coord::Cut;
        use rtdb_storage_encoding::id::TableRef;

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x501);
        let db_id = DatabaseId::from(id);
        cell.create(id).await;
        let writer = cell.writer(id, 1).await;
        writer.transact(put_table(1, "initial")).await.unwrap();

        let hub = FollowerPushHub::new(16);
        let pool = Pool::new(crate::test_support::cell_logs::CellLogs::scope().pool.to_string());
        let log = cell.logs().observer_pool();
        let follower = open_push_replica(&pool, &log, &cell.records(), cell.storage(), db_id, claims::kept(), hub.subscribe(db_id)).await.unwrap();
        assert_eq!(hub.subscriber_count(db_id), 1);

        // Wait briefly so the follower settles into its caught-up wait_after backoff window.
        let initial_cut = follower.head().unwrap().cut().basis.position();
        assert!(rtdb_adapter_feeds::read_capture::CapturedHead::from(follower.head().unwrap()).contains_table(&TableRef::new("public", "initial")));

        // A push for another database never advances this follower.
        let wrong_db = DatabaseId::from(Uuid::from_u128(0x999));
        let wrong_notif = PushBatchNotification::fixture(Cut::new(wrong_db.0, 99), rtdb_storage_encoding::coord::Lsn(99));
        assert_eq!(hub.publish(wrong_notif), PublishOutcome::NoSubscribers);
        assert_eq!(follower.head().unwrap().cut().basis.position(), initial_cut);

        // Commit a real batch on the primary writer, then push its notification.
        let committed = writer.transact(put_table(2, "pushed_live")).await.unwrap();
        let committed_lsn = cell.logs().committed(id).await.unwrap();
        let notif = PushBatchNotification::fixture(committed.basis, committed_lsn);

        let started = Instant::now();
        assert_eq!(hub.publish(notif), PublishOutcome::Delivered(1));
        let deadline = rtdb_effects::system::monotonic().now().saturating_add(Duration::from_secs(2));
        let admitted = follower.admitted(committed.basis.position(), deadline).await.unwrap();
        let wake_latency = started.elapsed();

        assert!(rtdb_adapter_feeds::read_capture::CapturedHead::from(admitted.clone()).contains_table(&TableRef::new("public", "pushed_live")));
        assert!(admitted.cut().basis.position() >= committed.basis.position());
        assert!(
            wake_latency < Duration::from_millis(200),
            "push-triggered catch-up should wake without waiting for poll timers, took {wake_latency:?}"
        );
    }

    #[tokio::test]
    async fn push_tailing_replica_falls_back_to_the_log_on_lagged_notifications_without_blocking_publisher() {
        use std::time::Duration;
        use rtdb_storage_encoding::id::TableRef;

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x502);
        let db_id = DatabaseId::from(id);
        cell.create(id).await;
        let writer = cell.writer(id, 1).await;
        writer.transact(put_table(1, "seed")).await.unwrap();

        // Tiny bounded ring (capacity 2) + an extra stalled subscriber that never reads.
        let hub = FollowerPushHub::new(2);
        let _stalled = hub.subscribe(db_id);
        let follower_sub = hub.subscribe(db_id);

        // Commit 6 batches and publish 6 notifications before the follower even starts draining the ring,
        // overflowing the capacity-2 buffer so the follower observes `Lagged`.
        let mut last_cut = None;
        for step in 2..=7u8 {
            let cut = writer.transact(put_table(step, &format!("lag_{step}"))).await.unwrap();
            let lsn = cell.logs().committed(id).await.unwrap();
            let notif = PushBatchNotification::fixture(cut.basis, lsn);
            assert_eq!(hub.publish(notif), PublishOutcome::Delivered(2));
            last_cut = Some(cut.basis);
        }
        let target_cut = last_cut.unwrap();

        let pool = Pool::new(crate::test_support::cell_logs::CellLogs::scope().pool.to_string());
        let log = cell.logs().observer_pool();
        let follower = open_push_replica(&pool, &log, &cell.records(), cell.storage(), db_id, claims::kept(), follower_sub).await.unwrap();

        // Commit one more batch and burst past capacity again while follower is running.
        let final_cut = writer.transact(put_table(8, "after_lag")).await.unwrap();
        let final_lsn = cell.logs().committed(id).await.unwrap();
        for _ in 0..5 {
            let notif = PushBatchNotification::fixture(final_cut.basis, final_lsn);
            assert_eq!(hub.publish(notif), PublishOutcome::Delivered(2));
        }

        let deadline = rtdb_effects::system::monotonic().now().saturating_add(Duration::from_secs(2));
        let admitted = follower.admitted(final_cut.basis.position(), deadline).await.unwrap();
        assert!(admitted.cut().basis.position() >= target_cut.position());
        assert!(rtdb_adapter_feeds::read_capture::CapturedHead::from(admitted).contains_table(&TableRef::new("public", "after_lag")));

        // Dropping both subscribers releases the replica task and allows idle cleanup without blocking.
        drop(follower);
        drop(_stalled);
        for _ in 0..50 {
            if hub.subscriber_count(db_id) == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(hub.subscriber_count(db_id), 0);
        assert_eq!(hub.prune_idle(), 1);
    }

    /// The reader that opens a replica goes away. The next reader opens it, and no permit is lost.
    #[tokio::test]
    async fn an_open_dropped_at_any_await_leaves_the_database_to_the_next_reader() {
        let id = Uuid::from_u128(8);
        let awaits = rtdb_effects::cancel::at_every_await(
            async || {
                let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
                cell.create(id).await;
                (cell, Followers::new(1))
            },
            async |(cell, followers)| followers.follow(DatabaseId::from(id), || async {
                tokio::task::yield_now().await;
                DatabaseHandle::follow(Arc::new(cell.reader(id).await), claims::kept()).await
            }).await.map(drop),
            async |(cell, followers), _| {
                assert_eq!(followers.permits.available_permits(), 1);
                followers.follow(DatabaseId::from(id), || async {
                    DatabaseHandle::follow(Arc::new(cell.reader(id).await), claims::kept()).await
                }).await.unwrap();
            },
        ).await;
        assert!(awaits >= 1);
    }
}
