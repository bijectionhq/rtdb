//! One journal reader per node feeds held route reads through a bounded in-memory view.

use std::{collections::BTreeMap, sync::{Arc, Mutex}, time::Duration};

use futures::{StreamExt, stream};
use rtdb_effects::{Monotonic, Tick};
use rtdb_store::register::{Cell, Db, NodeId, Pool};
use rtdb_value::{error::{Anomaly, Result}, id::Place};
use tokio::sync::{Notify, Semaphore, watch};
use tokio_util::sync::CancellationToken;

use crate::{membership::Membership, records::{ControlRecords, RouteChanges, RoutePosition, Routes, SeatHint}};

const PAGE_LIMIT: usize = 1024;
const MAX_WAITERS: usize = 256;
const POOL_READS: usize = 32;
const REFRESH_INTERVAL: Duration = Duration::from_millis(200);
const SEAT_REFRESH_INTERVAL: Duration = Duration::from_secs(2);
type Page = Option<(RoutePosition, RouteChanges)>;
type PoolSeats = BTreeMap<Db, Vec<SeatHint>>;
pub(crate) type SeatSnapshot = Arc<BTreeMap<Pool, PoolSeats>>;

/// Private portion of the node's route monitor, shared by seat discovery and routing.
#[derive(Clone)]
pub struct SeatView {
    state: Arc<watch::Sender<SeatSnapshot>>,
}

impl Default for SeatView {
    fn default() -> Self { Self { state: Arc::new(watch::channel(Arc::default()).0) } }
}

impl SeatView {
    pub(crate) fn subscribe(&self) -> watch::Receiver<SeatSnapshot> { self.state.subscribe() }

    /// Suggests a remote destination for an anchor. Overlapping intents can arise before a topology change commits.
    pub(crate) fn hint_for(&self, pool: &Pool, database: Db, place: Place) -> Option<SeatHint> {
        self.state.borrow().get(pool)?.get(&database)?.iter()
            .filter(|hint| hint.covers(place))
            .max_by_key(|hint| (hint.seat_epoch, hint.shard))
            .cloned()
    }

    pub(crate) fn install(&self, pool: Pool, hints: Vec<SeatHint>) {
        let mut seats = PoolSeats::new();
        for hint in hints {
            seats.entry(hint.database).or_default().push(hint);
        }
        for hints in seats.values_mut() {
            hints.sort_unstable_by_key(|hint| (hint.shard, hint.seat_epoch));
            hints.dedup();
        }
        self.state.send_if_modified(|current| {
            if current.get(&pool) == Some(&seats) { return false; }
            Arc::make_mut(current).insert(pool, seats);
            true
        });
    }

    fn retain_pools(&self, pools: &[Pool]) {
        self.state.send_if_modified(|current| {
            if current.keys().all(|pool| pools.binary_search(pool).is_ok()) { return false; }
            Arc::make_mut(current).retain(|pool, _| pools.binary_search(pool).is_ok());
            true
        });
    }
}

enum SeatScope {
    Node { pool: Pool, node: NodeId },
    Ingress(Arc<Membership>),
}

/// Supplies private journal pages to the shared route monitor of a node or trusted ingress.
pub struct SeatViewFollower {
    routes: Routes,
    view: SeatView,
    scope: SeatScope,
}

impl SeatViewFollower {
    pub fn ingress(routes: Routes, view: SeatView, membership: Arc<Membership>) -> Self {
        Self { routes, view, scope: SeatScope::Ingress(membership) }
    }

    pub async fn run(self, clock: &dyn Monotonic, cancelled: &CancellationToken) {
        loop {
            tokio::select! {
                _ = cancelled.cancelled() => return,
                () = self.refresh() => {}
            }
            tokio::select! {
                _ = cancelled.cancelled() => return,
                _ = clock.sleep(SEAT_REFRESH_INTERVAL) => {}
            }
        }
    }

    async fn refresh(&self) {
        match &self.scope {
            SeatScope::Node { pool, node } => {
                let hints = self.routes.seat_hints_for_node(node, std::slice::from_ref(pool)).await
                    .map(|hints| hints.into_iter().map(|(_, hint)| hint).collect());
                self.install(pool, hints);
            }
            SeatScope::Ingress(membership) => {
                let pools = membership.pool_ids();
                self.view.retain_pools(&pools);
                stream::iter(&pools).for_each_concurrent(POOL_READS, |pool| async move {
                    self.install(pool, self.routes.seat_hints_in_pool(pool).await);
                }).await;
            }
        }
    }

    fn install(&self, pool: &Pool, hints: Result<Vec<SeatHint>>) {
        match hints {
            Ok(hints) => self.view.install(pool.clone(), hints),
            Err(error) => tracing::warn!(%pool, code = %error.code.name, "Could not refresh the shard seat view"),
        }
    }
}

struct PoolInterest {
    positions: BTreeMap<RoutePosition, usize>,
    page: watch::Sender<Page>,
}

/// Monitor shared by the follower and a node's held route reads.
pub(super) struct RouteView {
    interest: Mutex<BTreeMap<Pool, PoolInterest>>,
    wake: Notify,
    slots: Semaphore,
    pub(super) seats: SeatView,
}

impl Default for RouteView {
    fn default() -> Self {
        Self { interest: Mutex::default(), wake: Notify::new(), slots: Semaphore::new(MAX_WAITERS), seats: SeatView::default() }
    }
}

struct Interest<'a> {
    view: &'a RouteView,
    pool: &'a Pool,
    after: RoutePosition,
}

impl Drop for Interest<'_> {
    fn drop(&mut self) {
        let mut interest = self.view.interest.lock().expect("route interests");
        let pool = interest.get_mut(self.pool).expect("held pool interest");
        let count = pool.positions.get_mut(&self.after).expect("held route interest");
        *count -= 1;
        if *count == 0 {
            pool.positions.remove(&self.after);
        }
        if pool.positions.is_empty() {
            interest.remove(self.pool);
        }
    }
}

struct PoolRead {
    pool: Pool,
    after: RoutePosition,
    page: watch::Sender<Page>,
}

impl RouteView {
    fn reads(&self) -> Vec<PoolRead> {
        self.interest.lock().expect("route interests").iter().map(|(pool, interest)| PoolRead {
            pool: pool.clone(),
            after: *interest.positions.first_key_value().expect("pool interest is nonempty").0,
            page: interest.page.clone(),
        }).collect()
    }

    fn subscribe(&self, pool: &Pool, after: RoutePosition) -> watch::Receiver<Page> {
        let mut interest = self.interest.lock().expect("route interests");
        let pool = interest.entry(pool.clone()).or_insert_with(|| PoolInterest {
            positions: BTreeMap::new(), page: watch::channel(None).0,
        });
        *pool.positions.entry(after).or_default() += 1;
        pool.page.subscribe()
    }

    pub(super) async fn hold(
        &self, pool: &Pool, after: RoutePosition, limit: usize, clock: &dyn Monotonic, deadline: Tick,
    ) -> Result<RouteChanges> {
        let _slot = self.slots.try_acquire().map_err(|_| {
            Anomaly::from_code(crate::errors::ROUTE, "Too many held route reads on this node")
        })?;
        let mut page = self.subscribe(pool, after);
        let _interest = Interest { view: self, pool, after };
        self.wake.notify_one();
        let mut timeout = clock.sleep_until(deadline);
        loop {
            if let Some((start, changes)) = &*page.borrow_and_update()
                && let Some(answer) = answer(*start, changes, after, limit)
            {
                return Ok(answer);
            }
            tokio::select! {
                _ = &mut timeout => return Ok(RouteChanges::Page(Vec::new())),
                _ = page.changed() => {}
            }
        }
    }
}

fn answer(start: RoutePosition, changes: &RouteChanges, after: RoutePosition, limit: usize) -> Option<RouteChanges> {
    match changes {
        RouteChanges::Page(entries) => {
            let offset = usize::try_from(after.0.checked_sub(start.0)?).ok()?;
            let rest = entries.get(offset..)?;
            (!rest.is_empty()).then(|| RouteChanges::Page(rest.iter().take(limit).cloned().collect()))
        }
        RouteChanges::Expired { floor } if after.next() < *floor => Some(RouteChanges::Expired { floor: *floor }),
        RouteChanges::Ahead { tip } if after == start => Some(RouteChanges::Ahead { tip: *tip }),
        _ => None,
    }
}

/// Active journal reader supervised by the node. It reads only partitions with held interest.
pub struct RouteViewFollower {
    pub(super) records: ControlRecords,
    pub(super) cell: Cell,
    pub(super) view: Arc<RouteView>,
    pub(super) seated_node: Option<(Pool, NodeId)>,
}

impl RouteViewFollower {
    /// Also follow the private reasons this node may need a shard writer in its own pool.
    pub fn for_seated_node(mut self, pool: Pool, node: NodeId) -> Self {
        self.seated_node = Some((pool, node));
        self
    }

    pub async fn run(self, clock: Arc<dyn Monotonic>, cancelled: CancellationToken) {
        tokio::join!(self.follow_routes(clock.as_ref(), &cancelled), self.follow_seats(clock.as_ref(), &cancelled));
    }

    async fn follow_seats(&self, clock: &dyn Monotonic, cancelled: &CancellationToken) {
        let Some((pool, node)) = &self.seated_node else { return; };
        SeatViewFollower { routes: self.records.seat_routes(), view: self.view.seats.clone(),
            scope: SeatScope::Node { pool: pool.clone(), node: node.clone() } }.run(clock, cancelled).await;
    }

    async fn follow_routes(&self, clock: &dyn Monotonic, cancelled: &CancellationToken) {
        loop {
            let reads = self.view.reads();
            if reads.is_empty() {
                tokio::select! {
                    _ = cancelled.cancelled() => return,
                    _ = self.view.wake.notified() => {}
                }
                continue;
            }

            let follower = self;
            let mut refreshing = stream::iter(reads).map(|read| async move {
                let changes = tokio::select! {
                    _ = clock.sleep(REFRESH_INTERVAL) => return,
                    changes = follower.records.route_changes(&follower.cell, &read.pool, read.after, PAGE_LIMIT) => changes,
                };
                match changes {
                    Ok(changes) => { read.page.send_replace(Some((read.after, changes))); }
                    Err(error) => tracing::warn!(pool = %read.pool, code = %error.code.name, "Could not refresh the held route view"),
                }
            }).buffer_unordered(POOL_READS);
            loop {
                tokio::select! {
                    _ = cancelled.cancelled() => return,
                    completed = refreshing.next() => if completed.is_none() { break; }
                }
            }
            tokio::select! {
                _ = cancelled.cancelled() => return,
                _ = clock.sleep(REFRESH_INTERVAL) => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::{pin_mut, poll};
    use rtdb_effects::system::SystemEffects;

    use super::*;

    #[test]
    fn a_seat_view_wakes_on_new_hints_and_replays_its_current_level_to_late_subscribers() {
        let view = SeatView::default();
        let mut waiter = view.subscribe();
        let pool = Pool::new("one");
        let hint = SeatHint {
            database: Db(uuid::Uuid::from_u128(1)), shard: rtdb_format::log_record::shard::ShardId(1),
            places: vec![rtdb_fold_persisted::history::PlacedRange::Prefixes { start: 10, end: None }],
            node: NodeId::new("node-a"), seat_epoch: 2,
        };
        view.install(pool.clone(), vec![hint.clone()]);
        assert!(waiter.has_changed().unwrap());
        assert_eq!(waiter.borrow_and_update()[&pool][&hint.database], [hint.clone()]);
        assert_eq!(view.subscribe().borrow()[&pool][&hint.database], [hint.clone()]);
        view.install(pool, vec![hint]);
        assert!(!waiter.has_changed().unwrap());
    }

    #[tokio::test]
    async fn held_routes_park_and_share_a_page_only_from_their_pool() {
        let view = RouteView::default();
        let clock = SystemEffects::new();
        let after = RoutePosition(2);
        let pool = Pool::new("one");
        let other_pool = Pool::new("two");
        let deadline = clock.now() + Duration::from_secs(30);
        let first = view.hold(&pool, after, 1, &clock, deadline);
        let second = view.hold(&pool, after, 1, &clock, deadline);
        let other = view.hold(&other_pool, after, 1, &clock, deadline);
        pin_mut!(first, second, other);
        assert!(poll!(&mut first).is_pending());
        assert!(poll!(&mut second).is_pending());
        assert!(poll!(&mut other).is_pending());
        let readers = view.reads();
        assert_eq!(readers.len(), 2);
        let reader = readers.iter().find(|read| read.pool == pool).unwrap();
        let page = RouteChanges::Expired { floor: RoutePosition(4) };
        reader.page.send_replace(Some((after, page.clone())));
        assert_eq!(first.await.unwrap(), page);
        assert_eq!(second.await.unwrap(), page);
        assert!(poll!(&mut other).is_pending());
        assert_eq!(view.reads().len(), 1);
    }

    #[tokio::test]
    async fn a_held_route_at_its_deadline_releases_its_interest() {
        let view = RouteView::default();
        let clock = SystemEffects::new();
        let pool = Pool::new("one");
        let page = view.hold(&pool, RoutePosition::ORIGIN, 1, &clock, clock.now()).await.unwrap();
        assert_eq!(page, RouteChanges::Page(Vec::new()));
        assert!(view.reads().is_empty());
        assert_eq!(view.slots.available_permits(), MAX_WAITERS);
    }
}
