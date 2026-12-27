//! One journal reader per node feeds held route reads through a bounded in-memory view.

use std::{collections::BTreeMap, sync::{Arc, Mutex, MutexGuard, PoisonError}, time::Duration};

use futures::{StreamExt, stream};
use logkeeper_effects::{Monotonic, Tick};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, Result};
use tokio::sync::{Notify, Semaphore, watch};
use tokio_util::sync::CancellationToken;

use rtdb_cell_registers::records::{ControlRecords, RouteChanges, RoutePosition};
use super::head_access_step::{self, HeldRefusal};

const PAGE_LIMIT: usize = 1024;
const MAX_WAITERS: usize = 256;
const POOL_READS: usize = 32;
const REFRESH_INTERVAL: Duration = Duration::from_millis(200);
type Page = Option<(RoutePosition, RouteChanges)>;
struct PoolInterest {
    positions: BTreeMap<RoutePosition, usize>,
    page: watch::Sender<Page>,
}

/// Monitor shared by the follower and a node's held route reads.
pub(super) struct RouteView {
    interest: Mutex<BTreeMap<Pool, PoolInterest>>,
    wake: Notify,
    slots: Semaphore,
}

impl Default for RouteView {
    fn default() -> Self {
        Self { interest: Mutex::default(), wake: Notify::new(), slots: Semaphore::new(MAX_WAITERS) }
    }
}

struct Interest<'a> {
    view: &'a RouteView,
    pool: &'a Pool,
    after: RoutePosition,
}

impl Drop for Interest<'_> {
    fn drop(&mut self) {
        let mut interest = self.view.interests();
        let Some(pool) = interest.get_mut(self.pool) else { return };
        if let Some(count) = pool.positions.get_mut(&self.after) {
            match head_access_step::remaining_interest(*count) {
                Some(left) => *count = left,
                None => { pool.positions.remove(&self.after); }
            }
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
    /// An interest only says which positions to read, so the lock goes on after a panic under it.
    fn interests(&self) -> MutexGuard<'_, BTreeMap<Pool, PoolInterest>> {
        self.interest.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn reads(&self) -> Vec<PoolRead> {
        self.interests().iter().filter_map(|(pool, interest)| Some(PoolRead {
            pool: pool.clone(),
            after: *interest.positions.first_key_value()?.0,
            page: interest.page.clone(),
        })).collect()
    }

    fn subscribe(&self, pool: &Pool, after: RoutePosition) -> Option<watch::Receiver<Page>> {
        let mut interest = self.interests();
        let pool = interest.entry(pool.clone()).or_insert_with(|| PoolInterest {
            positions: BTreeMap::new(), page: watch::channel(None).0,
        });
        let count = pool.positions.entry(after).or_default();
        *count = head_access_step::joined(*count, MAX_WAITERS)?;
        Some(pool.page.subscribe())
    }

    pub(super) async fn hold(
        &self, pool: &Pool, after: RoutePosition, limit: usize, clock: &dyn Monotonic, deadline: Tick,
    ) -> Result<RouteChanges> {
        let full = || Anomaly::from_code(rtdb_cell_registers::errors::ROUTE, "Too many held route reads on this node");
        let _slot = self.slots.try_acquire().map_err(|_| full())?;
        let mut page = self.subscribe(pool, after).ok_or_else(full)?;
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
                biased;
                _ = &mut timeout => return Ok(RouteChanges::Page(Vec::new())),
                _ = page.changed() => {}
            }
        }
    }
}

fn answer(start: RoutePosition, changes: &RouteChanges, after: RoutePosition, limit: usize) -> Option<RouteChanges> {
    let refusal = match changes {
        RouteChanges::Page(entries) => {
            let offset = head_access_step::held_offset(start.0, after.0, entries.len())?;
            let count = head_access_step::page_part(offset, entries.len(), limit);
            return Some(RouteChanges::Page(entries.iter().skip(offset).take(count).cloned().collect()));
        }
        RouteChanges::Expired { floor } => HeldRefusal::Expired(floor.0),
        RouteChanges::Ahead { .. } => HeldRefusal::Ahead,
    };
    head_access_step::held_refusal(start.0, after.0, refusal).then(|| changes.clone())
}

/// Active journal reader supervised by the node. It reads only partitions with held interest.
pub struct RouteViewFollower {
    pub(super) records: ControlRecords,
    pub(super) cell: Cell,
    pub(super) view: Arc<RouteView>,
}

impl RouteViewFollower {

    pub async fn run(self, clock: Arc<dyn Monotonic>, cancelled: CancellationToken) {
        self.follow_routes(clock.as_ref(), &cancelled).await;
    }


    async fn follow_routes(&self, clock: &dyn Monotonic, cancelled: &CancellationToken) {
        loop {
            let reads = self.view.reads();
            if !head_access_step::has_reads(reads.len()) {
                tokio::select! {
                    biased;
                    _ = cancelled.cancelled() => return,
                    _ = self.view.wake.notified() => {}
                }
                continue;
            }

            let follower = self;
            let mut refreshing = stream::iter(reads).map(|read| async move {
                let changes = tokio::select! {
                    biased;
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
                    biased;
                    _ = cancelled.cancelled() => return,
                    completed = refreshing.next() => if completed.is_none() { break; }
                }
            }
            tokio::select! {
                biased;
                _ = cancelled.cancelled() => return,
                _ = clock.sleep(REFRESH_INTERVAL) => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::{pin_mut, poll};

    use super::*;

    #[test]
    fn held_page_allowance_cannot_wrap_past_the_end() {
        assert_eq!(head_access_step::page_part(3, 8, 0), 0);
        assert_eq!(head_access_step::page_part(3, 8, 2), 2);
        assert_eq!(head_access_step::page_part(3, 8, usize::MAX), 5);
        assert_eq!(head_access_step::page_part(usize::MAX, usize::MAX, 1), 0);
    }

    #[test]
    fn a_shared_page_only_answers_a_cursor_whose_next_entry_it_holds() {
        assert_eq!(head_access_step::held_offset(5, 4, 3), None);
        assert_eq!(head_access_step::held_offset(5, 5, 3), Some(0));
        assert_eq!(head_access_step::held_offset(5, 7, 3), Some(2));
        assert_eq!(head_access_step::held_offset(5, 8, 3), None);
        assert_eq!(head_access_step::held_offset(u64::MAX - 1, u64::MAX, 1), None);
        let start = RoutePosition(5);
        let ahead = RouteChanges::Ahead { tip: RoutePosition(3) };
        assert_eq!(answer(start, &ahead, RoutePosition(6), 1), None);
        assert_eq!(answer(start, &ahead, start, 1), Some(ahead));
        let expired = RouteChanges::Expired { floor: RoutePosition(8) };
        assert_eq!(answer(start, &expired, RoutePosition(7), 1), None);
        assert_eq!(answer(start, &expired, RoutePosition(u64::MAX), 1), None);
        assert_eq!(answer(start, &expired, RoutePosition(6), 1), Some(expired));
    }

    #[test]
    fn the_last_slot_registers_once_and_leaving_restores_the_count() {
        let last = head_access_step::joined(MAX_WAITERS - 1, MAX_WAITERS).unwrap();
        assert_eq!(last, MAX_WAITERS);
        assert_eq!(head_access_step::joined(last, MAX_WAITERS), None);
        assert_eq!(head_access_step::remaining_interest(last), Some(MAX_WAITERS - 1));
        assert_eq!(head_access_step::joined(usize::MAX, usize::MAX), None);
        assert!(!head_access_step::has_reads(0));
        assert!(head_access_step::has_reads(1));
    }

    #[test]
    fn releasing_one_waiter_keeps_the_earliest_shared_cursor_until_the_last_leaves() {
        let view = RouteView::default();
        let pool = Pool::new("one");
        let register = |after| {
            let _page = view.subscribe(&pool, after).unwrap();
            Interest { view: &view, pool: &pool, after }
        };
        let first = register(RoutePosition(2));
        let second = register(RoutePosition(2));
        let later = register(RoutePosition(4));
        drop(first);
        assert_eq!(view.reads()[0].after, RoutePosition(2));
        drop(second);
        assert_eq!(view.reads()[0].after, RoutePosition(4));
        drop(later);
        assert!(view.reads().is_empty());
    }

    #[tokio::test]
    async fn held_routes_park_and_share_a_page_only_from_their_pool() {
        let view = RouteView::default();
        let clock = rtdb_effects::system::monotonic();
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

    #[tokio::test(start_paused = true)]
    async fn route_deadline_wins_a_simultaneous_page_notification() {
        let view = RouteView::default();
        let clock = rtdb_effects::system::monotonic();
        let pool = Pool::new("one");
        let delay = Duration::from_secs(1);
        let after = RoutePosition(2);
        let held = view.hold(&pool, after, 1, &clock, clock.now() + delay);
        pin_mut!(held);
        assert!(poll!(&mut held).is_pending());
        tokio::time::advance(delay).await;
        view.reads()[0].page.send_replace(Some((after, RouteChanges::Expired { floor: RoutePosition(4) })));
        assert_eq!(held.await.unwrap(), RouteChanges::Page(Vec::new()));
    }

    #[tokio::test]
    async fn a_held_route_at_its_deadline_releases_its_interest() {
        let view = RouteView::default();
        let clock = rtdb_effects::system::monotonic();
        let pool = Pool::new("one");
        let page = view.hold(&pool, RoutePosition::ORIGIN, 1, &clock, clock.now()).await.unwrap();
        assert_eq!(page, RouteChanges::Page(Vec::new()));
        assert!(view.reads().is_empty());
        assert_eq!(view.slots.available_permits(), MAX_WAITERS);
    }
}
