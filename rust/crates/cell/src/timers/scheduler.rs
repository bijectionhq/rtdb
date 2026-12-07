use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound::{Excluded, Included, Unbounded},
    sync::Arc,
    time::Duration,
};

use futures::{StreamExt, stream};
use rtdb_effects::{Monotonic, WallClock};
use rtdb_store::{Tag, directory::Millis};
use rtdb_value::error::Result;
use tokio::{
    sync::{Semaphore, broadcast},
    task::JoinSet,
    time::MissedTickBehavior,
};
use tokio_util::sync::CancellationToken;

use crate::{
    lifecycle::DueTimers,
    membership::Membership,
    peer::{Answer, Dialer, Request},
    registers::{due::{DueRepairPage, DueShard, DueWork, REPAIR_PAGE, ShardMap}, ring_position},
};

type ShardIndex = BTreeMap<String, Vec<(DueShard, bool, Option<u64>)>>;

impl DueTimers {
    pub(crate) async fn run(
        &self, every: Duration, monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>, membership: &Arc<Membership>,
        dialer: &Dialer, cancellation: CancellationToken,
    ) {
        cancellation.run_until_cancelled(async {
            tokio::join!(
                self.own_shards(every, monotonic, Arc::clone(&wall), membership),
                self.relay_notices(wall.as_ref(), membership, dialer),
            );
        }).await;
    }

    async fn relay_notices(&self, wall: &dyn WallClock, membership: &Membership, dialer: &Dialer) {
        let notices = self.registers.timer_notices();
        let Some(mut outbound) = notices.outbound() else { return; };
        let messages = stream::poll_fn(|cx| outbound.poll_recv(cx));
        messages.for_each_concurrent(16, |(work, armed)| async move {
            if work.marker.pool != self.pool { return; }
            let Some(view) = membership.pool(&self.pool) else { return; };
            let Some(owner) = view.background_owner(&work.shard().rank_key(&self.pool), crate::wall_millis(wall)) else { return; };
            let key = work.key();
            if owner.key.node == self.me.node {
                let _ = self.registers.receive_timer_notice(&self.pool, &key, armed);
                return;
            }
            let request = Request::TimerChanged { key, armed };
            let result = tokio::time::timeout(Duration::from_secs(2), dialer.request(owner.record.addr(), &request)).await;
            if !matches!(result, Ok(Ok((Answer::Done, _, peer))) if peer.node.to_string() == owner.key.node.as_str()
                && peer.scope.pool() == self.pool.as_str())
            {
                tracing::debug!(shard = work.shard().as_str(), "Timer notice left for repair");
            }
        }).await;
    }

    pub(crate) async fn own_shards(&self, every: Duration, monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>, membership: &Arc<Membership>) {
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut tasks = JoinSet::new();
        let mut owned = BTreeMap::new();
        let mut topology = None::<(Option<Tag>, ShardIndex)>;
        let notices = self.registers.timer_notices();
        let fires = Arc::new(Semaphore::new(self.batch.max(1).div_ceil(4)));
        loop {
            tokio::select! {
                _ = tick.tick() => {}
                _ = notices.topology().notified() => {}
                _ = tasks.join_next(), if !tasks.is_empty() => {}
            }
            let now = crate::wall_millis(wall.as_ref());
            let timers = self.registers.timers();
            let map = match timers.shard_map(&self.pool).await {
                Ok(map) => map,
                Err(error) => {
                    tracing::warn!(code = %error.code, "Could not read the timer topology");
                    continue;
                }
            };
            let tag = map.as_ref().map(|map| &map.tag);
            let (_, index) = topology.take().filter(|(known, _)| known.as_ref() == tag).unwrap_or_else(|| {
                let mut index = ShardIndex::new();
                let empty = ShardMap::default();
                let map = map.as_ref().map_or(&empty, |map| &map.value);
                for (shard, split) in map.shards() {
                    let generation = map.generation(&shard);
                    index.entry(ring_position(&shard.rank_key(&self.pool))).or_default().push((shard, split, generation));
                }
                (tag.cloned(), index)
            });
            let mut next = BTreeMap::new();
            if let Some(view) = membership.pool(&self.pool)
                && let Some((from, to)) = view.background_candidate_interval(&self.me.node, now)
            {
                let range = |from, to| index.range::<str, _>((from, to)).flat_map(|(_, shards)| shards);
                let mut candidates = Vec::new();
                match from.cmp(to) {
                    std::cmp::Ordering::Less => candidates.extend(range(Included(from), Included(to))),
                    std::cmp::Ordering::Greater => {
                        candidates.extend(range(Included(from), Unbounded));
                        candidates.extend(range(Unbounded, Included(to)));
                    }
                    std::cmp::Ordering::Equal => candidates.extend(index.values().flatten()),
                }
                for (shard, split, generation) in candidates {
                    if view.ranks_first(&self.me.node, &shard.rank_key(&self.pool), now) {
                        next.insert(shard.clone(), (*split, *generation));
                    }
                }
            }
            topology = Some((tag.cloned(), index));
            owned.retain(|shard, (route, task): &mut ((bool, Option<u64>), tokio::task::AbortHandle)| {
                let keep = next.get(shard).is_some_and(|next| next.1 == route.1) && !task.is_finished();
                if !keep {
                    task.abort();
                    notices.unsubscribe(&self.pool, shard);
                }
                keep
            });
            for (shard, route) in next {
                owned.entry(shard.clone()).or_insert_with(|| {
                    let subscription = notices.subscribe(&self.pool, &shard);
                    let runner = self.clone();
                    let membership = Arc::clone(membership);
                    let fires = Arc::clone(&fires);
                    let monotonic = Arc::clone(&monotonic);
                    let wall = Arc::clone(&wall);
                    (route, tasks.spawn(async move {
                        runner.run_shard(shard, route.0, every, monotonic.as_ref(), wall.as_ref(), &membership, subscription, fires).await;
                    }))
                });
            }
        }
    }

    async fn run_shard(
        &self, shard: DueShard, mut split: bool, every: Duration, monotonic: &dyn Monotonic, wall: &dyn WallClock, membership: &Membership,
        mut notices: broadcast::Receiver<(DueWork, bool)>, fires: Arc<Semaphore>,
    ) {
        let timers = self.registers.timers();
        let mut deadlines = BTreeMap::new();
        match timers.rebuild(&self.pool, &shard).await {
            Ok(work) => deadlines.extend(work.into_iter().map(|work| (work.key(), work))),
            Err(error) => tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not rebuild timer deadlines"),
        }
        let mut tick = tokio::time::interval_at(monotonic.now().into_tokio() + every, every);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut repair = JoinSet::new();
        let mut repair_cursor = None;
        let mut changes = BTreeSet::new();
        let mut repair_invalidated = false;
        let mut firing = JoinSet::new();
        let mut in_flight = BTreeSet::new();
        let rank_key = shard.rank_key(&self.pool);
        let batch = self.batch.max(1);
        loop {
            let next = deadlines.first_key_value().map(|(_, work)| work.marker.at);
            tokio::select! {
                () = wait_for_deadline(next, monotonic, wall), if firing.is_empty() => {
                    let now = crate::wall_millis(wall);
                    if !membership.pool(&self.pool).is_some_and(|view| view.ranks_first(&self.me.node, &rank_key, now)) {
                        return;
                    }
                    let mut ready = Vec::new();
                    while ready.len() <= batch && deadlines.first_key_value().is_some_and(|(_, work)| work.marker.at <= now) {
                        ready.extend(deadlines.pop_first().map(|(_, work)| work));
                    }
                    if ready.is_empty() { continue; }
                    if ready.len() > batch {
                        if let Some(work) = ready.pop() {
                            deadlines.insert(work.key(), work);
                        }
                        if !split {
                            split = timers.split(&self.pool, &shard).await.unwrap_or_else(|error| {
                                tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not split timer shard");
                                false
                            });
                        }
                    }
                    in_flight.extend(ready.iter().map(DueWork::key));
                    let runner = self.clone();
                    let shard = shard.clone();
                    let fires = fires.clone();
                    firing.spawn(async move {
                        let Ok(_permit) = fires.acquire().await else { return; };
                        runner.fire_batch(ready, split, now).await;
                        if let Err(error) = runner.registers.timers().refresh_summary(&runner.pool, &shard, None).await {
                            tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not refresh timer summary");
                        }
                    });
                }
                event = notices.recv() => match event {
                    Ok((work, armed)) => {
                        let key = work.key();
                        if !repair.is_empty() && !repair_invalidated {
                            changes.insert(key.clone());
                            repair_invalidated = changes.len() > REPAIR_PAGE;
                        }
                        if !armed {
                            deadlines.remove(&key);
                        } else if !in_flight.contains(&key) {
                            deadlines.insert(key, work);
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        repair_invalidated = true;
                        repair_cursor = None;
                        tick.reset_immediately();
                    }
                    Err(broadcast::error::RecvError::Closed) => return,
                },
                _ = firing.join_next(), if !firing.is_empty() => {
                    // A repair read that overlapped the fire can still contain the settled invitation.
                    if !repair.is_empty() {
                        changes.append(&mut in_flight);
                        repair_invalidated |= changes.len() > REPAIR_PAGE;
                    }
                    in_flight.clear();
                }
                _ = tick.tick(), if repair.is_empty() => {
                    let (registers, pool, shard) = (self.registers.clone(), self.pool.clone(), shard.clone());
                    let cursor = repair_cursor.clone();
                    changes.clear();
                    repair_invalidated = false;
                    repair.spawn(async move {
                        let timers = registers.timers();
                        let page = timers.repair_page(&pool, &shard, cursor, next).await?;
                        if split && page.after.is_none() && page.work.is_empty() {
                            timers.merge_if_empty(&pool, &shard).await?;
                        }
                        Ok::<_, rtdb_value::error::Anomaly>(page)
                    });
                }
                result = repair.join_next(), if !repair.is_empty() => match result {
                    Some(Ok(Ok(page))) if !repair_invalidated => {
                        repair_cursor = page.through.clone();
                        apply_repair_page(&mut deadlines, page, &changes, &in_flight);
                    }
                    Some(Ok(Err(error))) => tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not repair timer deadlines"),
                    _ => {}
                },
            }
        }
    }
}

fn apply_repair_page(
    deadlines: &mut BTreeMap<String, DueWork>, page: DueRepairPage, changes: &BTreeSet<String>, in_flight: &BTreeSet<String>,
) {
    let durable: BTreeMap<_, _> = page.work.into_iter().map(|work| (work.key(), work)).collect();
    let from = page.after.as_deref().map_or(Unbounded, Excluded);
    let to = page.through.as_deref().map_or(Unbounded, Included);
    let stale: Vec<_> = deadlines.range::<str, _>((from, to))
        .take(REPAIR_PAGE)
        .filter(|(key, _)| !changes.contains(*key) && !durable.contains_key(*key))
        .map(|(key, _)| key.clone()).collect();
    for key in stale { deadlines.remove(&key); }
    deadlines.extend(durable.into_iter().filter(|(key, _)| !changes.contains(key) && !in_flight.contains(key)));
}

async fn wait_for_deadline(next: Option<Millis>, monotonic: &dyn Monotonic, wall: &dyn WallClock) {
    match next {
        Some(at) => {
            let remaining = at.saturating_sub(crate::wall_millis(wall)).max(0) as u64;
            let now = monotonic.now();
            let wait = now.checked_add(Duration::from_millis(remaining));
            match wait {
                Some(wait) => monotonic.sleep_until(wait).await,
                None => std::future::pending().await,
            }
        }
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registers::{Registers, due::{DueKind, DueMarker}};
    use rtdb_store::directory::{Db, Pool};
    use rtdb_testkit::memory_store::MemoryStore;

    #[tokio::test]
    async fn steady_timer_repair_is_paged_and_preserves_a_newer_cancel() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let timers = registers.timers();
        let pool = Pool::new("pool");
        let db = Db(uuid::Uuid::from_u128(1));
        let base = DueMarker::of_db(pool.clone(), 10, DueKind::Erasure, db);
        let shard = base.prefix();
        let markers: Vec<_> = (10..).map(|at| DueMarker { at, ..base.clone() })
            .filter(|marker| marker.prefix() == shard).take(REPAIR_PAGE + 1).collect();
        for marker in &markers {
            timers.arm(marker, "writer").await.unwrap();
        }
        let first = timers.repair_page(&pool, &shard, None, Some(10)).await.unwrap();
        assert_eq!(first.work.len(), REPAIR_PAGE);
        let second = timers.repair_page(&pool, &shard, first.through.clone(), Some(10)).await.unwrap();
        assert!(second.through.is_none());
        assert_eq!(second.work.len(), 1);
        assert_eq!(second.work[0].marker, markers[REPAIR_PAGE]);

        let cancelled = first.work[0].key();
        timers.clear(&base).await.unwrap();
        let mut deadlines = BTreeMap::new();
        apply_repair_page(&mut deadlines, first, &BTreeSet::from([cancelled.clone()]), &BTreeSet::new());
        assert!(!deadlines.contains_key(&cancelled));
        assert_eq!(deadlines.len(), REPAIR_PAGE - 1);
        apply_repair_page(&mut deadlines, second, &BTreeSet::new(), &BTreeSet::new());
        assert_eq!(deadlines.len(), REPAIR_PAGE);
    }
}
