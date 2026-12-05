use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound::{Included, Unbounded},
    sync::Arc,
    time::Duration,
};

use futures::{StreamExt, stream};
use rtdb_budget::runtime::HostClock;
use rtdb_identity::Clock as _;
use rtdb_store::{Tag, directory::Millis};
use rtdb_value::error::Result;
use tokio::{
    sync::{Semaphore, broadcast},
    task::JoinSet,
    time::{Instant, MissedTickBehavior},
};
use tokio_util::sync::CancellationToken;

use crate::{
    lifecycle::DueTimers,
    membership::Membership,
    peer::{Answer, Dialer, Request},
    registers::{due::{DueShard, DueWork, ShardMap}, ring_position},
};

type ShardIndex = BTreeMap<String, Vec<(DueShard, bool, Option<u64>)>>;

impl DueTimers {
    pub(crate) async fn run(
        &self, every: Duration, clock: &'static dyn HostClock, membership: &Arc<Membership>,
        dialer: &Dialer, cancellation: CancellationToken,
    ) {
        cancellation.run_until_cancelled(async {
            tokio::join!(self.own_shards(every, clock, membership), self.relay_notices(clock, membership, dialer));
        }).await;
    }

    async fn relay_notices(&self, clock: &dyn HostClock, membership: &Membership, dialer: &Dialer) {
        let notices = self.registers.timer_notices();
        let Some(mut outbound) = notices.outbound() else { return; };
        let messages = stream::poll_fn(|cx| outbound.poll_recv(cx));
        messages.for_each_concurrent(16, |(work, armed)| async move {
            if work.marker.pool != self.pool { return; }
            let Some(view) = membership.pool(&self.pool) else { return; };
            let Some(owner) = view.background_owner(&work.shard().rank_key(&self.pool), clock.unix_millis()) else { return; };
            let key = work.key();
            if owner.key.node == self.me.node {
                let _ = self.registers.receive_timer_notice(&self.pool, &key, armed);
                return;
            }
            let request = Request::TimerChanged { key, armed };
            let result = tokio::time::timeout(Duration::from_secs(2), dialer.request(&owner.record.addr, &request)).await;
            if !matches!(result, Ok(Ok((Answer::Done, _, peer))) if peer.node.to_string() == owner.key.node.as_str()
                && peer.scope.pool() == self.pool.as_str())
            {
                tracing::debug!(shard = work.shard().as_str(), "Timer notice left for repair");
            }
        }).await;
    }

    pub(crate) async fn own_shards(&self, every: Duration, clock: &'static dyn HostClock, membership: &Arc<Membership>) {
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
            let now = clock.unix_millis();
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
                    (route, tasks.spawn(async move {
                        runner.run_shard(shard, route.0, every, clock, &membership, subscription, &fires).await;
                    }))
                });
            }
        }
    }

    async fn run_shard(
        &self, shard: DueShard, mut split: bool, every: Duration, clock: &dyn HostClock, membership: &Membership,
        mut notices: broadcast::Receiver<(DueWork, bool)>, fires: &Semaphore,
    ) {
        let timers = self.registers.timers();
        let mut deadlines = BTreeSet::new();
        let mut repair = tokio::time::interval(every);
        repair.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut rebuild = true;
        let rank_key = shard.rank_key(&self.pool);
        let batch = self.batch.max(1);
        loop {
            if rebuild {
                match timers.rebuild(&self.pool, &shard).await {
                    Ok(work) => deadlines = work.into_iter().collect(),
                    Err(error) => tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not rebuild timer deadlines"),
                }
                if split && deadlines.is_empty()
                    && let Err(error) = timers.merge_if_empty(&self.pool, &shard).await
                {
                    tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not merge timer shards");
                }
                rebuild = false;
                repair.reset();
            }
            let next = deadlines.first().map(|work| work.marker.at);
            tokio::select! {
                () = wait_for_deadline(next, clock) => {
                    let now = clock.unix_millis();
                    if !membership.pool(&self.pool).is_some_and(|view| view.ranks_first(&self.me.node, &rank_key, now)) {
                        return;
                    }
                    let mut ready = Vec::new();
                    while ready.len() <= batch && deadlines.first().is_some_and(|work| work.marker.at <= now) {
                        ready.extend(deadlines.pop_first());
                    }
                    if ready.len() > batch {
                        deadlines.extend(ready.pop());
                        if !split {
                            split = timers.split(&self.pool, &shard).await.unwrap_or_else(|error| {
                                tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not split timer shard");
                                false
                            });
                        }
                    }
                    let Ok(_permit) = fires.acquire().await else { return; };
                    self.fire_batch(ready, split, now).await;
                    if let Err(error) = timers.refresh_summary(&self.pool, &shard, None).await {
                        tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not refresh timer summary");
                    }
                }
                event = notices.recv() => match event {
                    Ok((work, true)) => { deadlines.insert(work); }
                    Ok((work, false)) => { deadlines.remove(&work); }
                    Err(broadcast::error::RecvError::Lagged(_)) => rebuild = true,
                    Err(broadcast::error::RecvError::Closed) => return,
                },
                _ = repair.tick() => rebuild = true,
            }
        }
    }

}

async fn wait_for_deadline(next: Option<Millis>, clock: &dyn HostClock) {
    match next {
        Some(at) => {
            let remaining = at.saturating_sub(clock.unix_millis()).max(0) as u64;
            let now = Instant::from_std(clock.runtime_now());
            let wait = now.checked_add(Duration::from_millis(remaining));
            match wait {
                Some(wait) => tokio::time::sleep_until(wait).await,
                None => std::future::pending().await,
            }
        }
        None => std::future::pending().await,
    }
}
