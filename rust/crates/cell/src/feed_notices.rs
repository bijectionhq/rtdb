use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::Bound::{Excluded, Included, Unbounded},
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::{StreamExt, stream};
use logkeeper_contract::PoolId;
use rtdb_budget::{memory::MemoryBudget, runtime::HostClock};
use rtdb_identity::{Certified, Clock, NodeIdentity};
use rtdb_log::{
    feed_key::{FeedInterval, MAX_FEED_KEY},
    head_feed::{
        HeadFeed,
        notifier::{FeedNotifier, IntervalIndex, NoticeRelay},
    },
};
use rtdb_store::directory::{NodeId, Pool};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{Notify, mpsc},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

use crate::{
    membership::Membership,
    peer::{self, Answer, Dialer, Request, Transport},
    rank::Candidate,
};

mod broker;
mod route;

use broker::{Broker, MailboxEvent, PublishOutcome, RenewOutcome, SubscribeResult, UpdateOutcome};
use route::{MAX_SPLIT_DEPTH, RouteTree, rank_key};

const CONNECTION_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY: Duration = Duration::from_secs(1);
const HEARTBEAT: Duration = Duration::from_secs(5);
const BROKERS: usize = 2;
const BATCH: usize = 128;
const FILTER_RANGE_BATCH: usize = 64;
const FILTER_DB_BATCH: usize = 128;
const MAX_PENDING: usize = 256 * 64;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeedKeyNotice {
    key: Vec<u8>,
    database: [u8; 16],
    wake_ranges: bool,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseInterest {
    pub key: Vec<u8>,
    pub database: [u8; 16],
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum FeedFilterUpdate {
    AddRanges { ranges: Vec<FeedInterval> },
    RemoveRanges { ranges: Vec<FeedInterval> },
    AddDatabases { databases: Vec<DatabaseInterest> },
    RemoveDatabases { databases: Vec<DatabaseInterest> },
    Sync { generation: u64 },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum FeedNotice {
    Changes { keys: Vec<FeedKeyNotice> },
    Summary { keys: Vec<Vec<u8>> },
    Recheck,
    Heartbeat,
    Synced { generation: u64 },
    Split { split: Vec<u8> },
    Reset,
}

impl FeedNotice {
    pub(crate) fn valid_publication(&self, interval: &FeedInterval) -> bool {
        let in_interval = |key: &[u8]| key.len() <= MAX_FEED_KEY && interval.contains(key);
        match self {
            Self::Changes { keys } => !keys.is_empty() && keys.len() <= BATCH
                && keys.iter().all(|notice| in_interval(&notice.key)),
            Self::Summary { keys } => keys.len() <= BATCH && keys.iter().all(|key| in_interval(key)),
            Self::Recheck => true,
            Self::Heartbeat | Self::Synced { .. } | Self::Split { .. } | Self::Reset => false,
        }
    }

    fn valid_delivery(&self, interval: &FeedInterval) -> bool {
        match self {
            Self::Changes { .. } | Self::Summary { .. } | Self::Recheck => self.valid_publication(interval),
            Self::Heartbeat | Self::Synced { .. } | Self::Reset => true,
            Self::Split { split } => interval.split(split).is_some(),
        }
    }

    fn wake(&self, notifier: &FeedNotifier, pool: &PoolId, interval: &FeedInterval) {
        match self {
            Self::Changes { keys } => {
                for notice in keys {
                    let shard = notice.key.first().copied().unwrap_or_default();
                    notifier.wake_key(pool, shard, &notice.key, u128::from_be_bytes(notice.database), notice.wake_ranges);
                }
            }
            Self::Summary { keys } => {
                let shard = interval.root_byte().unwrap_or_default();
                notifier.wake_summary(pool, shard, keys.iter().map(Vec::as_slice));
            }
            Self::Recheck => notifier.wake_interval(pool, interval),
            Self::Heartbeat | Self::Synced { .. } | Self::Split { .. } | Self::Reset => {}
        }
    }
}

fn split_notice(notice: FeedNotice, mid: &[u8]) -> (Option<FeedNotice>, Option<FeedNotice>) {
    match notice {
        FeedNotice::Changes { keys } => {
            let (low, high): (Vec<_>, Vec<_>) = keys.into_iter().partition(|entry| entry.key.as_slice() < mid);
            (
                (!low.is_empty()).then_some(FeedNotice::Changes { keys: low }),
                (!high.is_empty()).then_some(FeedNotice::Changes { keys: high }),
            )
        }
        FeedNotice::Summary { keys } => {
            if keys.is_empty() {
                return (Some(FeedNotice::Summary { keys: Vec::new() }), Some(FeedNotice::Summary { keys: Vec::new() }));
            }
            let (low, high): (Vec<_>, Vec<_>) = keys.into_iter().partition(|key| key.as_slice() < mid);
            (
                (!low.is_empty()).then_some(FeedNotice::Summary { keys: low }),
                (!high.is_empty()).then_some(FeedNotice::Summary { keys: high }),
            )
        }
        FeedNotice::Recheck => (Some(FeedNotice::Recheck), Some(FeedNotice::Recheck)),
        FeedNotice::Heartbeat | FeedNotice::Synced { .. } | FeedNotice::Split { .. } | FeedNotice::Reset => (None, None),
    }
}

enum PendingShard {
    Changes { keys: BTreeMap<[u8; 16], FeedKeyNotice>, summary: Option<BTreeSet<Vec<u8>>> },
    Recheck,
}

impl Default for PendingShard {
    fn default() -> Self { Self::Changes { keys: BTreeMap::new(), summary: None } }
}

impl PendingShard {
    fn into_routed_notices(self, root: u8, routes: &RouteTree) -> Vec<(FeedInterval, FeedNotice)> {
        fn batches<T>(items: impl IntoIterator<Item = T>) -> impl Iterator<Item = Vec<T>> {
            let mut items = items.into_iter();
            std::iter::from_fn(move || {
                let batch: Vec<_> = items.by_ref().take(BATCH).collect();
                (!batch.is_empty()).then_some(batch)
            })
        }

        match self {
            Self::Changes { keys, summary } => {
                let mut notices = Vec::new();
                let mut by_leaf = BTreeMap::<FeedInterval, Vec<FeedKeyNotice>>::new();
                for entry in keys.into_values() {
                    let (leaf, _) = routes.leaf_for_key(&entry.key);
                    by_leaf.entry(leaf).or_default().push(entry);
                }
                for (leaf, leaf_keys) in by_leaf {
                    for chunk in batches(leaf_keys) {
                        notices.push((leaf.clone(), FeedNotice::Changes { keys: chunk }));
                    }
                }
                if let Some(summary_keys) = summary {
                    if summary_keys.is_empty() {
                        for (leaf, _) in routes.leaves_for_interval(&FeedInterval::root(root)) {
                            notices.push((leaf, FeedNotice::Summary { keys: Vec::new() }));
                        }
                    } else {
                        let mut summary_by_leaf = BTreeMap::<FeedInterval, Vec<Vec<u8>>>::new();
                        for key in summary_keys {
                            let (leaf, _) = routes.leaf_for_key(&key);
                            summary_by_leaf.entry(leaf).or_default().push(key);
                        }
                        for (leaf, leaf_keys) in summary_by_leaf {
                            for chunk in batches(leaf_keys) {
                                notices.push((leaf.clone(), FeedNotice::Summary { keys: chunk }));
                            }
                        }
                    }
                }
                notices
            }
            Self::Recheck => routes.leaves_for_interval(&FeedInterval::root(root))
                .into_iter()
                .map(|(leaf, _)| (leaf, FeedNotice::Recheck))
                .collect(),
        }
    }
}

enum InterestDelta {
    AddRange(FeedInterval),
    RemoveRange(FeedInterval),
    AddDatabase(DatabaseInterest),
    RemoveDatabase(DatabaseInterest),
}

enum RouteEvent {
    Split { interval: FeedInterval, mid: Vec<u8> },
    Reset { interval: FeedInterval },
}

struct Pending {
    pool: PoolId,
    interest_tx: mpsc::UnboundedSender<InterestDelta>,
    interest_rx: Mutex<Option<mpsc::UnboundedReceiver<InterestDelta>>>,
    outbound: Mutex<BTreeMap<u8, PendingShard>>,
    ready: Notify,
}

impl Pending {
    fn new(pool: PoolId) -> Self {
        let (interest_tx, interest_rx) = mpsc::unbounded_channel();
        Self {
            pool,
            interest_tx,
            interest_rx: Mutex::new(Some(interest_rx)),
            outbound: Mutex::default(),
            ready: Notify::new(),
        }
    }

    fn retry(&self, shard: u8) {
        self.outbound.lock().unwrap().insert(shard, PendingShard::Recheck);
        self.ready.notify_one();
    }
}

impl NoticeRelay for Pending {
    fn range_interest(&self, pool: &PoolId, range: &FeedInterval, watching: bool) {
        if *pool != self.pool || !range.valid() { return; }
        let delta = if watching { InterestDelta::AddRange(range.clone()) } else { InterestDelta::RemoveRange(range.clone()) };
        let _ = self.interest_tx.send(delta);
    }

    fn database_interest(&self, pool: &PoolId, feed_key: &[u8], database: u128, watching: bool) {
        if *pool != self.pool || feed_key.len() > MAX_FEED_KEY { return; }
        let interest = DatabaseInterest { key: feed_key.to_vec(), database: database.to_be_bytes() };
        let delta = if watching { InterestDelta::AddDatabase(interest) } else { InterestDelta::RemoveDatabase(interest) };
        let _ = self.interest_tx.send(delta);
    }

    fn publish_key(&self, pool: &PoolId, shard: u8, key: &[u8], database: u128, wake_ranges: bool) {
        if *pool != self.pool { return; }
        let mut held = self.outbound.lock().unwrap();
        let pending = held.entry(shard).or_default();
        if let PendingShard::Changes { keys, .. } = pending {
            let database = database.to_be_bytes();
            keys.entry(database).and_modify(|queued| queued.wake_ranges |= wake_ranges)
                .or_insert_with(|| FeedKeyNotice { key: key.to_vec(), database, wake_ranges });
            if keys.len() > MAX_PENDING { *pending = PendingShard::Recheck; }
        }
        self.ready.notify_one();
    }

    fn publish_summary(&self, pool: &PoolId, shard: u8, mut changed: BTreeSet<Vec<u8>>) {
        if *pool != self.pool { return; }
        let mut held = self.outbound.lock().unwrap();
        let pending = held.entry(shard).or_default();
        if let PendingShard::Changes { summary, .. } = pending {
            let keys = summary.get_or_insert_with(BTreeSet::new);
            keys.append(&mut changed);
            if keys.len() > MAX_PENDING { *pending = PendingShard::Recheck; }
        }
        self.ready.notify_one();
    }
}

fn unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/feed-notifier", "The feed shard notifier is unavailable")
}

pub struct PeerNotices {
    pool: Pool,
    node: NodeId,
    notifier: Arc<FeedNotifier>,
    pending: Arc<Pending>,
    broker: Arc<Broker>,
    routes: Mutex<RouteTree>,
    membership: Arc<Membership>,
    dialer: Dialer,
    clock: &'static dyn HostClock,
}

impl PeerNotices {
    pub fn new(
        pool: Pool,
        feed: &HeadFeed,
        membership: Arc<Membership>,
        identity: NodeIdentity,
        memory: Arc<MemoryBudget>,
        clock: &'static dyn HostClock,
    ) -> Result<Arc<Self>> {
        let pending = Arc::new(Pending::new(crate::pool_id(&pool)?));
        let node = NodeId::new(identity.node().to_string());
        let dialer = Dialer::new(identity, CONNECTION_TIMEOUT, Arc::new(clock))?;
        let broker = Broker::new(memory.scope_with_limit(broker::DEFAULT_BROKER_BYTES), clock);
        let notices = Arc::new(Self {
            pool,
            node,
            notifier: Arc::clone(feed.notifier()),
            pending,
            broker,
            routes: Mutex::default(),
            membership,
            dialer,
            clock,
        });
        notices.notifier.install_relay(notices.pending.clone());
        Ok(notices)
    }

    fn is_member(&self, peer: &Certified) -> bool {
        peer.scope.pool() == self.pool.as_str()
            && self.membership.pool(&self.pool).is_some_and(|view| {
                view.contains_node(&NodeId::new(peer.node.to_string()), self.clock.unix_millis())
            })
    }

    fn is_primary_broker(&self, interval: &FeedInterval) -> bool {
        self.brokers(interval).first().is_some_and(|candidate| candidate.key.node == self.node)
    }

    pub async fn watch_interval(
        &self,
        peer: &Certified,
        interval: FeedInterval,
        parent: Option<FeedInterval>,
        mut stream: Box<dyn Transport>,
    ) {
        if !self.is_member(peer) {
            let _ = peer::write_frame(&mut stream, &Answer::refused(&unavailable())).await;
            return;
        }
        let allow_split = self.is_primary_broker(&interval);
        if let Ok(Some(mid)) = self.broker.serve(interval.clone(), parent, allow_split, stream.as_mut()).await {
            self.routes.lock().unwrap().record_split(&interval, mid.clone());
            self.notify_backup_split(&interval, &mid).await;
        }
    }

    pub fn wake_interval(
        &self,
        peer: &Certified,
        interval: FeedInterval,
        notice: FeedNotice,
        confirmed: bool,
    ) -> Answer {
        if !self.is_member(peer) {
            return Answer::refused(&unavailable());
        }
        let allow_split = self.is_primary_broker(&interval);
        match self.broker.publish(&interval, notice, confirmed, allow_split) {
            PublishOutcome::Delivered => Answer::Done,
            PublishOutcome::DeliveredAndSplit(mid) => {
                self.routes.lock().unwrap().record_split(&interval, mid.clone());
                Answer::FeedSplit { split: mid }
            }
            PublishOutcome::Split(mid) => Answer::FeedSplit { split: mid },
            PublishOutcome::RouteReset => Answer::FeedRouteReset,
            PublishOutcome::Invalid => Answer::refused(&unavailable()),
        }
    }

    pub fn renew_split(&self, peer: &Certified, parent: FeedInterval, split: Vec<u8>, hot: bool) -> Answer {
        if !self.is_member(peer) {
            return Answer::refused(&unavailable());
        }
        match self.broker.renew_split(parent, split, hot) {
            RenewOutcome::Renewed => Answer::Done,
            RenewOutcome::DifferentSplit(mid) => Answer::FeedSplit { split: mid },
            RenewOutcome::Merged => Answer::FeedRouteReset,
            RenewOutcome::Invalid => Answer::refused(&unavailable()),
        }
    }

    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        cancellation.run_until_cancelled(async {
            tokio::join!(self.distribute(), self.follow_intervals(), self.maintain_splits());
        }).await;
    }

    fn brokers(&self, interval: &FeedInterval) -> Vec<Candidate> {
        let key = rank_key(interval);
        self.membership.pool(&self.pool).map_or_else(Vec::new, |view| {
            view.affinity_rank(&key, self.clock.unix_millis()).into_iter().take(BROKERS).collect()
        })
    }

    async fn notify_backup_split(&self, parent: &FeedInterval, split: &[u8]) {
        let request = Request::RenewFeedSplit {
            parent: parent.clone(),
            split: split.to_vec(),
            hot: true,
        };
        for target in self.brokers(parent) {
            if target.key.node == self.node { continue; }
            let _ = tokio::time::timeout(CONNECTION_TIMEOUT, self.dialer.request(&target.record.addr, &request)).await;
        }
    }

    async fn maintain_splits(&self) {
        let every = (self.broker.limits().split_lease / 3).max(Duration::from_secs(1));
        let mut tick = tokio::time::interval(every);
        loop {
            tick.tick().await;
            let renewals = self.broker.maintenance_tick();
            stream::iter(renewals.into_iter().map(|renewal| async move {
                let targets = self.brokers(&renewal.parent);
                let request = Request::RenewFeedSplit {
                    parent: renewal.parent.clone(),
                    split: renewal.split.clone(),
                    hot: renewal.hot,
                };
                let mut reset = false;
                for (index, target) in targets.iter().enumerate() {
                    let answer = if target.key.node == self.node {
                        match self.broker.renew_split(renewal.parent.clone(), renewal.split.clone(), renewal.hot) {
                            RenewOutcome::Renewed => Some(Answer::Done),
                            RenewOutcome::DifferentSplit(mid) => Some(Answer::FeedSplit { split: mid }),
                            RenewOutcome::Merged => Some(Answer::FeedRouteReset),
                            RenewOutcome::Invalid => None,
                        }
                    } else {
                        let response = tokio::time::timeout(
                            CONNECTION_TIMEOUT,
                            self.dialer.request(&target.record.addr, &request),
                        ).await;
                        match response {
                            Ok(Ok((answer, _, peer))) if self.is_target(&peer, target) => Some(answer),
                            _ => None,
                        }
                    };
                    if index == 0 && matches!(answer, Some(Answer::FeedRouteReset | Answer::FeedSplit { .. })) {
                        reset = true;
                        break;
                    }
                }
                if reset {
                    self.broker.reset_shard(&renewal.child);
                }
            })).buffer_unordered(16).for_each(|()| async {}).await;
        }
    }

    async fn distribute(&self) {
        loop {
            self.pending.ready.notified().await;
            let batch = std::mem::take(&mut *self.pending.outbound.lock().unwrap());
            let mut failed = false;
            let mut results = stream::iter(batch.into_iter().map(|(root, pending)| async move {
                let items = {
                    let routes = self.routes.lock().unwrap();
                    pending.into_routed_notices(root, &routes)
                };
                let mut complete = true;
                for (interval, notice) in items {
                    complete &= self.deliver_notice(root, interval, notice).await;
                }
                (root, complete)
            })).buffer_unordered(16);
            while let Some((root, delivered)) = results.next().await {
                if !delivered {
                    self.pending.retry(root);
                    failed = true;
                }
            }
            if failed { tokio::time::sleep(RETRY).await; }
        }
    }

    async fn deliver_notice(&self, root: u8, interval: FeedInterval, notice: FeedNotice) -> bool {
        let mut work = vec![(interval, notice, false, 0usize, false)];
        let mut complete = true;
        while let Some((current, notice, confirmed, hops, already_reset)) = work.pop() {
            let targets = self.brokers(&current);
            let mut delivered = false;
            let mut redirected = false;
            for (index, target) in targets.iter().enumerate() {
                if target.key.node == self.node {
                    let allow_split = index == 0;
                    match self.broker.publish(&current, notice.clone(), confirmed, allow_split) {
                        PublishOutcome::Delivered => {
                            delivered = true;
                            tokio::task::yield_now().await;
                        }
                        PublishOutcome::DeliveredAndSplit(mid) => {
                            self.routes.lock().unwrap().record_split(&current, mid.clone());
                            self.notify_backup_split(&current, &mid).await;
                            if hops < MAX_SPLIT_DEPTH && let Some([low, high]) = current.split(&mid) {
                                let (low_notice, high_notice) = split_notice(notice.clone(), &mid);
                                if let Some(n) = high_notice { work.push((high, n, true, hops + 1, already_reset)); }
                                if let Some(n) = low_notice { work.push((low, n, true, hops + 1, already_reset)); }
                                redirected = true;
                                break;
                            }
                            delivered = true;
                            tokio::task::yield_now().await;
                        }
                        PublishOutcome::Split(mid) => {
                            if hops < MAX_SPLIT_DEPTH && let Some([low, high]) = current.split(&mid) {
                                self.routes.lock().unwrap().record_split(&current, mid.clone());
                                let (low_notice, high_notice) = split_notice(notice.clone(), &mid);
                                if let Some(n) = high_notice { work.push((high, n, true, hops + 1, already_reset)); }
                                if let Some(n) = low_notice { work.push((low, n, true, hops + 1, already_reset)); }
                                redirected = true;
                                break;
                            }
                        }
                        PublishOutcome::RouteReset => {
                            if !already_reset {
                                self.routes.lock().unwrap().reset_interval(&current);
                                work.push((FeedInterval::root(root), notice.clone(), false, hops + 1, true));
                                redirected = true;
                                break;
                            }
                        }
                        PublishOutcome::Invalid => {}
                    }
                } else {
                    let request = Request::WakeFeedInterval {
                        interval: current.clone(),
                        notice: notice.clone(),
                        confirmed,
                    };
                    let signalled = tokio::time::timeout(CONNECTION_TIMEOUT, self.dialer.request(&target.record.addr, &request)).await;
                    match signalled {
                        Ok(Ok((Answer::Done, _, peer))) if self.is_target(&peer, target) => {
                            delivered = true;
                        }
                        Ok(Ok((Answer::FeedSplit { split }, _, peer))) if self.is_target(&peer, target) => {
                            if hops < MAX_SPLIT_DEPTH && let Some([low, high]) = current.split(&split) {
                                self.routes.lock().unwrap().record_split(&current, split.clone());
                                let (low_notice, high_notice) = split_notice(notice.clone(), &split);
                                if let Some(n) = high_notice { work.push((high, n, true, hops + 1, already_reset)); }
                                if let Some(n) = low_notice { work.push((low, n, true, hops + 1, already_reset)); }
                                redirected = true;
                                break;
                            }
                        }
                        Ok(Ok((Answer::FeedRouteReset, _, peer))) if self.is_target(&peer, target) => {
                            if !already_reset {
                                self.routes.lock().unwrap().reset_interval(&current);
                                work.push((FeedInterval::root(root), notice.clone(), false, hops + 1, true));
                                redirected = true;
                                break;
                            }
                        }
                        _ => {}
                    }
                }
            }
            if !redirected {
                complete &= delivered;
            }
        }
        complete
    }

    fn is_target(&self, peer: &Certified, target: &Candidate) -> bool {
        peer.scope.pool() == self.pool.as_str() && peer.node.to_string() == target.key.node.as_str()
    }

    async fn follow_intervals(self: &Arc<Self>) {
        let Some(mut deltas) = self.pending.interest_rx.lock().unwrap().take() else { return };
        let (route_tx, mut route_rx) = mpsc::unbounded_channel();
        let mut coordinator = FollowerCoordinator::default();
        let mut tasks = JoinSet::new();
        loop {
            tokio::select! {
                delta = deltas.recv() => match delta {
                    Some(InterestDelta::AddRange(range)) => coordinator.add_range(range, self, &route_tx, &mut tasks),
                    Some(InterestDelta::RemoveRange(range)) => coordinator.remove_range(&range, self),
                    Some(InterestDelta::AddDatabase(db)) => coordinator.add_database(db, self, &route_tx, &mut tasks),
                    Some(InterestDelta::RemoveDatabase(db)) => coordinator.remove_database(&db, self),
                    None => break,
                },
                event = route_rx.recv() => match event {
                    Some(RouteEvent::Split { interval, mid }) => coordinator.handle_split(interval, mid, self, &route_tx, &mut tasks),
                    Some(RouteEvent::Reset { interval }) => coordinator.handle_reset(interval, self, &route_tx, &mut tasks),
                    None => break,
                },
                _ = tasks.join_next(), if !tasks.is_empty() => {}
            }
        }
    }

    async fn follow_interval(
        &self,
        interval: FeedInterval,
        parent: Option<FeedInterval>,
        mut local_ranges: BTreeSet<FeedInterval>,
        mut local_databases: BTreeSet<DatabaseInterest>,
        mut updates: mpsc::UnboundedReceiver<FeedFilterUpdate>,
        route_events: mpsc::UnboundedSender<RouteEvent>,
    ) {
        let mut generation = 0_u64;
        loop {
            drain_pending_updates(&mut updates, &mut local_ranges, &mut local_databases);
            let brokers = self.brokers(&interval);
            let preferred = brokers.first().map(|target| target.key.node.clone());
            for (index, target) in brokers.into_iter().enumerate() {
                if target.key.node == self.node {
                    let allow_split = index == 0;
                    let handle = match self.broker.subscribe(interval.clone(), parent.clone(), allow_split) {
                        SubscribeResult::Admitted(handle) => handle,
                        SubscribeResult::Split { mid, initiated } => {
                            if initiated { self.notify_backup_split(&interval, &mid).await; }
                            let _ = route_events.send(RouteEvent::Split { interval, mid });
                            return;
                        }
                        SubscribeResult::Overloaded | SubscribeResult::Invalid => continue,
                    };
                    let mut split_mid = None;
                    let mut failed = false;
                    for update in initial_filter_updates(&local_ranges, &local_databases) {
                        match self.broker.apply_update(&interval, handle.id(), update, allow_split) {
                            UpdateOutcome::Applied => {}
                            UpdateOutcome::Split(mid) => { split_mid = Some(mid); break; }
                            UpdateOutcome::Overloaded | UpdateOutcome::Invalid => { failed = true; break; }
                        }
                    }
                    if let Some(mid) = split_mid {
                        self.notify_backup_split(&interval, &mid).await;
                        let _ = route_events.send(RouteEvent::Split { interval, mid });
                        return;
                    }
                    if failed { continue; }
                    self.notifier.wake_interval(&self.pending.pool, &interval);
                    loop {
                        tokio::select! {
                            delta = updates.recv() => match delta {
                                Some(update) => {
                                    apply_local_filter(&update, &mut local_ranges, &mut local_databases);
                                    let added = added_wake(&update);
                                    match self.broker.apply_update(&interval, handle.id(), update, allow_split) {
                                        UpdateOutcome::Applied => {
                                            if let Some(wake) = added { wake.deliver(&self.notifier, &self.pending.pool, &interval); }
                                        }
                                        UpdateOutcome::Split(mid) => {
                                            self.notify_backup_split(&interval, &mid).await;
                                            let _ = route_events.send(RouteEvent::Split { interval, mid });
                                            return;
                                        }
                                        UpdateOutcome::Overloaded | UpdateOutcome::Invalid => break,
                                    }
                                }
                                None => return,
                            },
                            event = handle.mailbox.next(HEARTBEAT) => match event {
                                MailboxEvent::Notice(FeedNotice::Heartbeat) => {
                                    if !self.still_routed(&interval, preferred.as_ref(), &target) { break; }
                                }
                                MailboxEvent::Notice(FeedNotice::Synced { .. }) => {}
                                MailboxEvent::Notice(FeedNotice::Split { split })
                                | MailboxEvent::Close(FeedNotice::Split { split }) => {
                                    let _ = route_events.send(RouteEvent::Split { interval, mid: split });
                                    return;
                                }
                                MailboxEvent::Notice(FeedNotice::Reset)
                                | MailboxEvent::Close(FeedNotice::Reset) => {
                                    let _ = route_events.send(RouteEvent::Reset { interval });
                                    return;
                                }
                                MailboxEvent::Notice(notice) => {
                                    notice.wake(&self.notifier, &self.pending.pool, &interval);
                                }
                                MailboxEvent::Close(_) => break,
                            },
                        }
                    }
                    break;
                }

                let request = Request::WatchFeedInterval { interval: interval.clone(), parent: parent.clone() };
                let connected = tokio::time::timeout(CONNECTION_TIMEOUT, self.dialer.request(&target.record.addr, &request)).await;
                let (stream, peer) = match connected {
                    Ok(Ok((Answer::Done, stream, peer))) => (stream, peer),
                    Ok(Ok((Answer::FeedSplit { split }, _, peer))) if self.is_target(&peer, &target) && interval.split(&split).is_some() => {
                        let _ = route_events.send(RouteEvent::Split { interval, mid: split });
                        return;
                    }
                    Ok(Ok((Answer::FeedRouteReset, _, peer))) if self.is_target(&peer, &target) => {
                        let _ = route_events.send(RouteEvent::Reset { interval });
                        return;
                    }
                    _ => continue,
                };
                if !self.is_target(&peer, &target) { continue; }
                let (mut reader, mut writer) = tokio::io::split(stream);
                let pending_syncs = Mutex::new(BTreeMap::<u64, PendingWake>::new());

                enum LoopAction {
                    Reconnect,
                    Split(Vec<u8>),
                    Reset,
                    Stop,
                }

                let write_loop = async {
                    for update in initial_filter_updates(&local_ranges, &local_databases) {
                        tokio::time::timeout(CONNECTION_TIMEOUT, peer::write_frame(&mut writer, &update)).await
                            .map_err(|_| ())?.map_err(|_| ())?;
                    }
                    generation = generation.wrapping_add(1);
                    pending_syncs.lock().unwrap().insert(generation, PendingWake::WholeInterval);
                    tokio::time::timeout(CONNECTION_TIMEOUT, peer::write_frame(&mut writer, &FeedFilterUpdate::Sync { generation })).await
                        .map_err(|_| ())?.map_err(|_| ())?;
                    loop {
                        let Some(update) = updates.recv().await else { return Ok::<LoopAction, ()>(LoopAction::Stop); };
                        apply_local_filter(&update, &mut local_ranges, &mut local_databases);
                        let added = added_wake(&update);
                        tokio::time::timeout(CONNECTION_TIMEOUT, peer::write_frame(&mut writer, &update)).await
                            .map_err(|_| ())?.map_err(|_| ())?;
                        if let Some(wake) = added {
                            generation = generation.wrapping_add(1);
                            pending_syncs.lock().unwrap().insert(generation, wake);
                            tokio::time::timeout(CONNECTION_TIMEOUT, peer::write_frame(&mut writer, &FeedFilterUpdate::Sync { generation })).await
                                .map_err(|_| ())?.map_err(|_| ())?;
                        }
                    }
                };
                let read_loop = async {
                    loop {
                        let read = tokio::time::timeout(2 * HEARTBEAT, peer::read_frame::<FeedNotice>(&mut reader)).await;
                        let Ok(Ok(notice)) = read else { return LoopAction::Reconnect; };
                        if !notice.valid_delivery(&interval) { return LoopAction::Reconnect; }
                        match notice {
                            FeedNotice::Heartbeat => {
                                if !self.still_routed(&interval, preferred.as_ref(), &target) {
                                    return LoopAction::Reconnect;
                                }
                            }
                            FeedNotice::Split { split } => return LoopAction::Split(split),
                            FeedNotice::Reset => return LoopAction::Reset,
                            FeedNotice::Synced { generation: acked } => {
                                let due: Vec<_> = {
                                    let mut syncs = pending_syncs.lock().unwrap();
                                    let rest = acked.checked_add(1).map(|next| syncs.split_off(&next)).unwrap_or_default();
                                    std::mem::replace(&mut *syncs, rest).into_values().collect()
                                };
                                for wake in due {
                                    wake.deliver(&self.notifier, &self.pending.pool, &interval);
                                }
                            }
                            notice => notice.wake(&self.notifier, &self.pending.pool, &interval),
                        }
                    }
                };

                let action = tokio::select! {
                    action = read_loop => action,
                    result = write_loop => result.unwrap_or(LoopAction::Reconnect),
                };
                match action {
                    LoopAction::Split(mid) => {
                        let _ = route_events.send(RouteEvent::Split { interval, mid });
                        return;
                    }
                    LoopAction::Reset => {
                        let _ = route_events.send(RouteEvent::Reset { interval });
                        return;
                    }
                    LoopAction::Stop => return,
                    LoopAction::Reconnect => break,
                }
            }
            tokio::time::sleep(RETRY).await;
        }
    }

    fn still_routed(&self, interval: &FeedInterval, preferred: Option<&NodeId>, target: &Candidate) -> bool {
        let brokers = self.brokers(interval);
        brokers.first().map(|first| &first.key.node) == preferred
            && brokers.iter().any(|candidate| candidate.key.node == target.key.node && candidate.record.addr == target.record.addr)
    }
}

enum PendingWake {
    WholeInterval,
    Added { ranges: Vec<FeedInterval>, databases: Vec<DatabaseInterest> },
}

impl PendingWake {
    fn deliver(self, notifier: &FeedNotifier, pool: &PoolId, interval: &FeedInterval) {
        match self {
            Self::WholeInterval => notifier.wake_interval(pool, interval),
            Self::Added { ranges, databases } => {
                for range in ranges { notifier.wake_interval(pool, &range); }
                for db in databases {
                    let shard = db.key.first().copied().unwrap_or_default();
                    notifier.wake_key(pool, shard, &db.key, u128::from_be_bytes(db.database), false);
                }
            }
        }
    }
}

fn added_wake(update: &FeedFilterUpdate) -> Option<PendingWake> {
    match update {
        FeedFilterUpdate::AddRanges { ranges } => Some(PendingWake::Added { ranges: ranges.clone(), databases: Vec::new() }),
        FeedFilterUpdate::AddDatabases { databases } => Some(PendingWake::Added { ranges: Vec::new(), databases: databases.clone() }),
        FeedFilterUpdate::RemoveRanges { .. } | FeedFilterUpdate::RemoveDatabases { .. } | FeedFilterUpdate::Sync { .. } => None,
    }
}

fn apply_local_filter(
    update: &FeedFilterUpdate,
    ranges: &mut BTreeSet<FeedInterval>,
    databases: &mut BTreeSet<DatabaseInterest>,
) {
    match update {
        FeedFilterUpdate::AddRanges { ranges: added } => { for range in added { ranges.insert(range.clone()); } }
        FeedFilterUpdate::RemoveRanges { ranges: removed } => { for range in removed { ranges.remove(range); } }
        FeedFilterUpdate::AddDatabases { databases: added } => { for db in added { databases.insert(db.clone()); } }
        FeedFilterUpdate::RemoveDatabases { databases: removed } => { for db in removed { databases.remove(db); } }
        FeedFilterUpdate::Sync { .. } => {}
    }
}

fn drain_pending_updates(
    updates: &mut mpsc::UnboundedReceiver<FeedFilterUpdate>,
    ranges: &mut BTreeSet<FeedInterval>,
    databases: &mut BTreeSet<DatabaseInterest>,
) {
    while let Ok(update) = updates.try_recv() {
        apply_local_filter(&update, ranges, databases);
    }
}

fn initial_filter_updates(
    ranges: &BTreeSet<FeedInterval>,
    databases: &BTreeSet<DatabaseInterest>,
) -> Vec<FeedFilterUpdate> {
    let mut frames = Vec::new();
    let ranges: Vec<_> = ranges.iter().cloned().collect();
    for chunk in ranges.chunks(FILTER_RANGE_BATCH) {
        frames.push(FeedFilterUpdate::AddRanges { ranges: chunk.to_vec() });
    }
    let databases: Vec<_> = databases.iter().cloned().collect();
    for chunk in databases.chunks(FILTER_DB_BATCH) {
        frames.push(FeedFilterUpdate::AddDatabases { databases: chunk.to_vec() });
    }
    frames
}

struct ActiveShard {
    clipped_ranges: BTreeMap<FeedInterval, usize>,
    databases: BTreeSet<DatabaseInterest>,
    tx: mpsc::UnboundedSender<FeedFilterUpdate>,
    task: tokio::task::AbortHandle,
}

#[derive(Default)]
struct FollowerCoordinator {
    range_index: IntervalIndex,
    range_ids: HashMap<FeedInterval, u64>,
    id_ranges: HashMap<u64, FeedInterval>,
    next_range_id: u64,
    databases: BTreeSet<DatabaseInterest>,
    active: BTreeMap<FeedInterval, ActiveShard>,
}

impl FollowerCoordinator {
    fn add_range(
        &mut self,
        range: FeedInterval,
        relay: &Arc<PeerNotices>,
        route_tx: &mpsc::UnboundedSender<RouteEvent>,
        tasks: &mut JoinSet<()>,
    ) {
        if self.range_ids.contains_key(&range) { return; }
        let id = self.next_range_id;
        self.next_range_id += 1;
        self.range_index.insert(id, 0, &range);
        self.range_ids.insert(range.clone(), id);
        self.id_ranges.insert(id, range.clone());

        let leaves = relay.routes.lock().unwrap().leaves_for_interval(&range);
        for (leaf, parent) in leaves {
            let Some(clipped) = range.intersect(&leaf) else { continue };
            if let Some(shard) = self.active.get_mut(&leaf) {
                let count = shard.clipped_ranges.entry(clipped.clone()).or_default();
                *count += 1;
                if *count == 1 {
                    let _ = shard.tx.send(FeedFilterUpdate::AddRanges { ranges: vec![clipped] });
                }
            } else {
                self.spawn_shard(leaf, parent, BTreeMap::from([(clipped, 1)]), BTreeSet::new(), relay, route_tx, tasks);
            }
        }
    }

    fn remove_range(&mut self, range: &FeedInterval, relay: &Arc<PeerNotices>) {
        let Some(id) = self.range_ids.remove(range) else { return };
        self.id_ranges.remove(&id);
        self.range_index.remove(id, 0, range);

        let leaves = relay.routes.lock().unwrap().leaves_for_interval(range);
        for (leaf, _) in leaves {
            let Some(clipped) = range.intersect(&leaf) else { continue };
            let mut empty = false;
            if let Some(shard) = self.active.get_mut(&leaf) {
                if let Some(count) = shard.clipped_ranges.get_mut(&clipped) {
                    *count = count.saturating_sub(1);
                    if *count == 0 {
                        shard.clipped_ranges.remove(&clipped);
                        let _ = shard.tx.send(FeedFilterUpdate::RemoveRanges { ranges: vec![clipped] });
                    }
                }
                empty = shard.clipped_ranges.is_empty() && shard.databases.is_empty();
            }
            if empty && let Some(shard) = self.active.remove(&leaf) {
                shard.task.abort();
            }
        }
    }

    fn add_database(
        &mut self,
        db: DatabaseInterest,
        relay: &Arc<PeerNotices>,
        route_tx: &mpsc::UnboundedSender<RouteEvent>,
        tasks: &mut JoinSet<()>,
    ) {
        if !self.databases.insert(db.clone()) { return; }
        let (leaf, parent) = relay.routes.lock().unwrap().leaf_for_key(&db.key);
        if let Some(shard) = self.active.get_mut(&leaf) {
            if shard.databases.insert(db.clone()) {
                let _ = shard.tx.send(FeedFilterUpdate::AddDatabases { databases: vec![db] });
            }
        } else {
            self.spawn_shard(leaf, parent, BTreeMap::new(), BTreeSet::from([db]), relay, route_tx, tasks);
        }
    }

    fn remove_database(&mut self, db: &DatabaseInterest, relay: &Arc<PeerNotices>) {
        if !self.databases.remove(db) { return; }
        let (leaf, _) = relay.routes.lock().unwrap().leaf_for_key(&db.key);
        let mut empty = false;
        if let Some(shard) = self.active.get_mut(&leaf) {
            if shard.databases.remove(db) {
                let _ = shard.tx.send(FeedFilterUpdate::RemoveDatabases { databases: vec![db.clone()] });
            }
            empty = shard.clipped_ranges.is_empty() && shard.databases.is_empty();
        }
        if empty && let Some(shard) = self.active.remove(&leaf) {
            shard.task.abort();
        }
    }

    fn handle_split(
        &mut self,
        interval: FeedInterval,
        mid: Vec<u8>,
        relay: &Arc<PeerNotices>,
        route_tx: &mpsc::UnboundedSender<RouteEvent>,
        tasks: &mut JoinSet<()>,
    ) {
        let Some([low, high]) = interval.split(&mid) else { return };
        relay.routes.lock().unwrap().record_split(&interval, mid);
        if let Some(old) = self.active.remove(&interval) {
            old.task.abort();
        }
        for child in [low, high] {
            self.repopulate_leaf(child, Some(interval.clone()), relay, route_tx, tasks);
        }
    }

    fn handle_reset(
        &mut self,
        interval: FeedInterval,
        relay: &Arc<PeerNotices>,
        route_tx: &mpsc::UnboundedSender<RouteEvent>,
        tasks: &mut JoinSet<()>,
    ) {
        let collapsed = relay.routes.lock().unwrap().reset_interval(&interval);
        let Some(collapsed) = collapsed else { return };
        let covered: Vec<_> = self.active.keys().filter(|existing| collapsed.covers(existing)).cloned().collect();
        for existing in covered {
            if let Some(old) = self.active.remove(&existing) { old.task.abort(); }
        }
        let leaves = relay.routes.lock().unwrap().leaves_for_interval(&collapsed);
        for (leaf, parent) in leaves {
            self.repopulate_leaf(leaf, parent, relay, route_tx, tasks);
        }
    }

    fn repopulate_leaf(
        &mut self,
        leaf: FeedInterval,
        parent: Option<FeedInterval>,
        relay: &Arc<PeerNotices>,
        route_tx: &mpsc::UnboundedSender<RouteEvent>,
        tasks: &mut JoinSet<()>,
    ) {
        if self.active.contains_key(&leaf) { return; }
        let mut clipped_ranges = BTreeMap::<FeedInterval, usize>::new();
        let mut matched_ids = BTreeSet::new();
        self.range_index.visit_intersecting(&leaf, |id| { matched_ids.insert(id); });
        for id in matched_ids {
            if let Some(range) = self.id_ranges.get(&id)
                && let Some(clipped) = range.intersect(&leaf)
            {
                *clipped_ranges.entry(clipped).or_default() += 1;
            }
        }
        let lower = Included(DatabaseInterest { key: leaf.start.clone(), database: [0; 16] });
        let upper = match &leaf.end {
            Some(end) => Excluded(DatabaseInterest { key: end.clone(), database: [0; 16] }),
            None => Unbounded,
        };
        let databases: BTreeSet<_> = self.databases.range((lower, upper)).cloned().collect();
        if !clipped_ranges.is_empty() || !databases.is_empty() {
            self.spawn_shard(leaf, parent, clipped_ranges, databases, relay, route_tx, tasks);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_shard(
        &mut self,
        leaf: FeedInterval,
        parent: Option<FeedInterval>,
        clipped_ranges: BTreeMap<FeedInterval, usize>,
        databases: BTreeSet<DatabaseInterest>,
        relay: &Arc<PeerNotices>,
        route_tx: &mpsc::UnboundedSender<RouteEvent>,
        tasks: &mut JoinSet<()>,
    ) {
        let initial_ranges: BTreeSet<_> = clipped_ranges.keys().cloned().collect();
        let initial_databases = databases.clone();
        let (tx, rx) = mpsc::unbounded_channel();
        let peer_notices = Arc::clone(relay);
        let route_events = route_tx.clone();
        let interval = leaf.clone();
        let task = tasks.spawn(async move {
            peer_notices.follow_interval(interval, parent, initial_ranges, initial_databases, rx, route_events).await;
        });
        self.active.insert(leaf, ActiveShard { clipped_ranges, databases, tx, task });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broker::{BrokerLimits, STREAM_BASE_BYTES, SUBSCRIBER_QUEUE_BYTES, database_entry_bytes, range_entry_bytes};
    use rtdb_value::error::OVERLOADED_PREFIX;

    fn interval(start: &[u8], end: Option<&[u8]>) -> FeedInterval {
        FeedInterval { start: start.to_vec(), end: end.map(<[u8]>::to_vec) }
    }

    #[test]
    fn legacy_broad_summary_notices_are_refused() {
        let wire = br#"{"Changes":{"keys":[],"summary":true}}"#;
        assert!(serde_json::from_slice::<FeedNotice>(wire).is_err());
    }

    #[test]
    fn legacy_root_shard_peer_requests_are_refused() {
        let watch = br#"{"WatchFeedShard":{"shard":97}}"#;
        let wake = br#"{"WakeFeedShard":{"shard":97,"notice":"Recheck"}}"#;
        assert!(serde_json::from_slice::<Request>(watch).is_err());
        assert!(serde_json::from_slice::<Request>(wake).is_err());
    }

    #[test]
    fn summary_batches_keep_every_changed_key_across_frames() {
        let pool = PoolId::new("pool").unwrap();
        let pending = Pending::new(pool.clone());
        let keys: BTreeSet<_> = (0..=BATCH as u32).map(|id| {
            let mut key = vec![b'a'];
            key.extend_from_slice(&id.to_be_bytes());
            key
        }).collect();
        pending.publish_summary(&pool, b'a', keys.clone());
        pending.publish_summary(&pool, b'a', BTreeSet::from([vec![b'a', 0, 0, 0, 0]]));
        let routes = RouteTree::default();
        let root = FeedInterval::root(b'a');
        let notices = pending.outbound.lock().unwrap().remove(&b'a').unwrap().into_routed_notices(b'a', &routes);
        assert_eq!(notices.len(), 2);
        let mut delivered = BTreeSet::new();
        for (target, notice) in notices {
            assert_eq!(target, root);
            assert!(notice.valid_publication(&root));
            assert!(!notice.valid_publication(&FeedInterval::root(b'b')));
            let FeedNotice::Summary { keys } = notice else { panic!("expected an exact summary") };
            delivered.extend(keys);
        }
        assert_eq!(delivered, keys);
    }

    #[tokio::test]
    async fn a_broker_stream_forwards_only_matching_summary_keys_for_registered_intervals() {
        let pool = PoolId::new("pool").unwrap();
        let root = FeedInterval::root(b'a');
        let broker = Broker::new(MemoryBudget::new(8 << 20), &rtdb_testkit::TestHostClock);
        let receiver = Arc::new(FeedNotifier::default());

        let (mut sub_a, mut srv_a) = tokio::io::duplex(4096);
        let (mut sub_b, mut srv_b) = tokio::io::duplex(4096);
        let (mut sub_db, mut srv_db) = tokio::io::duplex(4096);
        let task_a = tokio::spawn({
            let broker = Arc::clone(&broker);
            let root = root.clone();
            async move { broker.serve(root, None, false, &mut srv_a).await }
        });
        let task_b = tokio::spawn({
            let broker = Arc::clone(&broker);
            let root = root.clone();
            async move { broker.serve(root, None, false, &mut srv_b).await }
        });
        let task_db = tokio::spawn({
            let broker = Arc::clone(&broker);
            let root = root.clone();
            async move { broker.serve(root, None, false, &mut srv_db).await }
        });

        for client in [&mut sub_a, &mut sub_b, &mut sub_db] {
            assert_eq!(peer::read_frame::<Answer>(client).await.unwrap(), Answer::Done);
        }

        let ranges_a = vec![interval(b"ab", Some(b"ab\0")), interval(b"ad", Some(b"b"))];
        let ranges_b = vec![interval(b"ab\0", Some(b"ad"))];
        peer::write_frame(&mut sub_a, &FeedFilterUpdate::AddRanges { ranges: ranges_a.clone() }).await.unwrap();
        peer::write_frame(&mut sub_a, &FeedFilterUpdate::Sync { generation: 1 }).await.unwrap();
        peer::write_frame(&mut sub_b, &FeedFilterUpdate::AddRanges { ranges: ranges_b.clone() }).await.unwrap();
        peer::write_frame(&mut sub_b, &FeedFilterUpdate::Sync { generation: 1 }).await.unwrap();
        peer::write_frame(&mut sub_db, &FeedFilterUpdate::AddDatabases {
            databases: vec![DatabaseInterest { key: b"ab".to_vec(), database: 1_u128.to_be_bytes() }],
        }).await.unwrap();
        peer::write_frame(&mut sub_db, &FeedFilterUpdate::Sync { generation: 1 }).await.unwrap();

        for client in [&mut sub_a, &mut sub_b, &mut sub_db] {
            assert_eq!(peer::read_frame::<FeedNotice>(client).await.unwrap(), FeedNotice::Synced { generation: 1 });
        }

        let mut expected = receiver.listen_ranges(&pool, Arc::from(ranges_a));
        let mut other = receiver.listen_ranges(&pool, Arc::from(ranges_b));
        let mut database = receiver.listen_database(&pool, b"ab", 1);

        let published = broker.publish(
            &root,
            FeedNotice::Summary { keys: vec![b"ab".to_vec(), b"ad".to_vec(), b"aa".to_vec()] },
            false,
            false,
        );
        assert!(matches!(published, PublishOutcome::Delivered));

        let delivered = peer::read_frame::<FeedNotice>(&mut sub_a).await.unwrap();
        assert_eq!(delivered, FeedNotice::Summary { keys: vec![b"ab".to_vec(), b"ad".to_vec()] });
        delivered.wake(&receiver, &pool, &root);

        // Non-matching range subscriber and database-only subscriber receive no Summary frame at all.
        peer::write_frame(&mut sub_b, &FeedFilterUpdate::Sync { generation: 2 }).await.unwrap();
        assert_eq!(peer::read_frame::<FeedNotice>(&mut sub_b).await.unwrap(), FeedNotice::Synced { generation: 2 });
        peer::write_frame(&mut sub_db, &FeedFilterUpdate::Sync { generation: 2 }).await.unwrap();
        assert_eq!(peer::read_frame::<FeedNotice>(&mut sub_db).await.unwrap(), FeedNotice::Synced { generation: 2 });

        assert!(futures::poll!(Box::pin(expected.changed())).is_ready());
        assert!(futures::poll!(Box::pin(expected.changed())).is_pending());
        assert!(futures::poll!(Box::pin(other.changed())).is_pending());
        assert!(futures::poll!(Box::pin(database.changed())).is_pending());

        drop((sub_a, sub_b, sub_db));
        task_a.await.unwrap().unwrap();
        task_b.await.unwrap().unwrap();
        task_db.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_broker_stream_forwards_only_matching_changes_for_registered_databases_and_ranges() {
        let pool = PoolId::new("pool").unwrap();
        let root = FeedInterval::root(b'a');
        let broker = Broker::new(MemoryBudget::new(8 << 20), &rtdb_testkit::TestHostClock);
        let receiver = Arc::new(FeedNotifier::default());

        let (mut sub_db1, mut srv_db1) = tokio::io::duplex(4096);
        let (mut sub_db2, mut srv_db2) = tokio::io::duplex(4096);
        let (mut sub_range, mut srv_range) = tokio::io::duplex(4096);
        let t1 = tokio::spawn({
            let broker = Arc::clone(&broker);
            let root = root.clone();
            async move { broker.serve(root, None, false, &mut srv_db1).await }
        });
        let t2 = tokio::spawn({
            let broker = Arc::clone(&broker);
            let root = root.clone();
            async move { broker.serve(root, None, false, &mut srv_db2).await }
        });
        let t3 = tokio::spawn({
            let broker = Arc::clone(&broker);
            let root = root.clone();
            async move { broker.serve(root, None, false, &mut srv_range).await }
        });

        for client in [&mut sub_db1, &mut sub_db2, &mut sub_range] {
            assert_eq!(peer::read_frame::<Answer>(client).await.unwrap(), Answer::Done);
        }

        peer::write_frame(&mut sub_db1, &FeedFilterUpdate::AddDatabases {
            databases: vec![DatabaseInterest { key: b"aa".to_vec(), database: 1_u128.to_be_bytes() }],
        }).await.unwrap();
        peer::write_frame(&mut sub_db1, &FeedFilterUpdate::Sync { generation: 1 }).await.unwrap();
        peer::write_frame(&mut sub_db2, &FeedFilterUpdate::AddDatabases {
            databases: vec![DatabaseInterest { key: b"aa".to_vec(), database: 2_u128.to_be_bytes() }],
        }).await.unwrap();
        peer::write_frame(&mut sub_db2, &FeedFilterUpdate::Sync { generation: 1 }).await.unwrap();
        peer::write_frame(&mut sub_range, &FeedFilterUpdate::AddRanges {
            ranges: vec![interval(b"ac", Some(b"ad"))],
        }).await.unwrap();
        peer::write_frame(&mut sub_range, &FeedFilterUpdate::Sync { generation: 1 }).await.unwrap();

        for client in [&mut sub_db1, &mut sub_db2, &mut sub_range] {
            assert_eq!(peer::read_frame::<FeedNotice>(client).await.unwrap(), FeedNotice::Synced { generation: 1 });
        }

        let mut expected = receiver.listen_database(&pool, b"aa", 1);
        let mut other = receiver.listen_database(&pool, b"aa", 2);

        let batch = FeedNotice::Changes {
            keys: vec![
                FeedKeyNotice { key: b"aa".to_vec(), database: 1_u128.to_be_bytes(), wake_ranges: false },
                FeedKeyNotice { key: b"ac".to_vec(), database: 3_u128.to_be_bytes(), wake_ranges: true },
                FeedKeyNotice { key: b"ac".to_vec(), database: 4_u128.to_be_bytes(), wake_ranges: false },
                FeedKeyNotice { key: b"az".to_vec(), database: 5_u128.to_be_bytes(), wake_ranges: true },
            ],
        };
        assert!(matches!(broker.publish(&root, batch, false, false), PublishOutcome::Delivered));

        let delivered_db1 = peer::read_frame::<FeedNotice>(&mut sub_db1).await.unwrap();
        assert_eq!(delivered_db1, FeedNotice::Changes {
            keys: vec![FeedKeyNotice { key: b"aa".to_vec(), database: 1_u128.to_be_bytes(), wake_ranges: false }],
        });
        delivered_db1.wake(&receiver, &pool, &root);

        let delivered_range = peer::read_frame::<FeedNotice>(&mut sub_range).await.unwrap();
        assert_eq!(delivered_range, FeedNotice::Changes {
            keys: vec![FeedKeyNotice { key: b"ac".to_vec(), database: 3_u128.to_be_bytes(), wake_ranges: true }],
        });

        // Database 2 had no matching change and receives zero Changes frames.
        peer::write_frame(&mut sub_db2, &FeedFilterUpdate::Sync { generation: 2 }).await.unwrap();
        assert_eq!(peer::read_frame::<FeedNotice>(&mut sub_db2).await.unwrap(), FeedNotice::Synced { generation: 2 });

        assert!(futures::poll!(Box::pin(expected.changed())).is_ready());
        assert!(futures::poll!(Box::pin(other.changed())).is_pending());

        drop((sub_db1, sub_db2, sub_range));
        t1.await.unwrap().unwrap();
        t2.await.unwrap().unwrap();
        t3.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn incremental_filter_updates_add_and_remove_interests_on_the_same_stream() {
        let root = FeedInterval::root(b'a');
        let broker = Broker::new(MemoryBudget::new(8 << 20), &rtdb_testkit::TestHostClock);
        let (mut client, mut server) = tokio::io::duplex(4096);
        let task = tokio::spawn({
            let broker = Arc::clone(&broker);
            let root = root.clone();
            async move { broker.serve(root, None, false, &mut server).await }
        });
        assert_eq!(peer::read_frame::<Answer>(&mut client).await.unwrap(), Answer::Done);

        let db = DatabaseInterest { key: b"am".to_vec(), database: 9_u128.to_be_bytes() };
        peer::write_frame(&mut client, &FeedFilterUpdate::AddDatabases { databases: vec![db.clone()] }).await.unwrap();
        peer::write_frame(&mut client, &FeedFilterUpdate::Sync { generation: 1 }).await.unwrap();
        assert_eq!(peer::read_frame::<FeedNotice>(&mut client).await.unwrap(), FeedNotice::Synced { generation: 1 });

        let notice = FeedNotice::Changes {
            keys: vec![FeedKeyNotice { key: b"am".to_vec(), database: 9_u128.to_be_bytes(), wake_ranges: false }],
        };
        broker.publish(&root, notice.clone(), false, false);
        assert_eq!(peer::read_frame::<FeedNotice>(&mut client).await.unwrap(), notice);

        peer::write_frame(&mut client, &FeedFilterUpdate::RemoveDatabases { databases: vec![db] }).await.unwrap();
        peer::write_frame(&mut client, &FeedFilterUpdate::Sync { generation: 2 }).await.unwrap();
        assert_eq!(peer::read_frame::<FeedNotice>(&mut client).await.unwrap(), FeedNotice::Synced { generation: 2 });

        broker.publish(&root, notice, false, false);
        peer::write_frame(&mut client, &FeedFilterUpdate::Sync { generation: 3 }).await.unwrap();
        assert_eq!(peer::read_frame::<FeedNotice>(&mut client).await.unwrap(), FeedNotice::Synced { generation: 3 });

        drop(client);
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn broker_admission_is_bounded_by_bytes_with_no_fixed_2048_stream_cap() {
        let root = FeedInterval::root(b'a');
        let stream_bytes = STREAM_BASE_BYTES + SUBSCRIBER_QUEUE_BYTES;

        // Admits more than 2048 streams when the byte budget covers them.
        let wide_budget = MemoryBudget::new(2100 * stream_bytes);
        let wide_broker = Broker::new(Arc::clone(&wide_budget), &rtdb_testkit::TestHostClock);
        let mut handles = Vec::with_capacity(2100);
        for _ in 0..2100 {
            match wide_broker.subscribe(root.clone(), None, false) {
                SubscribeResult::Admitted(handle) => handles.push(handle),
                _ => panic!("expected byte budget to admit more than 2048 streams"),
            }
        }
        assert_eq!(wide_budget.used_bytes(), 2100 * stream_bytes);
        drop(handles);
        assert_eq!(wide_budget.used_bytes(), 0);

        // Refuses with ShareBytes when bytes run out and re-admits once a stream drops.
        let tight = MemoryBudget::new(2 * stream_bytes + range_entry_bytes(&interval(b"aa", Some(b"ab"))) + database_entry_bytes(&DatabaseInterest { key: b"aa".to_vec(), database: [0; 16] }));
        let broker = Broker::new(Arc::clone(&tight), &rtdb_testkit::TestHostClock);
        let (mut c1, mut s1) = tokio::io::duplex(4096);
        let (mut c2, mut s2) = tokio::io::duplex(4096);
        let (mut c3, mut s3) = tokio::io::duplex(4096);
        let t1 = tokio::spawn({
            let broker = Arc::clone(&broker);
            let root = root.clone();
            async move { broker.serve(root, None, false, &mut s1).await }
        });
        let t2 = tokio::spawn({
            let broker = Arc::clone(&broker);
            let root = root.clone();
            async move { broker.serve(root, None, false, &mut s2).await }
        });
        assert_eq!(peer::read_frame::<Answer>(&mut c1).await.unwrap(), Answer::Done);
        assert_eq!(peer::read_frame::<Answer>(&mut c2).await.unwrap(), Answer::Done);

        let t3 = tokio::spawn({
            let broker = Arc::clone(&broker);
            let root = root.clone();
            async move { broker.serve(root, None, false, &mut s3).await }
        });
        match peer::read_frame::<Answer>(&mut c3).await.unwrap() {
            Answer::Refused { code, .. } => assert_eq!(code, format!("{OVERLOADED_PREFIX}share-bytes")),
            other => panic!("expected ShareBytes refusal, got {other:?}"),
        }
        t3.await.unwrap().unwrap();

        drop(c2);
        t2.await.unwrap().unwrap();
        let (mut c4, mut s4) = tokio::io::duplex(4096);
        let t4 = tokio::spawn({
            let broker = Arc::clone(&broker);
            let root = root.clone();
            async move { broker.serve(root, None, false, &mut s4).await }
        });
        assert_eq!(peer::read_frame::<Answer>(&mut c4).await.unwrap(), Answer::Done);
        drop((c1, c4));
        t1.await.unwrap().unwrap();
        t4.await.unwrap().unwrap();
        assert_eq!(tight.used_bytes(), 0);
    }

    #[test]
    fn route_tree_splits_nests_and_resets_intervals_with_distinct_rank_keys() {
        let mut routes = RouteTree::default();
        let root = FeedInterval::root(b'a');
        assert_eq!(routes.leaf_for_key(b"aa"), (root.clone(), None));
        assert_eq!(rank_key(&root), "headfeed/61");

        assert!(routes.record_split(&root, b"am".to_vec()));
        let [low, high] = root.split(b"am").unwrap();
        assert_eq!(routes.leaf_for_key(b"aa"), (low.clone(), Some(root.clone())));
        assert_eq!(routes.leaf_for_key(b"am"), (high.clone(), Some(root.clone())));
        assert_ne!(rank_key(&low), rank_key(&high));
        assert_ne!(rank_key(&low), rank_key(&root));

        assert!(routes.record_split(&low, b"af".to_vec()));
        let [ll, lh] = low.split(b"af").unwrap();
        assert_eq!(routes.leaf_for_key(b"aa"), (ll.clone(), Some(low.clone())));
        assert_eq!(routes.leaf_for_key(b"aj"), (lh.clone(), Some(low.clone())));

        let leaves = routes.leaves_for_interval(&interval(b"ag", Some(b"az")));
        assert_eq!(leaves, vec![(lh.clone(), Some(low.clone())), (high.clone(), Some(root.clone()))]);

        assert_eq!(routes.reset_interval(&lh), Some(low.clone()));
        assert_eq!(routes.leaf_for_key(b"aa"), (low.clone(), Some(root.clone())));
        assert_eq!(routes.reset_interval(&high), Some(root.clone()));
        assert_eq!(routes.leaf_for_key(b"az"), (root, None));
    }

    #[tokio::test]
    async fn hot_traffic_splits_the_broker_interval_and_partitions_notices_across_children() {
        let root = FeedInterval::root(b'a');
        let broker = Broker::with_limits(MemoryBudget::new(8 << 20), BrokerLimits {
            split_keys_per_sec: 4,
            ..BrokerLimits::default()
        }, &rtdb_testkit::TestHostClock);
        let (mut client, mut server) = tokio::io::duplex(4096);
        let task = tokio::spawn({
            let broker = Arc::clone(&broker);
            let root = root.clone();
            async move { broker.serve(root, None, true, &mut server).await }
        });
        assert_eq!(peer::read_frame::<Answer>(&mut client).await.unwrap(), Answer::Done);
        peer::write_frame(&mut client, &FeedFilterUpdate::AddRanges {
            ranges: vec![interval(b"aa", Some(b"ab"))],
        }).await.unwrap();
        peer::write_frame(&mut client, &FeedFilterUpdate::Sync { generation: 1 }).await.unwrap();
        assert_eq!(peer::read_frame::<FeedNotice>(&mut client).await.unwrap(), FeedNotice::Synced { generation: 1 });

        let hot = FeedNotice::Summary {
            keys: vec![b"aa".to_vec(), b"ab".to_vec(), b"am".to_vec(), b"az".to_vec()],
        };
        let mid = match broker.publish(&root, hot.clone(), false, true) {
            PublishOutcome::DeliveredAndSplit(mid) => mid,
            _ => panic!("expected traffic load to split the interval"),
        };
        assert!(root.split(&mid).is_some());

        // The broker closes active subscribers with a Split notice pointing at the chosen split key.
        assert_eq!(peer::read_frame::<FeedNotice>(&mut client).await.unwrap(), FeedNotice::Split { split: mid.clone() });
        task.await.unwrap().unwrap();

        // Subsequent publications and subscriptions on the parent are redirected to the children.
        assert!(matches!(broker.publish(&root, hot.clone(), false, true), PublishOutcome::Split(ref s) if *s == mid));
        let (low_notice, high_notice) = split_notice(hot, &mid);
        assert!(low_notice.is_some());
        assert!(high_notice.is_some());

        let (mut late, mut late_srv) = tokio::io::duplex(4096);
        let late_task = tokio::spawn({
            let broker = Arc::clone(&broker);
            let root = root.clone();
            async move { broker.serve(root, None, true, &mut late_srv).await }
        });
        assert_eq!(peer::read_frame::<Answer>(&mut late).await.unwrap(), Answer::FeedSplit { split: mid });
        late_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn high_subscriber_bytes_splits_the_broker_interval_by_subscriber_keys() {
        let root = FeedInterval::root(b'a');
        let stream_bytes = STREAM_BASE_BYTES + SUBSCRIBER_QUEUE_BYTES;
        let broker = Broker::with_limits(MemoryBudget::new(8 << 20), BrokerLimits {
            split_subscriber_bytes: 2 * stream_bytes + 1,
            ..BrokerLimits::default()
        }, &rtdb_testkit::TestHostClock);

        let (mut c1, mut s1) = tokio::io::duplex(4096);
        let (mut c2, mut s2) = tokio::io::duplex(4096);
        let t1 = tokio::spawn({
            let broker = Arc::clone(&broker);
            let root = root.clone();
            async move { broker.serve(root, None, true, &mut s1).await }
        });
        let t2 = tokio::spawn({
            let broker = Arc::clone(&broker);
            let root = root.clone();
            async move { broker.serve(root, None, true, &mut s2).await }
        });
        assert_eq!(peer::read_frame::<Answer>(&mut c1).await.unwrap(), Answer::Done);
        assert_eq!(peer::read_frame::<Answer>(&mut c2).await.unwrap(), Answer::Done);

        peer::write_frame(&mut c1, &FeedFilterUpdate::AddDatabases {
            databases: vec![DatabaseInterest { key: b"aa".to_vec(), database: 1_u128.to_be_bytes() }],
        }).await.unwrap();
        peer::write_frame(&mut c1, &FeedFilterUpdate::Sync { generation: 1 }).await.unwrap();
        assert_eq!(peer::read_frame::<FeedNotice>(&mut c1).await.unwrap(), FeedNotice::Synced { generation: 1 });

        peer::write_frame(&mut c2, &FeedFilterUpdate::AddDatabases {
            databases: vec![DatabaseInterest { key: b"az".to_vec(), database: 2_u128.to_be_bytes() }],
        }).await.unwrap();

        let split1 = peer::read_frame::<FeedNotice>(&mut c1).await.unwrap();
        let split2 = peer::read_frame::<FeedNotice>(&mut c2).await.unwrap();
        assert_eq!(split1, FeedNotice::Split { split: b"az".to_vec() });
        assert_eq!(split2, FeedNotice::Split { split: b"az".to_vec() });
        t1.await.unwrap().unwrap();
        t2.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn split_renewal_extends_while_hot_merges_when_cold_and_resets_stale_publishers() {
        let root = FeedInterval::root(b'a');
        let [low, _high] = root.split(b"am").unwrap();
        let broker = Broker::with_limits(MemoryBudget::new(8 << 20), BrokerLimits {
            split_lease: Duration::from_secs(30),
            merge_idle: Duration::from_secs(60),
            ..BrokerLimits::default()
        }, &rtdb_testkit::TestHostClock);

        assert!(matches!(broker.renew_split(root.clone(), b"am".to_vec(), true), RenewOutcome::Renewed));
        assert!(matches!(broker.renew_split(root.clone(), b"an".to_vec(), true), RenewOutcome::DifferentSplit(ref mid) if mid == b"am"));

        tokio::time::advance(Duration::from_secs(20)).await;
        assert!(matches!(broker.renew_split(root.clone(), b"am".to_vec(), false), RenewOutcome::Renewed));

        tokio::time::advance(Duration::from_secs(45)).await;
        assert!(matches!(broker.renew_split(root.clone(), b"am".to_vec(), false), RenewOutcome::Merged));

        let notice = FeedNotice::Changes {
            keys: vec![FeedKeyNotice { key: b"aa".to_vec(), database: 1_u128.to_be_bytes(), wake_ranges: false }],
        };
        assert!(matches!(broker.publish(&low, notice.clone(), false, false), PublishOutcome::RouteReset));
        assert!(matches!(broker.publish(&low, notice, true, false), PublishOutcome::Delivered));
    }
}
