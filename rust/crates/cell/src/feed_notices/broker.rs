use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use rtdb_budget::{
    memory::{MemoryBudget, MemoryReservation},
    runtime::HostClock,
};
use rtdb_log::{
    feed_key::{FeedInterval, MAX_FEED_KEY},
    head_feed::notifier::IntervalIndex,
};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::sync::Notify;

use crate::peer::{self, Answer, Transport};

use super::{
    CONNECTION_TIMEOUT, DatabaseInterest, FILTER_DB_BATCH, FILTER_RANGE_BATCH, FeedFilterUpdate, FeedKeyNotice,
    FeedNotice, HEARTBEAT, route::{choose_split_key, is_root_interval, valid_parent}, unavailable,
};

pub(super) const DEFAULT_BROKER_BYTES: usize = 64 << 20;
pub(super) const STREAM_BASE_BYTES: usize = 4096;
pub(super) const SUBSCRIBER_QUEUE_BYTES: usize = 16 << 10;
const SUBSCRIBER_QUEUE_CAP: usize = 64;
const SPLIT_SAMPLE: usize = 64;
const CONFIRMED_IDLE_LEASE: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug)]
pub(super) struct BrokerLimits {
    pub(super) split_keys_per_sec: usize,
    pub(super) split_subscriber_bytes: usize,
    pub(super) split_lease: Duration,
    pub(super) merge_idle: Duration,
}

impl Default for BrokerLimits {
    fn default() -> Self {
        Self {
            split_keys_per_sec: 512,
            split_subscriber_bytes: 2 << 20,
            split_lease: Duration::from_secs(60),
            merge_idle: Duration::from_secs(120),
        }
    }
}

pub(super) struct Broker {
    memory: Arc<MemoryBudget>,
    limits: BrokerLimits,
    clock: &'static dyn HostClock,
    next_subscriber: AtomicU64,
    shards: Mutex<BTreeMap<FeedInterval, BrokerShard>>,
}

struct BrokerShard {
    interval: FeedInterval,
    parent: Option<(FeedInterval, Vec<u8>)>,
    split: Option<SplitState>,
    subscribers: HashMap<u64, SubscriberEntry>,
    ranges: IntervalIndex,
    databases: HashMap<[u8; 16], HashMap<u64, Vec<u8>>>,
    subscriber_bytes: usize,
    traffic: TrafficWindow,
    last_activity: Instant,
    confirmed_until: Option<Instant>,
}

struct SplitState {
    mid: Vec<u8>,
    expires_at: Instant,
    hot_at: Instant,
}

struct TrafficWindow {
    started_at: Instant,
    keys: usize,
    recent_peak: usize,
    samples: BTreeSet<Vec<u8>>,
}

impl TrafficWindow {
    fn new(now: Instant) -> Self {
        Self { started_at: now, keys: 0, recent_peak: 0, samples: BTreeSet::new() }
    }

    fn record<'a>(&mut self, now: Instant, keys: impl IntoIterator<Item = &'a [u8]>) {
        if now.saturating_duration_since(self.started_at) >= Duration::from_secs(1) {
            self.recent_peak = self.keys;
            self.started_at = now;
            self.keys = 0;
            self.samples.clear();
        }
        for key in keys {
            self.keys = self.keys.saturating_add(1);
            if self.samples.len() < SPLIT_SAMPLE {
                self.samples.insert(key.to_vec());
            }
        }
        self.recent_peak = self.recent_peak.max(self.keys);
    }
}

struct SubscriberEntry {
    mailbox: Arc<SubscriberMailbox>,
    ranges: HashMap<FeedInterval, (usize, Arc<MemoryReservation>)>,
    databases: HashMap<DatabaseInterest, Arc<MemoryReservation>>,
    next_ordinal: usize,
    bytes: usize,
    _base: Arc<MemoryReservation>,
}

pub(super) struct SubscriberMailbox {
    queue: Mutex<MailboxState>,
    notify: Notify,
}

#[derive(Default)]
struct MailboxState {
    notices: VecDeque<FeedNotice>,
    queued_bytes: usize,
    lagged: bool,
    pending_sync: Option<u64>,
    closed: Option<CloseReason>,
}

#[derive(Clone)]
enum CloseReason {
    Split(Vec<u8>),
    Reset,
}

pub(super) enum MailboxEvent {
    Notice(FeedNotice),
    Close(FeedNotice),
}

impl SubscriberMailbox {
    fn new() -> Arc<Self> {
        Arc::new(Self { queue: Mutex::default(), notify: Notify::new() })
    }

    fn push(&self, notice: FeedNotice) {
        let mut state = self.queue.lock().unwrap();
        if state.closed.is_some() { return; }
        if matches!(notice, FeedNotice::Recheck) {
            state.notices.clear();
            state.queued_bytes = 0;
            state.lagged = true;
            drop(state);
            self.notify.notify_one();
            return;
        }
        if state.lagged { return; }
        let bytes = notice_bytes(&notice);
        if state.notices.len() >= SUBSCRIBER_QUEUE_CAP || state.queued_bytes.saturating_add(bytes) > SUBSCRIBER_QUEUE_BYTES {
            state.notices.clear();
            state.queued_bytes = 0;
            state.lagged = true;
        } else {
            state.queued_bytes += bytes;
            state.notices.push_back(notice);
        }
        drop(state);
        self.notify.notify_one();
    }

    fn push_synced(&self, generation: u64) {
        let mut state = self.queue.lock().unwrap();
        if state.closed.is_some() { return; }
        state.pending_sync = Some(state.pending_sync.map_or(generation, |prev| prev.max(generation)));
        drop(state);
        self.notify.notify_one();
    }

    fn close_with(&self, reason: CloseReason) {
        let mut state = self.queue.lock().unwrap();
        state.notices.clear();
        state.queued_bytes = 0;
        state.lagged = false;
        state.pending_sync = None;
        state.closed = Some(reason);
        drop(state);
        self.notify.notify_one();
    }

    pub(super) async fn next(&self, heartbeat: Duration) -> MailboxEvent {
        loop {
            let notified = self.notify.notified();
            {
                let mut state = self.queue.lock().unwrap();
                if let Some(reason) = state.closed.take() {
                    let final_notice = match reason {
                        CloseReason::Split(split) => FeedNotice::Split { split },
                        CloseReason::Reset => FeedNotice::Reset,
                    };
                    return MailboxEvent::Close(final_notice);
                }
                if let Some(generation) = state.pending_sync.take() {
                    return MailboxEvent::Notice(FeedNotice::Synced { generation });
                }
                if state.lagged {
                    state.lagged = false;
                    return MailboxEvent::Notice(FeedNotice::Recheck);
                }
                if let Some(notice) = state.notices.pop_front() {
                    state.queued_bytes = state.queued_bytes.saturating_sub(notice_bytes(&notice));
                    return MailboxEvent::Notice(notice);
                }
            }
            if tokio::time::timeout(heartbeat, notified).await.is_err() {
                return MailboxEvent::Notice(FeedNotice::Heartbeat);
            }
        }
    }
}

pub(super) struct SubscriberHandle {
    broker: Arc<Broker>,
    interval: FeedInterval,
    id: u64,
    pub(super) mailbox: Arc<SubscriberMailbox>,
}

impl SubscriberHandle {
    pub(super) fn id(&self) -> u64 { self.id }
}

impl Drop for SubscriberHandle {
    fn drop(&mut self) {
        self.broker.unsubscribe(&self.interval, self.id);
    }
}

pub(super) enum SubscribeResult {
    Admitted(SubscriberHandle),
    Split { mid: Vec<u8>, initiated: bool },
    Overloaded,
    Invalid,
}

pub(super) enum UpdateOutcome {
    Applied,
    Split(Vec<u8>),
    Overloaded,
    Invalid,
}

pub(super) enum PublishOutcome {
    Delivered,
    DeliveredAndSplit(Vec<u8>),
    Split(Vec<u8>),
    RouteReset,
    Invalid,
}

pub(super) enum RenewOutcome {
    Renewed,
    DifferentSplit(Vec<u8>),
    Merged,
    Invalid,
}

pub(super) struct ChildRenewal {
    pub(super) child: FeedInterval,
    pub(super) parent: FeedInterval,
    pub(super) split: Vec<u8>,
    pub(super) hot: bool,
}

impl BrokerShard {
    fn new(interval: FeedInterval, parent: Option<(FeedInterval, Vec<u8>)>, now: Instant) -> Self {
        Self {
            interval,
            parent,
            split: None,
            subscribers: HashMap::new(),
            ranges: IntervalIndex::default(),
            databases: HashMap::new(),
            subscriber_bytes: 0,
            traffic: TrafficWindow::new(now),
            last_activity: now,
            confirmed_until: None,
        }
    }

    fn is_hot(&self, limits: &BrokerLimits, now: Instant) -> bool {
        if self.split.is_some() { return true; }
        let traffic_hot = now.saturating_duration_since(self.traffic.started_at) < Duration::from_secs(5)
            && self.traffic.recent_peak >= (limits.split_keys_per_sec / 4).max(1);
        let bytes_hot = self.subscriber_bytes >= (limits.split_subscriber_bytes / 4).max(1);
        traffic_hot || bytes_hot
    }

    fn sample_subscriber_keys(&self) -> Vec<Vec<u8>> {
        let mut keys = Vec::new();
        for subscriber in self.subscribers.values().take(SPLIT_SAMPLE) {
            if let Some(db) = subscriber.databases.keys().next() {
                keys.push(db.key.clone());
            } else if let Some(range) = subscriber.ranges.keys().next() {
                if range.start > self.interval.start {
                    keys.push(range.start.clone());
                } else if let Some(end) = &range.end
                    && self.interval.end.as_ref().is_none_or(|limit| end < limit)
                {
                    keys.push(end.clone());
                }
            }
            if keys.len() >= SPLIT_SAMPLE { break; }
        }
        keys
    }

    fn apply_split(&mut self, mid: Vec<u8>, now: Instant, limits: &BrokerLimits) -> Vec<Arc<SubscriberMailbox>> {
        self.split = Some(SplitState {
            mid,
            expires_at: now + limits.split_lease,
            hot_at: now,
        });
        self.ranges = IntervalIndex::default();
        self.databases.clear();
        self.subscriber_bytes = 0;
        self.subscribers.drain().map(|(_, sub)| sub.mailbox).collect()
    }
}

impl Broker {
    pub(super) fn new(memory: Arc<MemoryBudget>, clock: &'static dyn HostClock) -> Arc<Self> {
        Self::with_limits(memory, BrokerLimits::default(), clock)
    }

    pub(super) fn with_limits(
        memory: Arc<MemoryBudget>,
        limits: BrokerLimits,
        clock: &'static dyn HostClock,
    ) -> Arc<Self> {
        Arc::new(Self {
            memory,
            limits,
            clock,
            next_subscriber: AtomicU64::new(1),
            shards: Mutex::default(),
        })
    }

    pub(super) fn limits(&self) -> BrokerLimits { self.limits }

    pub(super) fn subscribe(
        self: &Arc<Self>,
        interval: FeedInterval,
        parent: Option<FeedInterval>,
        allow_split: bool,
    ) -> SubscribeResult {
        let Some(parent_link) = validate_interval_and_parent(&interval, parent) else {
            return SubscribeResult::Invalid;
        };
        let now = self.clock.runtime_now();
        let base_bytes = STREAM_BASE_BYTES + SUBSCRIBER_QUEUE_BYTES;
        let mut shards = self.shards.lock().unwrap();
        if let Some(shard) = shards.get_mut(&interval)
            && let Some(split) = &shard.split
        {
            if now < split.expires_at {
                return SubscribeResult::Split { mid: split.mid.clone(), initiated: false };
            }
            shard.split = None;
        }
        let base_lease = match self.memory.try_reserve(base_bytes) {
            Some(lease) => lease,
            None => {
                if allow_split
                    && let Some(shard) = shards.get_mut(&interval)
                    && let Some(mid) = choose_split_key(&interval, shard.sample_subscriber_keys())
                        .or_else(|| choose_split_key(&interval, shard.traffic.samples.iter().cloned()))
                {
                    let mailboxes = shard.apply_split(mid.clone(), now, &self.limits);
                    drop(shards);
                    for mailbox in mailboxes { mailbox.close_with(CloseReason::Split(mid.clone())); }
                    return SubscribeResult::Split { mid, initiated: true };
                }
                return SubscribeResult::Overloaded;
            }
        };
        let shard = shards.entry(interval.clone())
            .or_insert_with(|| BrokerShard::new(interval.clone(), parent_link.clone(), now));
        if shard.parent.is_none() { shard.parent = parent_link; }
        shard.last_activity = now;
        let id = self.next_subscriber.fetch_add(1, Ordering::Relaxed);
        let mailbox = SubscriberMailbox::new();
        shard.subscriber_bytes = shard.subscriber_bytes.saturating_add(base_bytes);
        shard.subscribers.insert(id, SubscriberEntry {
            mailbox: Arc::clone(&mailbox),
            ranges: HashMap::new(),
            databases: HashMap::new(),
            next_ordinal: 0,
            bytes: base_bytes,
            _base: base_lease,
        });
        SubscribeResult::Admitted(SubscriberHandle { broker: Arc::clone(self), interval, id, mailbox })
    }

    fn unsubscribe(&self, interval: &FeedInterval, id: u64) {
        let mut shards = self.shards.lock().unwrap();
        let Some(shard) = shards.get_mut(interval) else { return };
        let Some(sub) = shard.subscribers.remove(&id) else { return };
        shard.subscriber_bytes = shard.subscriber_bytes.saturating_sub(sub.bytes);
        for (range, (ordinal, _)) in sub.ranges {
            shard.ranges.remove(id, ordinal, &range);
        }
        for db in sub.databases.keys() {
            if let Some(subs) = shard.databases.get_mut(&db.database) {
                subs.remove(&id);
                if subs.is_empty() { shard.databases.remove(&db.database); }
            }
        }
    }

    pub(super) fn apply_update(
        &self,
        interval: &FeedInterval,
        id: u64,
        update: FeedFilterUpdate,
        allow_split: bool,
    ) -> UpdateOutcome {
        let now = self.clock.runtime_now();
        let mut split_notify = None;
        let outcome = {
            let mut shards = self.shards.lock().unwrap();
            let Some(shard) = shards.get_mut(interval) else { return UpdateOutcome::Invalid };
            if let Some(split) = &shard.split && now < split.expires_at {
                return UpdateOutcome::Split(split.mid.clone());
            }
            if !shard.subscribers.contains_key(&id) { return UpdateOutcome::Invalid; }
            shard.last_activity = now;
            match update {
                FeedFilterUpdate::AddRanges { ranges } => {
                    if ranges.is_empty() || ranges.len() > FILTER_RANGE_BATCH
                        || !ranges.iter().all(|range| range.valid() && interval.covers(range))
                    {
                        return UpdateOutcome::Invalid;
                    }
                    let mut charged = 0usize;
                    let mut overload = false;
                    {
                        let sub = shard.subscribers.get_mut(&id).unwrap();
                        for range in ranges {
                            if sub.ranges.contains_key(&range) { continue; }
                            let bytes = range_entry_bytes(&range);
                            let Some(lease) = self.memory.try_reserve(bytes) else {
                                overload = true;
                                break;
                            };
                            let ordinal = sub.next_ordinal;
                            sub.next_ordinal += 1;
                            shard.ranges.insert(id, ordinal, &range);
                            sub.ranges.insert(range, (ordinal, lease));
                            sub.bytes = sub.bytes.saturating_add(bytes);
                            charged = charged.saturating_add(bytes);
                        }
                    }
                    shard.subscriber_bytes = shard.subscriber_bytes.saturating_add(charged);
                    if overload || (allow_split && shard.subscriber_bytes >= self.limits.split_subscriber_bytes) {
                        if allow_split
                            && let Some(mid) = choose_split_key(interval, shard.sample_subscriber_keys())
                                .or_else(|| choose_split_key(interval, shard.traffic.samples.iter().cloned()))
                        {
                            let mailboxes = shard.apply_split(mid.clone(), now, &self.limits);
                            split_notify = Some((mid.clone(), mailboxes));
                            UpdateOutcome::Split(mid)
                        } else if overload {
                            UpdateOutcome::Overloaded
                        } else {
                            UpdateOutcome::Applied
                        }
                    } else {
                        UpdateOutcome::Applied
                    }
                }
                FeedFilterUpdate::RemoveRanges { ranges } => {
                    if ranges.is_empty() || ranges.len() > FILTER_RANGE_BATCH
                        || !ranges.iter().all(|range| range.valid() && interval.covers(range))
                    {
                        return UpdateOutcome::Invalid;
                    }
                    let mut freed = 0usize;
                    {
                        let sub = shard.subscribers.get_mut(&id).unwrap();
                        for range in ranges {
                            if let Some((ordinal, _lease)) = sub.ranges.remove(&range) {
                                shard.ranges.remove(id, ordinal, &range);
                                let bytes = range_entry_bytes(&range);
                                sub.bytes = sub.bytes.saturating_sub(bytes);
                                freed = freed.saturating_add(bytes);
                            }
                        }
                    }
                    shard.subscriber_bytes = shard.subscriber_bytes.saturating_sub(freed);
                    UpdateOutcome::Applied
                }
                FeedFilterUpdate::AddDatabases { databases } => {
                    if databases.is_empty() || databases.len() > FILTER_DB_BATCH
                        || !databases.iter().all(|db| db.key.len() <= MAX_FEED_KEY && interval.contains(&db.key))
                    {
                        return UpdateOutcome::Invalid;
                    }
                    let mut charged = 0usize;
                    let mut overload = false;
                    {
                        let sub = shard.subscribers.get_mut(&id).unwrap();
                        for db in databases {
                            if sub.databases.contains_key(&db) { continue; }
                            let bytes = database_entry_bytes(&db);
                            let Some(lease) = self.memory.try_reserve(bytes) else {
                                overload = true;
                                break;
                            };
                            shard.databases.entry(db.database).or_default().insert(id, db.key.clone());
                            sub.databases.insert(db, lease);
                            sub.bytes = sub.bytes.saturating_add(bytes);
                            charged = charged.saturating_add(bytes);
                        }
                    }
                    shard.subscriber_bytes = shard.subscriber_bytes.saturating_add(charged);
                    if overload || (allow_split && shard.subscriber_bytes >= self.limits.split_subscriber_bytes) {
                        if allow_split
                            && let Some(mid) = choose_split_key(interval, shard.sample_subscriber_keys())
                                .or_else(|| choose_split_key(interval, shard.traffic.samples.iter().cloned()))
                        {
                            let mailboxes = shard.apply_split(mid.clone(), now, &self.limits);
                            split_notify = Some((mid.clone(), mailboxes));
                            UpdateOutcome::Split(mid)
                        } else if overload {
                            UpdateOutcome::Overloaded
                        } else {
                            UpdateOutcome::Applied
                        }
                    } else {
                        UpdateOutcome::Applied
                    }
                }
                FeedFilterUpdate::RemoveDatabases { databases } => {
                    if databases.is_empty() || databases.len() > FILTER_DB_BATCH
                        || !databases.iter().all(|db| db.key.len() <= MAX_FEED_KEY && interval.contains(&db.key))
                    {
                        return UpdateOutcome::Invalid;
                    }
                    let mut freed = 0usize;
                    {
                        let sub = shard.subscribers.get_mut(&id).unwrap();
                        for db in databases {
                            if sub.databases.remove(&db).is_some() {
                                if let Some(subs) = shard.databases.get_mut(&db.database) {
                                    subs.remove(&id);
                                    if subs.is_empty() { shard.databases.remove(&db.database); }
                                }
                                let bytes = database_entry_bytes(&db);
                                sub.bytes = sub.bytes.saturating_sub(bytes);
                                freed = freed.saturating_add(bytes);
                            }
                        }
                    }
                    shard.subscriber_bytes = shard.subscriber_bytes.saturating_sub(freed);
                    UpdateOutcome::Applied
                }
                FeedFilterUpdate::Sync { generation } => {
                    shard.subscribers.get(&id).unwrap().mailbox.push_synced(generation);
                    UpdateOutcome::Applied
                }
            }
        };
        if let Some((mid, mailboxes)) = split_notify {
            for mailbox in mailboxes { mailbox.close_with(CloseReason::Split(mid.clone())); }
        }
        outcome
    }

    pub(super) fn publish(
        &self,
        interval: &FeedInterval,
        notice: FeedNotice,
        confirmed: bool,
        allow_split: bool,
    ) -> PublishOutcome {
        if interval.root_byte().is_none() || !notice.valid_publication(interval) {
            return PublishOutcome::Invalid;
        }
        let now = self.clock.runtime_now();
        let mut deliveries: Vec<(Arc<SubscriberMailbox>, FeedNotice)> = Vec::new();
        let mut split_notify: Option<(Vec<u8>, Vec<Arc<SubscriberMailbox>>)> = None;
        let outcome = {
            let mut shards = self.shards.lock().unwrap();
            let is_root = is_root_interval(interval);
            if !is_root {
                let active = shards.get(interval).is_some_and(|shard| {
                    !shard.subscribers.is_empty()
                        || shard.split.as_ref().is_some_and(|split| now < split.expires_at)
                        || shard.confirmed_until.is_some_and(|until| now < until)
                });
                if !active {
                    if !confirmed { return PublishOutcome::RouteReset; }
                    let shard = shards.entry(interval.clone())
                        .or_insert_with(|| BrokerShard::new(interval.clone(), None, now));
                    shard.confirmed_until = Some(now + CONFIRMED_IDLE_LEASE);
                    shard.last_activity = now;
                    return PublishOutcome::Delivered;
                }
            }
            let shard = shards.entry(interval.clone())
                .or_insert_with(|| BrokerShard::new(interval.clone(), None, now));
            if let Some(split) = &shard.split {
                if now < split.expires_at {
                    return PublishOutcome::Split(split.mid.clone());
                }
                shard.split = None;
            }
            if confirmed {
                shard.confirmed_until = Some(now + CONFIRMED_IDLE_LEASE);
            }
            shard.last_activity = now;
            match notice {
                FeedNotice::Changes { keys } => {
                    shard.traffic.record(now, keys.iter().map(|entry| entry.key.as_slice()));
                    let mut per_sub: HashMap<u64, Vec<FeedKeyNotice>> = HashMap::new();
                    for entry in keys {
                        let mut matched = HashSet::new();
                        if let Some(subs) = shard.databases.get(&entry.database) {
                            matched.extend(subs.keys().copied());
                        }
                        if entry.wake_ranges {
                            shard.ranges.visit_matching(&entry.key, |sub_id| { matched.insert(sub_id); });
                        }
                        for sub_id in matched {
                            per_sub.entry(sub_id).or_default().push(entry.clone());
                        }
                    }
                    for (sub_id, matched_keys) in per_sub {
                        if let Some(sub) = shard.subscribers.get(&sub_id) {
                            deliveries.push((Arc::clone(&sub.mailbox), FeedNotice::Changes { keys: matched_keys }));
                        }
                    }
                }
                FeedNotice::Summary { keys } => {
                    shard.traffic.record(now, keys.iter().map(Vec::as_slice));
                    if keys.is_empty() {
                        let mut matched = HashSet::new();
                        shard.ranges.visit_all(|sub_id| { matched.insert(sub_id); });
                        for sub_id in matched {
                            if let Some(sub) = shard.subscribers.get(&sub_id) {
                                deliveries.push((Arc::clone(&sub.mailbox), FeedNotice::Summary { keys: Vec::new() }));
                            }
                        }
                    } else {
                        let mut per_sub: HashMap<u64, Vec<Vec<u8>>> = HashMap::new();
                        for key in keys {
                            let mut matched = HashSet::new();
                            shard.ranges.visit_matching(&key, |sub_id| { matched.insert(sub_id); });
                            for sub_id in matched {
                                per_sub.entry(sub_id).or_default().push(key.clone());
                            }
                        }
                        for (sub_id, matched_keys) in per_sub {
                            if let Some(sub) = shard.subscribers.get(&sub_id) {
                                deliveries.push((Arc::clone(&sub.mailbox), FeedNotice::Summary { keys: matched_keys }));
                            }
                        }
                    }
                }
                FeedNotice::Recheck => {
                    for sub in shard.subscribers.values() {
                        deliveries.push((Arc::clone(&sub.mailbox), FeedNotice::Recheck));
                    }
                }
                FeedNotice::Heartbeat | FeedNotice::Synced { .. } | FeedNotice::Split { .. } | FeedNotice::Reset => {
                    return PublishOutcome::Invalid;
                }
            }
            if allow_split && shard.traffic.keys >= self.limits.split_keys_per_sec
                && let Some(mid) = choose_split_key(interval, shard.traffic.samples.iter().cloned())
            {
                let mailboxes = shard.apply_split(mid.clone(), now, &self.limits);
                split_notify = Some((mid.clone(), mailboxes));
                PublishOutcome::DeliveredAndSplit(mid)
            } else {
                PublishOutcome::Delivered
            }
        };
        for (mailbox, filtered) in deliveries { mailbox.push(filtered); }
        if let Some((mid, mailboxes)) = split_notify {
            for mailbox in mailboxes { mailbox.close_with(CloseReason::Split(mid.clone())); }
        }
        outcome
    }

    pub(super) fn renew_split(&self, parent: FeedInterval, split: Vec<u8>, hot: bool) -> RenewOutcome {
        if parent.root_byte().is_none() || parent.split(&split).is_none() {
            return RenewOutcome::Invalid;
        }
        let now = self.clock.runtime_now();
        let mut split_notify = None;
        let outcome = {
            let mut shards = self.shards.lock().unwrap();
            let shard = shards.entry(parent.clone())
                .or_insert_with(|| BrokerShard::new(parent, None, now));
            shard.last_activity = now;
            if let Some(existing) = &mut shard.split && now < existing.expires_at {
                if existing.mid != split {
                    return RenewOutcome::DifferentSplit(existing.mid.clone());
                }
                if hot {
                    existing.hot_at = now;
                    existing.expires_at = now + self.limits.split_lease;
                    return RenewOutcome::Renewed;
                }
                if now.saturating_duration_since(existing.hot_at) >= self.limits.merge_idle {
                    shard.split = None;
                    return RenewOutcome::Merged;
                }
                existing.expires_at = now + self.limits.split_lease;
                return RenewOutcome::Renewed;
            }
            let mailboxes = shard.apply_split(split.clone(), now, &self.limits);
            split_notify = Some((split, mailboxes));
            RenewOutcome::Renewed
        };
        if let Some((mid, mailboxes)) = split_notify {
            for mailbox in mailboxes { mailbox.close_with(CloseReason::Split(mid.clone())); }
        }
        outcome
    }

    pub(super) fn reset_shard(&self, interval: &FeedInterval) {
        let mailboxes: Vec<_> = {
            let mut shards = self.shards.lock().unwrap();
            let Some(mut shard) = shards.remove(interval) else { return };
            shard.subscribers.drain().map(|(_, sub)| sub.mailbox).collect()
        };
        for mailbox in mailboxes { mailbox.close_with(CloseReason::Reset); }
    }

    pub(super) fn maintenance_tick(&self) -> Vec<ChildRenewal> {
        let now = self.clock.runtime_now();
        let mut shards = self.shards.lock().unwrap();
        let mut renewals = Vec::new();
        shards.retain(|_, shard| {
            if let Some(split) = &shard.split && now >= split.expires_at {
                shard.split = None;
            }
            let active = !shard.subscribers.is_empty() || shard.split.is_some();
            if active
                && let Some((parent, split)) = &shard.parent
            {
                renewals.push(ChildRenewal {
                    child: shard.interval.clone(),
                    parent: parent.clone(),
                    split: split.clone(),
                    hot: shard.is_hot(&self.limits, now),
                });
            }
            active
                || now.saturating_duration_since(shard.last_activity) < self.limits.split_lease
                || shard.confirmed_until.is_some_and(|until| now < until)
        });
        renewals
    }

    pub(super) async fn serve<T: Transport + ?Sized>(
        self: &Arc<Self>,
        interval: FeedInterval,
        parent: Option<FeedInterval>,
        allow_split: bool,
        mut stream: &mut T,
    ) -> Result<Option<Vec<u8>>> {
        let handle = match self.subscribe(interval.clone(), parent, allow_split) {
            SubscribeResult::Admitted(handle) => handle,
            SubscribeResult::Split { mid, initiated } => {
                peer::write_frame(&mut stream, &Answer::FeedSplit { split: mid.clone() }).await?;
                return Ok(initiated.then_some(mid));
            }
            SubscribeResult::Overloaded => {
                let overload = Anomaly::new(AnomalyCategory::Busy, "rtdb/overloaded-share-bytes", "the share's byte limit is reached; retry");
                peer::write_frame(&mut stream, &Answer::refused(&overload)).await?;
                return Ok(None);
            }
            SubscribeResult::Invalid => {
                peer::write_frame(&mut stream, &Answer::refused(&unavailable())).await?;
                return Ok(None);
            }
        };
        peer::write_frame(&mut stream, &Answer::Done).await?;
        let (mut reader, mut writer) = tokio::io::split(stream);
        let sub_id = handle.id();
        let mailbox = Arc::clone(&handle.mailbox);
        let triggered_split = Mutex::new(None::<Vec<u8>>);
        let read_loop = async {
            loop {
                let update: FeedFilterUpdate = match peer::read_frame(&mut reader).await {
                    Ok(update) => update,
                    Err(_) => return Ok::<(), Anomaly>(()),
                };
                match self.apply_update(&interval, sub_id, update, allow_split) {
                    UpdateOutcome::Applied => {}
                    UpdateOutcome::Split(mid) => {
                        *triggered_split.lock().unwrap() = Some(mid);
                        // Let write_loop deliver the Split close notice and finish cleanly.
                        std::future::pending::<()>().await;
                    }
                    UpdateOutcome::Overloaded | UpdateOutcome::Invalid => return Ok(()),
                }
            }
        };
        let write_loop = async {
            loop {
                match mailbox.next(HEARTBEAT).await {
                    MailboxEvent::Notice(notice) => {
                        tokio::time::timeout(CONNECTION_TIMEOUT, peer::write_frame(&mut writer, &notice)).await
                            .map_err(|_| unavailable())??;
                    }
                    MailboxEvent::Close(final_notice) => {
                        let _ = tokio::time::timeout(CONNECTION_TIMEOUT, peer::write_frame(&mut writer, &final_notice)).await;
                        return Ok::<(), Anomaly>(());
                    }
                }
            }
        };
        tokio::select! {
            read_result = read_loop => read_result?,
            write_result = write_loop => write_result?,
        }
        Ok(triggered_split.into_inner().unwrap())
    }
}

fn validate_interval_and_parent(
    interval: &FeedInterval,
    parent: Option<FeedInterval>,
) -> Option<Option<(FeedInterval, Vec<u8>)>> {
    interval.root_byte()?;
    match parent {
        None => is_root_interval(interval).then_some(None),
        Some(parent) => valid_parent(&parent, interval).map(|mid| Some((parent, mid))),
    }
}

pub(super) fn range_entry_bytes(range: &FeedInterval) -> usize {
    std::mem::size_of::<FeedInterval>()
        + range.start.len()
        + range.end.as_ref().map_or(0, Vec::len)
        + 128
}

pub(super) fn database_entry_bytes(db: &DatabaseInterest) -> usize {
    std::mem::size_of::<DatabaseInterest>() + db.key.len() + 64
}

fn notice_bytes(notice: &FeedNotice) -> usize {
    match notice {
        FeedNotice::Changes { keys } => std::mem::size_of::<FeedNotice>()
            + keys.iter().map(|entry| std::mem::size_of::<FeedKeyNotice>() + entry.key.len()).sum::<usize>(),
        FeedNotice::Summary { keys } => std::mem::size_of::<FeedNotice>()
            + keys.iter().map(|key| std::mem::size_of::<Vec<u8>>() + key.len()).sum::<usize>(),
        FeedNotice::Split { split } => std::mem::size_of::<FeedNotice>() + split.len(),
        FeedNotice::Recheck | FeedNotice::Heartbeat | FeedNotice::Synced { .. } | FeedNotice::Reset => {
            std::mem::size_of::<FeedNotice>()
        }
    }
}
