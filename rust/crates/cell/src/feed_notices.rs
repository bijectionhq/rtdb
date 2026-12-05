use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::{StreamExt, stream};
use logkeeper_contract::PoolId;
use rtdb_identity::{Certified, Clock, NodeIdentity};
use rtdb_log::head_feed::{HeadFeed, notifier::{FeedNotifier, NoticeRelay}};
use rtdb_store::directory::{NodeId, Pool};
use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_budget::runtime::HostClock, rtdb_log::feed_key::MAX_FEED_KEY};
use serde::{Deserialize, Serialize};
use tokio::{
    io::AsyncReadExt,
    sync::{Notify, Semaphore, broadcast, watch},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

use crate::{membership::Membership, peer::{self, Answer, Dialer, Request, Transport}, rank::Candidate};

const CONNECTION_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY: Duration = Duration::from_secs(1);
const HEARTBEAT: Duration = Duration::from_secs(5);
const BROKERS: usize = 2;
const BATCH: usize = 128;
const MAX_PENDING: usize = 256 * 64;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FeedKeyNotice {
    key: Vec<u8>,
    database: [u8; 16],
    wake_ranges: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum FeedNotice {
    Changes { keys: Vec<FeedKeyNotice> },
    Summary { keys: Vec<Vec<u8>> },
    Recheck,
    Heartbeat,
}

impl FeedNotice {
    pub(crate) fn valid_publication(&self, shard: u8) -> bool {
        let in_shard = |key: &[u8]| key.len() <= MAX_FEED_KEY && key.first().copied().unwrap_or_default() == shard;
        match self {
            Self::Changes { keys } => !keys.is_empty() && keys.len() <= BATCH
                && keys.iter().all(|notice| in_shard(&notice.key)),
            Self::Summary { keys } => keys.len() <= BATCH && keys.iter().all(|key| in_shard(key)),
            Self::Recheck => true,
            Self::Heartbeat => false,
        }
    }

    fn wake(&self, notifier: &FeedNotifier, pool: &PoolId, shard: u8) {
        match self {
            Self::Changes { keys } => {
                for notice in keys {
                    notifier.wake_key(pool, shard, &notice.key, u128::from_be_bytes(notice.database), notice.wake_ranges);
                }
            }
            Self::Summary { keys } => notifier.wake_summary(pool, shard, keys.iter().map(Vec::as_slice)),
            Self::Recheck => notifier.wake_shard(pool, shard),
            Self::Heartbeat => {}
        }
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
    fn into_notices(self) -> Vec<FeedNotice> {
        fn batches<T>(items: impl IntoIterator<Item = T>) -> impl Iterator<Item = Vec<T>> {
            let mut items = items.into_iter();
            std::iter::from_fn(move || {
                let batch: Vec<_> = items.by_ref().take(BATCH).collect();
                (!batch.is_empty()).then_some(batch)
            })
        }

        match self {
            Self::Changes { keys, summary } => {
                let mut notices: Vec<_> = batches(keys.into_values()).map(|keys| FeedNotice::Changes { keys }).collect();
                if let Some(keys) = summary {
                    if keys.is_empty() {
                        notices.push(FeedNotice::Summary { keys: Vec::new() });
                    } else {
                        notices.extend(batches(keys).map(|keys| FeedNotice::Summary { keys }));
                    }
                }
                notices
            }
            Self::Recheck => vec![FeedNotice::Recheck],
        }
    }
}

struct Pending {
    pool: PoolId,
    interested: watch::Sender<[bool; 256]>,
    outbound: Mutex<BTreeMap<u8, PendingShard>>,
    ready: Notify,
}

impl Pending {
    fn retry(&self, shard: u8) {
        self.outbound.lock().unwrap().insert(shard, PendingShard::Recheck);
        self.ready.notify_one();
    }
}

impl NoticeRelay for Pending {
    fn interest(&self, pool: &PoolId, shard: u8, watching: bool) {
        if *pool == self.pool {
            self.interested.send_modify(|shards| shards[shard as usize] = watching);
        }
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


struct Broker {
    subscribers: [broadcast::Sender<FeedNotice>; 256],
    streams: Semaphore,
}

impl Broker {
    fn new() -> Self {
        Self {
            subscribers: std::array::from_fn(|_| broadcast::channel(16).0),
            streams: Semaphore::new(2048),
        }
    }

    fn send(&self, shard: u8, notice: FeedNotice) {
        let _ = self.subscribers[shard as usize].send(notice);
    }

    async fn serve(&self, shard: u8, mut stream: &mut dyn Transport) -> Result<()> {
        let Ok(_permit) = self.streams.try_acquire() else {
            let overload = Anomaly::overloaded(rtdb_value::error::OverloadCause::ShareStreams);
            peer::write_frame(&mut stream, &Answer::refused(&overload)).await?;
            return Ok(());
        };
        let mut notices = self.subscribers[shard as usize].subscribe();
        peer::write_frame(&mut stream, &Answer::Done).await?;
        loop {
            let notice = tokio::select! {
                _ = stream.read_u8() => return Ok(()),
                notice = tokio::time::timeout(HEARTBEAT, notices.recv()) => match notice {
                    Ok(Ok(notice)) => notice,
                    Ok(Err(broadcast::error::RecvError::Lagged(_))) => FeedNotice::Recheck,
                    Ok(Err(broadcast::error::RecvError::Closed)) => return Ok(()),
                    Err(_) => FeedNotice::Heartbeat,
                },
            };
            tokio::time::timeout(CONNECTION_TIMEOUT, peer::write_frame(&mut stream, &notice)).await
                .map_err(|_| unavailable())??;
        }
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
    broker: Broker,
    membership: Arc<Membership>,
    dialer: Dialer,
    clock: &'static dyn HostClock,
}

impl PeerNotices {
    pub fn new(
        pool: Pool, feed: &HeadFeed, membership: Arc<Membership>, identity: NodeIdentity, clock: &'static dyn HostClock,
    ) -> Result<Arc<Self>> {
        let pending = Arc::new(Pending {
            pool: crate::pool_id(&pool)?, interested: watch::channel([false; 256]).0,
            outbound: Mutex::default(), ready: Notify::new(),
        });
        let node = NodeId::new(identity.node().to_string());
        let dialer = Dialer::new(identity, CONNECTION_TIMEOUT, Arc::new(clock))?;
        let notices = Arc::new(Self {
            pool, node, notifier: Arc::clone(feed.notifier()), pending,
            broker: Broker::new(), membership, dialer, clock,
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

    pub async fn watch_shard(&self, peer: &Certified, shard: u8, mut stream: Box<dyn Transport>) {
        if !self.is_member(peer) {
            let _ = peer::write_frame(&mut stream, &Answer::refused(&unavailable())).await;
            return;
        }
        let _ = self.broker.serve(shard, stream.as_mut()).await;
    }

    pub fn wake_shard(&self, peer: &Certified, shard: u8, notice: FeedNotice) -> Answer {
        if !self.is_member(peer) || !notice.valid_publication(shard) {
            return Answer::refused(&unavailable());
        }
        self.broker.send(shard, notice);
        Answer::Done
    }

    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        cancellation.run_until_cancelled(async {
            tokio::join!(self.distribute(), self.follow_shards());
        }).await;
    }

    fn brokers(&self, shard: u8) -> Vec<Candidate> {
        self.membership.pool(&self.pool).map_or_else(Vec::new, |view| {
            view.affinity_rank(&format!("headfeed/{shard:02x}"), self.clock.unix_millis()).into_iter().take(BROKERS).collect()
        })
    }

    async fn distribute(&self) {
        loop {
            self.pending.ready.notified().await;
            let batch = std::mem::take(&mut *self.pending.outbound.lock().unwrap());
            let mut failed = false;
            let mut results = stream::iter(batch.into_iter().map(|(shard, pending)| async move {
                let targets = self.brokers(shard);
                let mut complete = true;
                for notice in pending.into_notices() {
                    let mut delivered = false;
                    for target in &targets {
                        if target.key.node == self.node {
                            self.broker.send(shard, notice.clone());
                            delivered = true;
                            tokio::task::yield_now().await;
                        } else {
                            let request = Request::WakeFeedShard { shard, notice: notice.clone() };
                            let signalled = tokio::time::timeout(CONNECTION_TIMEOUT, self.dialer.request(&target.record.addr, &request)).await;
                            delivered |= matches!(signalled, Ok(Ok((Answer::Done, _, peer))) if self.is_target(&peer, target));
                        }
                    }
                    complete &= delivered;
                }
                (shard, complete)
            })).buffer_unordered(16);
            while let Some((shard, delivered)) = results.next().await {
                if !delivered {
                    self.pending.retry(shard);
                    failed = true;
                }
            }
            if failed { tokio::time::sleep(RETRY).await; }
        }
    }

    fn is_target(&self, peer: &Certified, target: &Candidate) -> bool {
        peer.scope.pool() == self.pool.as_str() && peer.node.to_string() == target.key.node.as_str()
    }

    async fn follow_shards(self: &Arc<Self>) {
        let mut interests = self.pending.interested.subscribe();
        let mut tasks = JoinSet::new();
        let mut following = BTreeMap::<u8, tokio::task::AbortHandle>::new();
        loop {
            let active = *interests.borrow_and_update();
            following.retain(|shard, task| {
                if !active[*shard as usize] { task.abort(); }
                active[*shard as usize]
            });
            for (shard, interested) in (0..=u8::MAX).zip(active) {
                if interested {
                    following.entry(shard).or_insert_with(|| {
                        let relay = Arc::clone(self);
                        tasks.spawn(async move { relay.follow_shard(shard).await; })
                    });
                }
            }
            tokio::select! {
                _ = interests.changed() => {}
                _ = tasks.join_next(), if !tasks.is_empty() => {}
            }
        }
    }

    async fn follow_shard(&self, shard: u8) {
        loop {
            let brokers = self.brokers(shard);
            let preferred = brokers.first().map(|target| target.key.node.clone());
            for target in brokers {
                if target.key.node == self.node {
                    let mut stream = self.broker.subscribers[shard as usize].subscribe();
                    self.notifier.wake_shard(&self.pending.pool, shard);
                    while self.still_routed(shard, preferred.as_ref(), &target) {
                        match tokio::time::timeout(HEARTBEAT, stream.recv()).await {
                            Ok(Ok(notice)) => notice.wake(&self.notifier, &self.pending.pool, shard),
                            Ok(Err(broadcast::error::RecvError::Lagged(_))) => self.notifier.wake_shard(&self.pending.pool, shard),
                            Ok(Err(broadcast::error::RecvError::Closed)) => break,
                            Err(_) => {}
                        }
                    }
                    break;
                }
                let request = Request::WatchFeedShard { shard };
                let connected = tokio::time::timeout(CONNECTION_TIMEOUT, self.dialer.request(&target.record.addr, &request)).await;
                let Ok(Ok((Answer::Done, mut stream, peer))) = connected else { continue };
                if !self.is_target(&peer, &target) { continue; }
                self.notifier.wake_shard(&self.pending.pool, shard);
                loop {
                    let read = tokio::time::timeout(2 * HEARTBEAT, peer::read_frame::<FeedNotice>(&mut stream)).await;
                    let Ok(Ok(notice)) = read else { break };
                    if matches!(notice, FeedNotice::Heartbeat) {
                        if !self.still_routed(shard, preferred.as_ref(), &target) { break; }
                    } else if !notice.valid_publication(shard) {
                        break;
                    }
                    notice.wake(&self.notifier, &self.pending.pool, shard);
                }
                break;
            }
            tokio::time::sleep(RETRY).await;
        }
    }

    fn still_routed(&self, shard: u8, preferred: Option<&NodeId>, target: &Candidate) -> bool {
        let brokers = self.brokers(shard);
        brokers.first().map(|first| &first.key.node) == preferred
            && brokers.iter().any(|candidate| candidate.key.node == target.key.node && candidate.record.addr == target.record.addr)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_broad_summary_notices_are_refused() {
        let wire = br#"{"Changes":{"keys":[],"summary":true}}"#;
        assert!(serde_json::from_slice::<FeedNotice>(wire).is_err());
    }

    #[test]
    fn summary_batches_keep_every_changed_key_across_frames() {
        let pool = PoolId::new("pool").unwrap();
        let pending = Pending {
            pool: pool.clone(), interested: watch::channel([false; 256]).0,
            outbound: Mutex::default(), ready: Notify::new(),
        };
        let keys: BTreeSet<_> = (0..=BATCH as u32).map(|id| {
            let mut key = vec![b'a'];
            key.extend_from_slice(&id.to_be_bytes());
            key
        }).collect();
        pending.publish_summary(&pool, b'a', keys.clone());
        pending.publish_summary(&pool, b'a', BTreeSet::from([vec![b'a', 0, 0, 0, 0]]));
        let notices = pending.outbound.lock().unwrap().remove(&b'a').unwrap().into_notices();
        assert_eq!(notices.len(), 2);
        let mut delivered = BTreeSet::new();
        for notice in notices {
            assert!(notice.valid_publication(b'a'));
            assert!(!notice.valid_publication(b'b'));
            let FeedNotice::Summary { keys } = notice else { panic!("expected an exact summary") };
            delivered.extend(keys);
        }
        assert_eq!(delivered, keys);
    }

    #[tokio::test]
    async fn a_broker_stream_wakes_only_intervals_containing_a_changed_summary_key() {
        use rtdb_log::feed_key::FeedInterval;

        let pool = PoolId::new("pool").unwrap();
        let broker = Arc::new(Broker::new());
        let receiver = Arc::new(FeedNotifier::default());
        let (mut client, mut server) = tokio::io::duplex(4096);
        let serving = Arc::clone(&broker);
        let task = tokio::spawn(async move { serving.serve(b'a', &mut server).await });
        assert_eq!(peer::read_frame::<Answer>(&mut client).await.unwrap(), Answer::Done);

        let interval = |start: &[u8], end: Option<&[u8]>| FeedInterval { start: start.to_vec(), end: end.map(<[u8]>::to_vec) };
        let mut expected = receiver.listen_ranges(&pool, Arc::from([
            interval(b"ab", Some(b"ab\0")), interval(b"ad", None),
        ]));
        let mut other = receiver.listen_ranges(&pool, Arc::from([interval(b"ab\0", Some(b"ad"))]));
        let mut database = receiver.listen_database(&pool, b"ab", 1);
        broker.send(b'a', FeedNotice::Summary { keys: vec![b"ab".to_vec(), b"ad".to_vec()] });
        peer::read_frame::<FeedNotice>(&mut client).await.unwrap().wake(&receiver, &pool, b'a');

        assert!(futures::poll!(Box::pin(expected.changed())).is_ready());
        assert!(futures::poll!(Box::pin(expected.changed())).is_pending());
        assert!(futures::poll!(Box::pin(other.changed())).is_pending());
        assert!(futures::poll!(Box::pin(database.changed())).is_pending());
        drop(client);
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_broker_stream_wakes_a_remote_database_without_waking_its_neighbour() {
        let pool = PoolId::new("pool").unwrap();
        let broker = Arc::new(Broker::new());
        let receiver = Arc::new(FeedNotifier::default());
        let (mut client, mut server) = tokio::io::duplex(4096);
        let serving = Arc::clone(&broker);
        let task = tokio::spawn(async move { serving.serve(b'a', &mut server).await });
        assert_eq!(peer::read_frame::<Answer>(&mut client).await.unwrap(), Answer::Done);
        let mut expected = receiver.listen_database(&pool, b"a", 1);
        let mut other = receiver.listen_database(&pool, b"a", 2);
        broker.send(b'a', FeedNotice::Changes {
            keys: vec![FeedKeyNotice { key: b"a".to_vec(), database: 1_u128.to_be_bytes(), wake_ranges: false }],
        });
        peer::read_frame::<FeedNotice>(&mut client).await.unwrap().wake(&receiver, &pool, b'a');
        assert!(futures::poll!(Box::pin(expected.changed())).is_ready());
        assert!(futures::poll!(Box::pin(other.changed())).is_pending());
        drop(client);
        task.await.unwrap().unwrap();
    }
}
