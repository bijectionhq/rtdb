use std::sync::atomic::{AtomicUsize, Ordering};

use logkeeper::{KeeperPort, PortError};
use logkeeper_contract::{AdvanceRouting, BoxFuture, OwnerPage, OwnerRoute};
use logkeeper_proto::{OwnerRefusal, OwnerReply, OwnerRequest, SegRefusal, SegReply, SegRequest};
use prost::Message;
use rtdb_adapter_server::{cell::lifecycle::refusal, protocol::proto};
use rtdb_cell::pool_feed::{FeedEnd, FeedPollError, FeedPosition, FeedSubscription, SubscriptionConfig};
use rtdb_log::feed_key::FeedInterval;
use tokio_util::sync::CancellationToken;

use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum OwnerFeedCall {
    Read,
    Tail,
    HeldTail,
    Replay,
    ReplayCursor,
    Routes,
    CorruptReplay,
    MalformedHeldTail,
}

struct OwnerFeedPort {
    outside: Arc<dyn KeeperPort>,
    cursor: OwnerCursor,
    target: OwnerFeedCall,
    calls: Arc<AtomicUsize>,
}

impl KeeperPort for OwnerFeedPort {
    fn key(&self) -> KeyDigest { self.outside.key() }

    fn node(&self) -> LogNode { self.outside.node() }

    fn call(&self, keeper: KeeperId, request: SegRequest) -> BoxFuture<'_, std::result::Result<SegReply, PortError>> {
        Box::pin(async move {
            use OwnerFeedCall as Call;
            match (&request, self.target) {
                (SegRequest::Owner(OwnerRequest::Routes { .. }), target) if target != Call::Routes => {
                    return Ok(SegReply::Owner(OwnerReply::Routes(AdvanceRouting {
                        view: 1,
                        routes: vec![OwnerRoute {
                            stream: self.cursor.stream.clone(),
                            owners: vec![self.cursor.owner],
                            active: true,
                        }],
                    })));
                }
                (SegRequest::Owner(OwnerRequest::Read { .. }), Call::Replay | Call::ReplayCursor | Call::CorruptReplay) => {
                    let floor = OwnerCursor { seq: self.cursor.seq + 1, ..self.cursor.clone() };
                    return Ok(SegReply::Refused(SegRefusal::Owner(OwnerRefusal::CursorExpired { floor })));
                }
                (SegRequest::Owner(OwnerRequest::ReplayCursor { .. }), Call::Replay | Call::CorruptReplay) => {
                    return Ok(SegReply::Owner(OwnerReply::ReplayCursor(AdvanceVector::new())));
                }
                (SegRequest::Owner(OwnerRequest::Read { .. }), Call::MalformedHeldTail) => {
                    return Ok(SegReply::Owner(OwnerReply::Page(OwnerPage {
                        entries: Vec::new(),
                        next: self.cursor.clone(),
                        complete_through: None,
                        successors: Vec::new(),
                    })));
                }
                (SegRequest::Owner(OwnerRequest::Tail { hold: Some(_), .. }), Call::MalformedHeldTail) => {
                    self.calls.fetch_add(1, Ordering::Relaxed);
                    return Ok(SegReply::Refused(SegRefusal::Malformed));
                }
                (SegRequest::Owner(OwnerRequest::Replay { .. }), Call::CorruptReplay) => {
                    self.calls.fetch_add(1, Ordering::Relaxed);
                    return Ok(SegReply::Owner(OwnerReply::Elapsed));
                }
                (SegRequest::Owner(OwnerRequest::Read { .. }), Call::Read)
                | (SegRequest::Owner(OwnerRequest::Tail { hold: None, .. }), Call::Tail)
                | (SegRequest::Owner(OwnerRequest::Tail { hold: Some(_), .. }), Call::HeldTail)
                | (SegRequest::Owner(OwnerRequest::Replay { .. }), Call::Replay)
                | (SegRequest::Owner(OwnerRequest::ReplayCursor { .. }), Call::ReplayCursor)
                | (SegRequest::Owner(OwnerRequest::Routes { .. }), Call::Routes) => {}
                (request, _) => panic!("unexpected keeper request {request:?}"),
            }
            self.calls.fetch_add(1, Ordering::Relaxed);
            let reply = self.outside.call(keeper, request).await?;
            assert_eq!(reply, SegReply::Refused(SegRefusal::NotInScope));
            Ok(reply)
        })
    }
}

struct OwnerFeed {
    feed: Arc<CellPoolFeed>,
    selection: Vec<FeedInterval>,
    position: FeedPosition,
    calls: Arc<AtomicUsize>,
}

impl OwnerFeed {
    async fn new(target: OwnerFeedCall) -> Self {
        let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
        let store = RegisterStore::in_memory();
        let cursor = OwnerCursor {
            stream: AdvanceStream {
                scope: Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() },
                range: FeedKeyRange::default(),
                birth: 1,
            },
            owner: keepers.members()[0].keeper,
            generation: 1,
            seq: 0,
        };
        let interval = stream_interval(&cursor.stream);
        let range_id = RangeId { interval: interval.clone(), birth_view: cursor.stream.birth };
        let position = FeedPosition::new(vec![RangeCursor {
            range_id,
            at: encode_cursor_token(&cursor, &AdvanceVector::new()),
        }]);
        let calls = Arc::new(AtomicUsize::new(0));
        let (logs, _) = logs_for_pool_with_port(
            &keepers,
            &store,
            "pool",
            Arc::new(logkeeper_testkit::MemorySegmentKeys::new()),
            |key, node, cell, _| {
                let outside = keepers.port_in(key, node, cell, None, PoolId::new("outside").unwrap());
                Arc::new(OwnerFeedPort { outside, cursor, target, calls: calls.clone() })
            },
        ).await;
        Self { feed: logs.pool_feed(), selection: vec![interval], position, calls }
    }

    async fn read_error(&self) -> FeedPollError {
        self.feed.read_page(&self.selection, Some(&self.position), 1).await.unwrap_err()
    }

    fn assert_forbidden(&self, error: FeedPollError) {
        assert_eq!(error, FeedPollError::KeeperRefused(Refusal::NotInScope));
        assert_eq!(self.calls.load(Ordering::Relaxed), 1);
        let FeedPollError::KeeperRefused(error) = error else { unreachable!() };
        let reason = refusal(&rtdb_log::log_error(error));
        assert_eq!(reason, proto::refusal::Reason::Forbidden(proto::Empty {}));
        let wire = proto::Refusal { reason: Some(reason), ..Default::default() };
        assert_eq!(wire.encode_to_vec(), [0x9a, 0x02, 0x00]); // field 35, empty message
    }
}

#[tokio::test]
async fn keeper_owner_feed_read_denial_is_forbidden() {
    let owner = OwnerFeed::new(OwnerFeedCall::Read).await;
    owner.assert_forbidden(owner.read_error().await);
}

#[tokio::test]
async fn keeper_owner_feed_tail_denial_is_forbidden() {
    let owner = OwnerFeed::new(OwnerFeedCall::Tail).await;
    owner.assert_forbidden(owner.feed.lookup(&owner.selection).await.unwrap_err());
}

#[tokio::test]
async fn keeper_owner_feed_held_tail_denial_is_forbidden() {
    let owner = OwnerFeed::new(OwnerFeedCall::HeldTail).await;
    let error = owner.feed.await_advance(&owner.position, Duration::from_secs(1)).await.unwrap_err();
    owner.assert_forbidden(error);
}

#[tokio::test]
async fn keeper_owner_feed_replay_denial_is_forbidden() {
    let owner = OwnerFeed::new(OwnerFeedCall::Replay).await;
    owner.assert_forbidden(owner.read_error().await);
}

#[tokio::test]
async fn keeper_owner_feed_replay_cursor_denial_is_forbidden() {
    let owner = OwnerFeed::new(OwnerFeedCall::ReplayCursor).await;
    owner.assert_forbidden(owner.read_error().await);
}

#[tokio::test]
async fn keeper_owner_feed_routes_denial_is_forbidden() {
    let owner = OwnerFeed::new(OwnerFeedCall::Routes).await;
    owner.assert_forbidden(owner.feed.lookup(&owner.selection).await.unwrap_err());
}

#[tokio::test]
async fn keeper_owner_feed_replay_corruption_ends_the_subscription() {
    let owner = OwnerFeed::new(OwnerFeedCall::CorruptReplay).await;
    let subscription = FeedSubscription::new(owner.feed, owner.selection, Some(owner.position), SubscriptionConfig::default());
    let end = subscription.run(CancellationToken::new(), |_| async { panic!("no page was admitted") }).await;
    assert_eq!(end, FeedEnd::Corrupted);
    assert_eq!(owner.calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn keeper_owner_feed_malformed_held_tail_uses_the_bounded_retry_budget() {
    let owner = OwnerFeed::new(OwnerFeedCall::MalformedHeldTail).await;
    assert_eq!(
        owner.feed.await_advance(&owner.position, Duration::from_secs(1)).await,
        Err(FeedPollError::KeeperRefused(Refusal::Unreachable)),
    );
    let config = SubscriptionConfig { max_consecutive_failures: 2, ..SubscriptionConfig::default() };
    let subscription = FeedSubscription::new(owner.feed, owner.selection, Some(owner.position.clone()), config);
    let run = subscription.run(CancellationToken::new(), |_| async { panic!("no page was admitted") });
    let end = tokio::time::timeout(Duration::from_secs(2), run).await.unwrap();
    assert_eq!(end, FeedEnd::Unavailable { position: Some(owner.position) });
    assert_eq!(end.into_anomaly().code, rtdb_cell::errors::UNAVAILABLE);
    assert_eq!(owner.calls.load(Ordering::Relaxed), 1 + config.max_consecutive_failures as usize);
}
