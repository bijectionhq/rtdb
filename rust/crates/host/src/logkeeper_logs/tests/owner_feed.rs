use std::sync::atomic::{AtomicUsize, Ordering};

use logkeeper::{KeeperPort, PortError};
use logkeeper_contract::{AdvanceReplayChange, AdvanceReplayPage, AdvanceRouting, BoxFuture, DbId, OwnerPage, OwnerRoute, SegmentId};
use logkeeper_proto::{OwnerRefusal, OwnerReply, OwnerRequest, SegRefusal, SegReply, SegRequest};
use prost::Message;
use rtdb_adapter_server::protocol::{lifecycle::refusal, proto};
use rtdb_pool_feed::{FeedEnd, FeedPollError, FeedPosition, FeedSubscription, SubscriptionConfig};
use rtdb_log::feed_key::FeedInterval;
use tokio_util::sync::CancellationToken;

use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OwnerFeedCall {
    Read,
    Tail,
    HeldTail,
    Replay,
    ReplayCursor,
    Routes,
}

enum OwnerFeedReply {
    OutsideScope,
    Malformed,
    Unexpected,
    RetainedReplay { db: DbId, feed_key: FeedKey },
}

struct OwnerFeedPort {
    outside: Arc<dyn KeeperPort>,
    cursor: OwnerCursor,
    target: OwnerFeedCall,
    reply: OwnerFeedReply,
    calls: Arc<AtomicUsize>,
}

impl KeeperPort for OwnerFeedPort {
    fn key(&self) -> KeyDigest { self.outside.key() }

    fn node(&self) -> LogNode { self.outside.node() }

    fn sign(&self, kind: logkeeper_contract::SignKind, bytes: &[u8])
        -> std::io::Result<logkeeper_contract::IdentitySignature>
    {
        self.outside.sign(kind, bytes)
    }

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
                (SegRequest::Owner(OwnerRequest::Read { .. }), Call::Replay | Call::ReplayCursor) => {
                    let floor = OwnerCursor { seq: self.cursor.seq + 1, ..self.cursor.clone() };
                    return Ok(SegReply::Refused(SegRefusal::Owner(OwnerRefusal::CursorExpired { floor })));
                }
                (SegRequest::Owner(OwnerRequest::ReplayCursor { .. }), Call::Replay) => {
                    return Ok(SegReply::Owner(OwnerReply::ReplayCursor(AdvanceVector::new())));
                }
                (SegRequest::Owner(OwnerRequest::Read { .. }), Call::HeldTail) => {
                    return Ok(SegReply::Owner(OwnerReply::Page(OwnerPage {
                        entries: Vec::new(),
                        next: self.cursor.clone(),
                        complete_through: None,
                        successors: Vec::new(),
                    })));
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
            match &self.reply {
                OwnerFeedReply::OutsideScope => {
                    let reply = self.outside.call(keeper, request).await?;
                    assert_eq!(reply, SegReply::Refused(SegRefusal::NotInScope));
                    Ok(reply)
                }
                OwnerFeedReply::Malformed => Ok(SegReply::Refused(SegRefusal::Malformed)),
                OwnerFeedReply::Unexpected => Ok(SegReply::Owner(OwnerReply::Elapsed)),
                OwnerFeedReply::RetainedReplay { db, feed_key } => {
                    let point = AdvanceReplayPoint::new(self.cursor.owner, self.cursor.generation, 1);
                    let page = AdvanceReplayPage {
                        changes: vec![AdvanceReplayChange {
                            point, db: *db, feed_key: feed_key.clone(), segment: SegmentId(5), committed: Lsn(1),
                        }],
                        more: false,
                    };
                    Ok(SegReply::Owner(OwnerReply::ReplayPage(page)))
                }
            }
        })
    }
}

struct OwnerFeed {
    logs: Arc<LogkeeperLogs>,
    feed: Arc<rtdb_pool_feed::PoolFeed>,
    selection: Vec<FeedInterval>,
    position: FeedPosition,
    calls: Arc<AtomicUsize>,
}

impl OwnerFeed {
    async fn new(target: OwnerFeedCall) -> Self {
        Self::with_reply(target, OwnerFeedReply::OutsideScope).await
    }

    async fn with_reply(target: OwnerFeedCall, reply: OwnerFeedReply) -> Self {
        let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
        let store = Arc::new(logkeeper::MemoryRegisters::new());
        let cursor = OwnerCursor {
            stream: AdvanceStream {
                scope: Scope { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool") },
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
                // A writer of another storage domain: no standing for this domain's feed.
                let elsewhere = logkeeper_testkit::pool_in(logkeeper_contract::DomainId::new("elsewhere").unwrap(), "pool");
                let outside = keepers.port_in(key, node, cell, logkeeper_contract::Role::Writer(elsewhere));
                Arc::new(OwnerFeedPort { outside, cursor, target, reply, calls: calls.clone() })
            },
        ).await;
        Self { feed: logs.pool_feed(), logs, selection: vec![interval], position, calls }
    }

    async fn read_error(&self) -> FeedPollError {
        self.feed.read_page(&self.selection, Some(&self.position), 1).await.unwrap_err()
    }

    fn assert_forbidden(&self, error: FeedPollError) {
        assert_eq!(error, FeedPollError::KeeperRefused(Refusal::NotInScope));
        assert_eq!(self.calls.load(Ordering::Relaxed), 1);
        let FeedPollError::KeeperRefused(error) = error else { unreachable!() };
        let reason = refusal(&rtdb_log::log_error(error));
        assert_eq!(reason, proto::refusal::Reason::Unauthorized(proto::refusal::Unauthorized::default()));
        let wire = proto::Refusal { reason: Some(reason), ..Default::default() };
        assert_eq!(wire.encode_to_vec(), [0x7a, 0x00]); // field 15, with no grant-root evidence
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
async fn keeper_owner_feed_replay_refuses_substituted_nested_and_inverted_ceilings_before_io() {
    let owner = OwnerFeed::new(OwnerFeedCall::Routes).await;
    let start = &owner.position.cursors[0];
    let scope = Scope { cell: owner.logs.cell_id.clone(), pool: owner.logs.own.clone() };
    let (cursor, after, _) = decode_cursor_token(&scope, &start.range_id, &start.at).unwrap();
    let point = AdvanceReplayPoint::new(cursor.owner, cursor.generation, 1);
    let first = AdvanceVector::from([(point.source, 1)]);
    let second = AdvanceVector::from([(point.source, 2)]);
    let original = encode_cursor_token(&cursor, &first);
    let later = encode_cursor_token(&cursor, &second);
    let later_owner_position = encode_cursor_token(&OwnerCursor { seq: cursor.seq + 1, ..cursor.clone() }, &first);
    let resume = encode_keeper_cursor(&cursor, &after, Some(KeeperReplayContinuation {
        through: original.clone(),
        point: (cursor.owner.0, cursor.generation, point.sequence),
    }));

    for (at, through, expected) in [
        (resume.clone(), later.clone(), "Keeper replay continuation has a different ceiling"),
        (start.at.clone(), resume, "Keeper replay ceiling contains a continuation"),
        (later, original.clone(), "Keeper replay ceiling precedes its start"),
        (later_owner_position, original, "Keeper replay ceiling precedes its start"),
    ] {
        let after = RangeCursor { range_id: start.range_id.clone(), at };
        let ceiling = RangeCursor { range_id: start.range_id.clone(), at: through };
        assert!(!owner.logs.admits_replay_bounds(&after, &ceiling));
        let span = ReplaySpan { to: Some(ceiling.at), limit: 1, selection: &owner.selection };
        assert_eq!(owner.logs.replay(&after, &span).await,
            Err(ReadRangeError::MalformedFrame { detail: expected.into() }));
    }
    assert_eq!(owner.calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn keeper_owner_feed_replay_cannot_substitute_a_current_head_for_a_selected_transition() {
    use logkeeper_contract::Birth;

    let db = DbId(7);
    let feed_key = FeedKey::new(b"orders".to_vec()).unwrap();
    let owner = OwnerFeed::with_reply(OwnerFeedCall::Replay, OwnerFeedReply::RetainedReplay {
        db, feed_key: feed_key.clone(),
    }).await;
    let start = &owner.position.cursors[0];
    let scope = Scope { cell: owner.logs.cell_id.clone(), pool: owner.logs.own.clone() };
    let (cursor, _, _) = decode_cursor_token(&scope, &start.range_id, &start.at).unwrap();
    let point = AdvanceReplayPoint::new(cursor.owner, cursor.generation, 1);
    let ceiling = OwnerCursor { seq: 1, ..cursor };
    let through = encode_cursor_token(&ceiling, &AdvanceVector::from([(point.source, point.sequence)]));
    let log = owner.logs.of(&Pool::new("pool")).await.unwrap().database(uuid::Uuid::from_u128(db.0));
    let birth = Birth { feed_key, ..Birth::empty(db, Bytes::from_static(b"current")) };
    log.heads().birth(&log.db, birth).await.unwrap();
    assert!(owner.logs.tier.scoped_heads().read(&log.db, None).await.is_ok());

    let selected = ReplaySpan { to: Some(through.clone()), limit: 1, selection: &owner.selection };
    assert_eq!(owner.logs.replay(start, &selected).await.unwrap(), ReplayOutcome::ReplayRefused {
        gap: ReplayGap { range: start.range_id.clone(), from: start.at.clone(), to: through.clone() },
    });
    let other = [FeedInterval { start: b"z".to_vec(), end: None }];
    let excluded = ReplaySpan { to: Some(through.clone()), limit: 1, selection: &other };
    let ReplayOutcome::Page { page, examined } = owner.logs.replay(start, &excluded).await.unwrap()
        else { panic!("the excluded transition does not prevent repair of this selection") };
    assert!(page.entries.is_empty());
    assert_eq!(examined, 1);
    assert_eq!(page.end, RangePageEnd::More {
        next_cursor: RangeCursor { range_id: start.range_id.clone(), at: through },
    });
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
    let owner = OwnerFeed::with_reply(OwnerFeedCall::Replay, OwnerFeedReply::Unexpected).await;
    let subscription = FeedSubscription::new(owner.feed, owner.selection, Some(owner.position), SubscriptionConfig::default());
    let end = subscription.run(CancellationToken::new(), |_| async { panic!("no page was admitted") }).await;
    assert_eq!(end, FeedEnd::Corrupted);
    assert_eq!(owner.calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn keeper_owner_feed_malformed_requests_end_the_subscription_without_retry() {
    use OwnerFeedCall as Call;
    use rtdb_value::error::Retry;

    for call in [Call::Read, Call::Tail, Call::HeldTail, Call::Replay, Call::ReplayCursor, Call::Routes] {
        let owner = OwnerFeed::with_reply(call, OwnerFeedReply::Malformed).await;
        let position = match call {
            Call::Tail | Call::Routes => None,
            _ => Some(owner.position),
        };
        let subscription = FeedSubscription::new(owner.feed, owner.selection, position, SubscriptionConfig::default());
        let run = subscription.run(CancellationToken::new(), |_| async { panic!("no page was admitted") });
        let end = tokio::time::timeout(Duration::from_secs(2), run).await.unwrap();
        assert_eq!(end, FeedEnd::MalformedRequest, "{call:?}");
        let anomaly = end.into_anomaly();
        assert_eq!(anomaly.code, rtdb_log::errors::LOG_MALFORMED_REQUEST, "{call:?}");
        assert_eq!(anomaly.retry(), Retry::Never, "{call:?}");
        assert_eq!(owner.calls.load(Ordering::Relaxed), 1, "{call:?}");
    }
}
