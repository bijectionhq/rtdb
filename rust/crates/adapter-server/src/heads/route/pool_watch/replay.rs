use super::*;
use logkeeper_contract::{AdvanceReplayChange, AdvanceReplayPoint, AdvanceVector, Refusal};
use proto::{pool_head_replay_continuation::{Point, SnapshotPoint, TransitionPoint}, pool_head_replay_page::Remainder};
use rtdb_log::head_feed::{HeadReplayPoint, HeadReplayTail, HeadSnapshotCursor};
use sha2::{Digest, Sha256};

enum ReplayItem {
    Public(HeadChange),
    Keeper(AdvanceReplayChange),
}

struct KeeperReplay {
    floor: OwnerCursor,
    after: AdvanceVector,
    through: AdvanceVector,
}

impl KeeperReplay {
    fn new(scope: &Scope, request: &proto::PoolHeadReplayRequest, wire: &proto::KeeperFeedCursor) -> Reply<Self> {
        let held = request.after.as_ref().and_then(|after| after.keeper_streams.iter().find(|cursor| {
            cursor.birth == wire.birth && cursor.shard == wire.shard && cursor.interval == wire.interval
        })).ok_or_else(invalid_continuation)?;
        let floor = owner_cursor(scope, wire).ok_or_else(invalid_continuation)?;
        let held_cursor = owner_cursor(scope, held).ok_or_else(invalid_continuation)?;
        if wire.interval.is_none() || wire.interval != request.interval || !wire.successors.is_empty()
            || !floor.stream.valid() || floor.seq == 0
            || floor.owner == held_cursor.owner && floor.generation == held_cursor.generation && floor.seq <= held_cursor.seq
        {
            return Err(invalid_continuation());
        }
        let after = keeper_ranges::source_vector(held).ok_or_else(invalid_continuation)?;
        let through = keeper_ranges::source_vector(wire).ok_or_else(invalid_continuation)?;
        if through.is_empty() {
            return Err(invalid_continuation());
        }
        Ok(Self { floor, after, through })
    }

    async fn page(
        &self, watch: &dyn rtdb_cell::pool_watch::KeeperWatch, range: &FeedInterval,
        point: Option<AdvanceReplayPoint>,
    ) -> logkeeper_contract::ReadResult<logkeeper_contract::AdvanceReplayPage> {
        let stream = &self.floor.stream;
        let range = keeper_range(range).map_err(|_| Refusal::Corrupted)?;
        let routes = watch.watch_routes(&stream.scope, &range, std::slice::from_ref(stream)).await?;
        let route = routes.routes.iter().find(|route| route.stream == *stream).ok_or(Refusal::NotFound)?;
        watch.watch_replay(route, routes.view, &range, &self.after, &self.through, point, PER_SOURCE).await
    }
}

impl PoolWatch {
    pub(in crate::heads::route) async fn replay_heads(
        &self, node: &NodeHeads, principal: &Principal, mut request: proto::PoolHeadReplayRequest,
    ) -> Reply<proto::PoolHeadReplayPage> {
        let selection = request.interval.as_ref().ok_or_else(invalid_continuation)?;
        let range = interval(selection);
        let ranges = std::slice::from_ref(&range);
        let grant = principal.workload_grant().ok_or(Reason::Forbidden(Empty {}))?;
        let capability = self.admit(node, grant, &request.pool, ranges, Target::Feed(ranges)).await?;
        let through = request.through.as_ref().ok_or_else(invalid_continuation)?;
        let cell = node.access.cell();
        if through.cell != cell || request.after.as_ref().is_some_and(|after| after.cell != cell) {
            return Err(Reason::Forbidden(Empty {}));
        }
        let continuation = request.continuation.take().map(|bytes| decode_continuation(bytes, &request)).transpose()?;
        let log = node.access.watch_log(&self.pool).map_err(|error| refusal(&error))?
            .ok_or(Reason::Unavailable(Empty {}))?;
        let refused = |error| replay_refusal(selection, error);
        let keeper = request.keeper_floor.as_ref().map(|floor| KeeperReplay::new(log.scope(), &request, floor)).transpose()?;
        let point = continuation.as_ref().and_then(|token| token.point.as_ref());

        let (mut items, mut more, floor) = match &request.after {
            Some(after) => {
                let after = after.head_shards.iter().map(|cursor| (cursor.shard.clone(), cursor.sequence)).collect();
                let tails: Vec<_> = through.head_shards.iter().map(|cursor| HeadReplayTail {
                    shard: cursor.shard.clone(), sequence: cursor.sequence, base: cursor.replay_base,
                }).collect();
                let plan = log.plan_head_replay(&range, &after, &tails).await.map_err(refused)?;
                let floor = continuation.as_ref().map_or_else(|| floor_digest(plan.floors()), |token| token.floor_digest.clone());
                let transition = match point {
                    Some(Point::Transition(point)) => Some(HeadReplayPoint { fragment: point.fragment as usize, sequence: point.sequence }),
                    None | Some(Point::Keeper(_)) => None,
                    _ => return Err(invalid_continuation()),
                };
                if matches!(point, Some(Point::Keeper(_))) {
                    (Vec::new(), false, floor)
                } else {
                    let page = log.read_head_replay(&range, &plan, transition, PER_SOURCE).await.map_err(refused)?;
                    let items = page.changes.into_iter().map(|(point, change)| {
                        let fragment = u32::try_from(point.fragment).map_err(|_| invalid_continuation())?;
                        Ok((Point::Transition(TransitionPoint { fragment, sequence: point.sequence }), ReplayItem::Public(change)))
                    }).collect::<Reply<Vec<_>>>()?;
                    (items, page.more, floor)
                }
            }
            None => {
                let point = match point {
                    Some(Point::Snapshot(point)) => Some(HeadSnapshotCursor {
                        feed_key: point.feed_key.clone(), database: DbId(u128_of(&point.database_id).ok_or_else(invalid_continuation)?),
                    }),
                    None => None,
                    _ => return Err(invalid_continuation()),
                };
                let page = log.snapshot_heads(&range, point.as_ref(), PER_SOURCE).await.map_err(refused)?;
                let items = page.heads.into_iter().map(|change| (Point::Snapshot(SnapshotPoint {
                    feed_key: change.feed_key.clone(), database_id: Bytes::copy_from_slice(&change.db.db.0.to_be_bytes()),
                }), ReplayItem::Public(change))).collect();
                (items, page.more, floor_digest(&BTreeMap::new()))
            }
        };

        let keeper_point = match point {
            Some(Point::Keeper(point)) => {
                if keeper.is_none() { return Err(invalid_continuation()); }
                Some(keeper_ranges::source_point(point).ok_or_else(invalid_continuation)?)
            }
            _ => None,
        };
        if let Some(keeper) = keeper {
            if items.is_empty() && !more {
                let wire_floor = request.keeper_floor.as_ref().ok_or_else(invalid_continuation)?;
                let watch = node.access.keeper_watch().ok_or(Reason::Unavailable(Empty {}))?;
                let page = keeper.page(watch, &range, keeper_point).await
                    .map_err(|error| keeper_replay_refusal(selection, wire_floor, error))?;
                more = page.more;
                items = page.changes.into_iter().map(|change| {
                    (Point::Keeper(keeper_ranges::wire_source(change.point)), ReplayItem::Keeper(change))
                }).collect();
            } else {
                more = true;
            }
        }

        let mut bytes = 0;
        let mut changes = Vec::<proto::PoolWatchChange>::new();
        let mut last = None;
        for (point, change) in items {
            let now = (&self.clock).now();
            let key = match &change {
                ReplayItem::Public(change) => change.feed_key.as_ref(),
                ReplayItem::Keeper(change) => change.feed_key.as_bytes(),
            };
            grant.admit_feed_change(key, now).map_err(|_| Reason::Forbidden(Empty {}))?;
            capability.check(now).map_err(|error| refusal(&error))?;
            let loss = || replay_refusal(selection, HeadFeedError::Refused(logkeeper_contract::Refusal::Corrupted));
            let change = match change {
                ReplayItem::Public(change) => self.replay_change(&log, change).map_err(|_| loss())?,
                ReplayItem::Keeper(change) => keeper_change(change),
            };
            let len = change.encoded_len();
            bytes += 1 + prost::length_delimiter_len(len) + len;
            if bytes > CHANGE_BYTES {
                if changes.is_empty() {
                    return Err(Reason::Unsupported(proto::refusal::Unsupported { feature: "head replay change exceeds the page byte budget".into() }));
                }
                more = true;
                break;
            }
            last = Some(point);
            changes.push(change);
        }

        let remainder = if more {
            Remainder::Continuation(encode_continuation(&request, last.ok_or_else(incomplete)?, floor))
        } else {
            Remainder::Complete(Empty {})
        };
        capability.check((&self.clock).now()).map_err(|error| refusal(&error))?;
        Ok(proto::PoolHeadReplayPage {
            from: request.after, through: request.through, interval: request.interval, changes, remainder: Some(remainder),
            repaired_keeper: if more { None } else { request.keeper_floor },
        })
    }

    fn replay_change(&self, log: &PoolWatchLog, change: HeadChange) -> Reply<proto::PoolWatchChange> {
        use proto::pool_watch_lifecycle::Detail;

        let id = Bytes::copy_from_slice(&change.db.db.0.to_be_bytes());
        let (event, head) = self.lifecycle(log, &change, &id)?;
        let (scope, committed) = match (&head, event.detail.as_ref()) {
            (Some(head), _) => (head.scope.clone(), head.cut.clone()),
            (None, Some(Detail::Suspension(receipt))) => (receipt.scope.clone(), receipt.fence_cut.clone()),
            (None, Some(Detail::Resumption(receipt))) => (receipt.successor.clone(), receipt.resumed_cut.clone()),
            _ => return Err(incomplete()),
        };
        let cursor = head.map(|head| proto::PoolWatchDatabaseCursor {
            database_id: id.clone(), committed: committed.clone(), head: Some(head), last: None,
        });
        Ok(proto::PoolWatchChange {
            database_id: id, feed_key: change.feed_key, scope, committed, cursor, lifecycle: vec![event], replay_segment_id: None,
        })
    }
}

fn replay_refusal(interval: &proto::FeedKeyInterval, error: HeadFeedError) -> Reason {
    let floor = match error {
        HeadFeedError::HistoryLoss(loss) => vec![proto::PoolHeadReplayShardFloor { shard: loss.shard, sequence: loss.floor }],
        HeadFeedError::Retired | HeadFeedError::Refused(logkeeper_contract::Refusal::Corrupted) => Vec::new(),
        error => return head_feed_refusal(error),
    };
    Reason::PoolHeadReplayHistoryLoss(proto::refusal::PoolHeadReplayHistoryLoss { interval: Some(interval.clone()), floor, keeper_floor: None })
}

pub(super) fn keeper_replay_refusal(interval: &proto::FeedKeyInterval, floor: &proto::KeeperFeedCursor, error: Refusal) -> Reason {
    match error {
        Refusal::CursorExpired { .. } | Refusal::NotFound | Refusal::Corrupted => {
            Reason::PoolHeadReplayHistoryLoss(proto::refusal::PoolHeadReplayHistoryLoss {
                interval: Some(interval.clone()), floor: Vec::new(), keeper_floor: Some(floor.clone()),
            })
        }
        error => refusal(&keeper_refusal(error)),
    }
}

fn keeper_change(change: AdvanceReplayChange) -> proto::PoolWatchChange {
    let database_id = Bytes::copy_from_slice(&change.db.0.to_be_bytes());
    proto::PoolWatchChange {
        database_id: database_id.clone(),
        feed_key: change.feed_key.into(),
        committed: Some(proto::Cut { database_id, position: change.committed.0, time_micros: None }),
        replay_segment_id: Some(Bytes::copy_from_slice(&change.segment.0.to_be_bytes())),
        ..Default::default()
    }
}

fn floor_digest(floors: &BTreeMap<String, u64>) -> Bytes {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/pool-head-replay-floor/v1\0");
    for (shard, sequence) in floors {
        digest.update((shard.len() as u64).to_be_bytes());
        digest.update(shard.as_bytes());
        digest.update(sequence.to_be_bytes());
    }
    Bytes::copy_from_slice(&digest.finalize())
}

fn selection_digest(request: &proto::PoolHeadReplayRequest, token: &proto::PoolHeadReplayContinuation) -> Bytes {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/pool-head-replay/v3\0");
    let request = request.encode_to_vec();
    digest.update((request.len() as u64).to_be_bytes());
    digest.update(request);
    digest.update(token.encode_to_vec());
    Bytes::copy_from_slice(&digest.finalize())
}

fn encode_continuation(request: &proto::PoolHeadReplayRequest, point: Point, floor_digest: Bytes) -> Bytes {
    let mut token = proto::PoolHeadReplayContinuation { point: Some(point), floor_digest, selection_digest: Bytes::new() };
    token.selection_digest = selection_digest(request, &token);
    token.encode_to_vec().into()
}

fn decode_continuation(bytes: Bytes, request: &proto::PoolHeadReplayRequest) -> Reply<proto::PoolHeadReplayContinuation> {
    let mut token = proto::PoolHeadReplayContinuation::decode(bytes).map_err(|_| invalid_continuation())?;
    let binding = std::mem::take(&mut token.selection_digest);
    if token.point.is_none() || token.floor_digest.len() != 32 || selection_digest(request, &token) != binding {
        return Err(invalid_continuation());
    }
    Ok(token)
}

fn invalid_continuation() -> Reason {
    Reason::Unsupported(proto::refusal::Unsupported { feature: "invalid head replay continuation or interval".into() })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_head_replay_continuation_binds_positions_floor_and_page_point() {
        let mut request = proto::PoolHeadReplayRequest {
            pool: "pool".into(),
            interval: Some(proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) }),
            through: Some(proto::PoolWatchPosition {
                cell: "cell".into(),
                head_shards: vec![proto::HeadFeedCursor { shard: "61".into(), sequence: 5, through: 5, replay_base: Some(0) }],
                ..Default::default()
            }),
            ..Default::default()
        };
        let point = Point::Transition(TransitionPoint { fragment: 0, sequence: 3 });
        let bytes = encode_continuation(&request, point.clone(), floor_digest(&BTreeMap::from([("61".into(), 1)])));
        assert_eq!(decode_continuation(bytes.clone(), &request).unwrap().point, Some(point));

        let mut invalid = proto::PoolHeadReplayContinuation::decode(bytes.clone()).unwrap();
        invalid.floor_digest = floor_digest(&BTreeMap::from([("61".into(), 2)]));
        assert!(decode_continuation(invalid.encode_to_vec().into(), &request).is_err());
        let mut invalid = proto::PoolHeadReplayContinuation::decode(bytes.clone()).unwrap();
        invalid.point = Some(Point::Transition(TransitionPoint { fragment: 0, sequence: 4 }));
        assert!(decode_continuation(invalid.encode_to_vec().into(), &request).is_err());

        request.through.as_mut().unwrap().head_shards[0].through = 6;
        assert!(decode_continuation(bytes, &request).is_err());
    }
}
