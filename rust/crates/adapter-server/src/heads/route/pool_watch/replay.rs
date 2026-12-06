use super::*;
use proto::pool_head_replay_page::Remainder;
use rtdb_log::head_feed::HeadReplayCursor;
use sha2::{Digest, Sha256};

impl PoolWatch {
    pub(in crate::heads::route) async fn replay_heads(
        &self, node: &NodeHeads, principal: &Principal, mut request: proto::PoolHeadReplayRequest,
    ) -> Reply<proto::PoolHeadReplayPage> {
        let selection = request.interval.as_ref().ok_or_else(invalid_continuation)?;
        let range = interval(selection);
        let ranges = std::slice::from_ref(&range);
        let grant = principal.workload_grant().ok_or(Reason::Forbidden(Empty {}))?;
        let capability = self.admit(node, grant, &request.pool, ranges, Target::Feed(ranges)).await?;
        let cell = node.access.cell();
        if [&request.after, &request.through].into_iter().flatten().any(|position| position.cell != cell) {
            return Err(Reason::Forbidden(Empty {}));
        }
        let continuation = request.continuation.take();
        let digest = selection_digest(cell, &request);
        let after = continuation.map(|bytes| decode_continuation(bytes, &range, &digest)).transpose()?;

        let log = node.access.watch_log(&self.pool).map_err(|error| refusal(&error))?
            .ok_or(Reason::Unavailable(Empty {}))?;
        let history_lost = || Reason::PoolHeadReplayHistoryLost(proto::refusal::PoolHeadReplayHistoryLost {
            interval: request.interval.clone(), keeper_floor: request.keeper_floor.clone(), through: request.through.clone(),
        });
        let page = log.replay_heads(&range, after.as_ref(), PER_SOURCE).await.map_err(|error| match error {
            HeadFeedError::Retired | HeadFeedError::Refused(logkeeper_contract::Refusal::Corrupted) => history_lost(),
            error => head_feed_refusal(error),
        })?;

        let mut bytes = 0;
        let mut changes = Vec::<proto::PoolWatchChange>::new();
        let mut more = page.more;
        for change in page.heads {
            let now = (&self.clock).now();
            grant.admit_feed_change(&change.feed_key, now).map_err(|_| Reason::Forbidden(Empty {}))?;
            capability.check(now).map_err(|error| refusal(&error))?;
            let id = Bytes::copy_from_slice(&change.db.db.0.to_be_bytes());
            let (event, head) = self.lifecycle(&log, &change, &id).map_err(|_| history_lost())?;
            let head = head.ok_or_else(&history_lost)?;
            let cursor = proto::PoolWatchDatabaseCursor {
                database_id: id.clone(), committed: head.cut.clone(), head: Some(head.clone()), last: None,
            };
            let change = proto::PoolWatchChange {
                database_id: id, feed_key: change.feed_key, scope: head.scope, committed: head.cut,
                cursor: Some(cursor), lifecycle: vec![event],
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
            changes.push(change);
        }

        let remainder = if more {
            let last = changes.last().ok_or_else(history_lost)?;
            Remainder::Continuation(proto::PoolHeadReplayContinuation {
                feed_key: last.feed_key.clone(), database_id: last.database_id.clone(),
                selection_digest: Bytes::copy_from_slice(&digest),
            }.encode_to_vec().into())
        } else {
            Remainder::Complete(Empty {})
        };
        capability.check((&self.clock).now()).map_err(|error| refusal(&error))?;
        Ok(proto::PoolHeadReplayPage {
            from: request.after, through: request.through, interval: request.interval, changes, remainder: Some(remainder),
        })
    }
}

fn selection_digest(cell: &str, request: &proto::PoolHeadReplayRequest) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/pool-head-replay/v1\0");
    digest.update(cell.as_bytes());
    digest.update([0]);
    digest.update(request.encode_to_vec());
    digest.finalize().into()
}

fn decode_continuation(bytes: Bytes, range: &FeedInterval, digest: &[u8; 32]) -> Reply<HeadReplayCursor> {
    let cursor = proto::PoolHeadReplayContinuation::decode(bytes).map_err(|_| invalid_continuation())?;
    let database = u128_of(&cursor.database_id).ok_or_else(invalid_continuation)?;
    if cursor.selection_digest.as_ref() != digest || cursor.feed_key.is_empty()
        || cursor.feed_key.len() > rtdb_log::feed_key::MAX_FEED_KEY || !range.contains(&cursor.feed_key)
    {
        return Err(invalid_continuation());
    }
    Ok(HeadReplayCursor { feed_key: cursor.feed_key, database: DbId(database) })
}

fn invalid_continuation() -> Reason {
    Reason::Unsupported(proto::refusal::Unsupported { feature: "invalid head replay continuation or interval".into() })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_head_replay_continuation_binds_the_original_source_vector() {
        let range = FeedInterval { start: b"a".to_vec(), end: Some(b"b".to_vec()) };
        let mut request = proto::PoolHeadReplayRequest {
            pool: "pool".into(),
            interval: Some(proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) }),
            through: Some(proto::PoolWatchPosition {
                head_shards: vec![proto::HeadFeedCursor { shard: "61".into(), sequence: 5, through: 5 }],
                ..Default::default()
            }),
            ..Default::default()
        };
        let digest = selection_digest("cell", &request);
        let bytes = Bytes::from(proto::PoolHeadReplayContinuation {
            feed_key: Bytes::from_static(b"a"), database_id: Bytes::copy_from_slice(&7_u128.to_be_bytes()),
            selection_digest: Bytes::copy_from_slice(&digest),
        }.encode_to_vec());
        assert_eq!(decode_continuation(bytes.clone(), &range, &digest).unwrap(), HeadReplayCursor {
            feed_key: Bytes::from_static(b"a"), database: DbId(7),
        });
        assert!(decode_continuation(bytes.clone(), &range, &selection_digest("other", &request)).is_err());
        request.through.as_mut().unwrap().head_shards[0].through = 6;
        assert!(decode_continuation(bytes, &range, &selection_digest("cell", &request)).is_err());
    }
}
