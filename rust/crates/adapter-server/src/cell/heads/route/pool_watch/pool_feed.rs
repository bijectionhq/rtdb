use rtdb_budget::memory::MemoryBudget;
use rtdb_pool_feed::{
    Continuity, FeedEnd, FeedPosition, FeedSubscription, SubscriptionConfig,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::protocol::{PoolFeedSubscription, status::reason_for_anomaly, watch_bytes_refusal};

impl PoolWatch {
    pub(in crate::cell::heads::route) async fn subscribe_feed(
        &self,
        node: Arc<NodeHeads>,
        principal: Arc<Principal>,
        selection: DecodedPoolWatch,
        memory: Arc<MemoryBudget>,
    ) -> Reply<PoolFeedSubscription> {
        let target_ranges = key_ranges(&selection.feed.intervals)?;
        let capability = self.admit(&node, &principal, selection.feed.pool.as_str(), AccessTarget::Feed(&target_ranges))?;
        row_deadlines::admit_deadline_disclosure(&capability)?;
        let feed = Arc::clone(
            node.access
                .pool_feed(&self.pool)
                .ok_or(Reason::Unavailable(Empty {}))?,
        );
        let verifier = node
            .access
            .feed_verifier(&self.pool).await
            .map_err(|error| refusal(&error))?
            .ok_or(Reason::Unavailable(Empty {}))?;
        let mut initial_position = request_position(node.access.cell(), &selection.feed)?.cloned();
        if initial_position.as_ref().is_none_or(FeedPosition::is_empty) {
            // The first page may be split. Its first part then carries this sample: an empty position would make a
            // reader resuming from it sample a later tail and lose the rest of the page.
            let sampled = feed.lookup(&selection.feed.intervals).await.map_err(feed_poll_refusal)?;
            initial_position = (!sampled.is_empty()).then_some(sampled);
        }
        let ranges = selection.feed.intervals;
        let cursors = database_cursors(selection.databases);
        let owner_counters = selection.owner_counters;
        let intervals_wire: Vec<_> = ranges.iter().cloned().map(super::subscription::store_interval).collect();
        let pool = self.pool.clone();
        let (tx, rx) = mpsc::channel::<Reply<(proto::PoolWatchPage, AnswerRelease)>>(4);
        let cancellation = CancellationToken::new();
        let cancel_on_drop = cancellation.clone().drop_guard();

        let verifier = Arc::new(verifier);
        let capability = Arc::new(capability);
        struct FeedState {
            cursors: HashMap<Bytes, HeldCursor>,
            position_memory: Option<Arc<MemoryReservation>>,
            delivered: Option<FeedPosition>,
        }
        let state = Arc::new(tokio::sync::Mutex::new(FeedState {
            cursors,
            position_memory: None,
            delivered: initial_position.clone(),
        }));
        let subscription = FeedSubscription::new(feed, ranges.clone(), initial_position, SubscriptionConfig::default());
        tokio::spawn(async move {
            let end = subscription
                .run(cancellation, |feed_page| {
                    let node = Arc::clone(&node);
                    let principal = Arc::clone(&principal);
                    let ranges = ranges.clone();
                    let target_ranges = target_ranges.clone();
                    let intervals_wire = intervals_wire.clone();
                    let pool = pool.clone();
                    let tx = tx.clone();
                    let memory = Arc::clone(&memory);
                    let verifier = Arc::clone(&verifier);
                    let capability = Arc::clone(&capability);
                    let state = Arc::clone(&state);
                    async move {
                        let mut state = state.lock().await;
                        let FeedState { cursors, position_memory, delivered } = &mut *state;
                        let Some(watch) = node.pool_watch.as_ref() else {
                            let _ = tx.send(Err(Reason::Unavailable(Empty {}))).await;
                            return false;
                        };
                        if matches!(feed_page.continuity, Continuity::Reset { .. }) {
                            let _ = tx.send(Err(expired())).await;
                            return false;
                        }
                        if let Err(error) = capability.check(watch.wall.now()) {
                            let _ = tx.send(Err(refusal(&error))).await;
                            return false;
                        }
                        let Ok(_read) = memory.try_reserve(2 * CHANGE_BYTES).ok_or_else(watch_bytes_refusal) else {
                            let _ = tx.send(Err(watch_bytes_refusal())).await;
                            return false;
                        };
                        let mut changes = PageChanges::default();
                        for change in &feed_page.changes {
                            loop {
                                match watch
                                    .apply_feed_change(&verifier, &capability, &ranges, change, cursors, &mut changes)
                                    .await
                                {
                                    Ok(Applied::Consumed) => break,
                                    Ok(Applied::AwaitingPredecessor) => {
                                        let _ = tx.send(Err(incomplete())).await;
                                        return false;
                                    }
                                    Ok(Applied::PageFull) => {
                                        // The rest of this feed page is undelivered: send what fits at the
                                        // position the page was read from, never past the rest, and go on.
                                        let full = std::mem::take(&mut changes);
                                        let sent = deliver(Delivery {
                                            watch, node: &node, principal: &principal, capability: &capability,
                                            pool: &pool, intervals: &intervals_wire, target_ranges: &target_ranges,
                                            memory: &memory, position_memory: &mut *position_memory, cursors: &mut *cursors, tx: &tx,
                                            shard_horizons: Vec::new(), owner_counters,
                                        }, full, delivered.as_ref()).await;
                                        if !sent {
                                            return false;
                                        }
                                    }
                                    Err(reason) => {
                                        let _ = tx.send(Err(reason)).await;
                                        return false;
                                    }
                                }
                            }
                        }
                        let sent = deliver(Delivery {
                            watch, node: &node, principal: &principal, capability: &capability,
                            pool: &pool, intervals: &intervals_wire, target_ranges: &target_ranges,
                            memory: &memory, position_memory, cursors, tx: &tx,
                            shard_horizons: wire_horizons(&feed_page.horizons), owner_counters,
                        }, changes, Some(&feed_page.position)).await;
                        if sent {
                            *delivered = Some(feed_page.position.clone());
                        }
                        sent
                    }
                })
                .await;
            if let Some(reason) = feed_end_refusal(end) {
                let _ = tx.send(Err(reason)).await;
            }
        });

        Ok(stream::unfold((rx, cancel_on_drop), |(mut rx, guard)| async move {
            rx.recv().await.map(|item| (item, (rx, guard)))
        })
        .boxed())
    }
}

fn feed_end_refusal(end: FeedEnd) -> Option<Reason> {
    Some(match end {
        FeedEnd::NotInScope | FeedEnd::StorageDenied { .. } => Reason::Forbidden(Empty {}),
        end @ FeedEnd::MalformedRequest => reason_for_anomaly(&end.into_anomaly()),
        FeedEnd::Unavailable { .. } => Reason::Unavailable(Empty {}),
        FeedEnd::Corrupted | FeedEnd::MalformedFrame { .. } => incomplete(),
        FeedEnd::Cancelled => return None,
    })
}

#[cfg(test)]
#[test]
fn a_malformed_keeper_request_ends_the_pool_watch_with_an_internal_refusal() {
    assert_eq!(feed_end_refusal(FeedEnd::MalformedRequest), Some(Reason::Internal(Empty {})));
}

#[cfg(test)]
#[test]
fn a_keeper_scope_denial_ends_the_pool_watch_with_a_forbidden_refusal() {
    assert_eq!(feed_end_refusal(FeedEnd::NotInScope), Some(Reason::Forbidden(Empty {})));
}

/// Where one wire page of a feed subscription goes, and the state its delivery updates.
struct Delivery<'a> {
    watch: &'a PoolWatch,
    node: &'a NodeHeads,
    principal: &'a Principal,
    capability: &'a AdmittedCapability,
    pool: &'a str,
    intervals: &'a [proto::FeedKeyInterval],
    target_ranges: &'a [KeyRange],
    memory: &'a Arc<MemoryBudget>,
    position_memory: &'a mut Option<Arc<MemoryReservation>>,
    cursors: &'a mut DatabaseCursors,
    tx: &'a mpsc::Sender<Reply<(proto::PoolWatchPage, AnswerRelease)>>,
    shard_horizons: Vec<proto::PoolFeedShardHorizon>,
    owner_counters: bool,
}

/// Sends `changes` as one wire page at `position`, holding each delivered database cursor for
/// the next page. Returns whether the subscription goes on.
async fn deliver(to: Delivery<'_>, changes: PageChanges, position: Option<&FeedPosition>) -> bool {
    let Delivery { watch, node, principal, capability, pool, intervals, target_ranges, memory, position_memory, cursors, tx, shard_horizons, owner_counters } = to;
    let encoded = match position.map_or(Ok(Vec::new()), FeedPosition::encode) {
        Ok(bytes) => bytes,
        Err(err) => {
            let _ = tx.send(Err(refusal(&err))).await;
            return false;
        }
    };
    let position = proto::PoolWatchPosition {
        cell: node.access.cell().into(),
        pool: pool.to_owned(),
        intervals: intervals.to_vec(),
        root_set_version: watch.roots.versions().cell,
        feed_position: encoded.into(),
    };
    let pos_bytes = position.encoded_len() + shard_horizons.iter().map(Message::encoded_len).sum::<usize>();
    let Ok(pos_mem) = memory.try_reserve(4 * pos_bytes).ok_or_else(watch_bytes_refusal) else {
        let _ = tx.send(Err(watch_bytes_refusal())).await;
        return false;
    };
    *position_memory = Some(pos_mem);
    let row_dues = match watch.row_dues(node, principal, &changes).await {
        Ok(row_dues) => row_dues,
        Err(reason) => {
            let _ = tx.send(Err(reason)).await;
            return false;
        }
    };
    let owner_counters = if owner_counters {
        Some(owner_counters::watch_wakes(node, principal, pool, changes.counter_scopes()).await)
    } else {
        None
    };
    let release = match watch.release_feed(node, capability, target_ranges) {
        Ok(release) => release,
        Err(reason) => {
            let _ = tx.send(Err(reason)).await;
            return false;
        }
    };
    let mut changes = changes;
    let wire_changes = std::mem::take(&mut changes.by_database).into_values().map(|c| c.value).collect();
    let page = proto::PoolWatchPage {
        changes: wire_changes,
        position: Some(position),
        pool_lifecycle: Vec::new(),
        row_dues,
        shard_horizons,
        owner_counters,
    };
    // Include both message wrappers and the widest subscription id accepted by WatchSession.
    let reply_bytes = prost::encoding::message::encoded_len(1, &page);
    let frame_bytes = prost::encoding::uint64::encoded_len(1, &u64::MAX)
        + prost::encoding::key_len(6) + prost::length_delimiter_len(reply_bytes) + reply_bytes;
    if let Err(reason) = changes.check_transport(frame_bytes) {
        let _ = tx.send(Err(reason)).await;
        return false;
    }
    for cursor in page.changes.iter().filter_map(|c| c.cursor.as_ref()) {
        let bytes = 4 * (cursor.encoded_len() + std::mem::size_of::<HeldCursor>());
        let Ok(mem) = memory.try_reserve(bytes).ok_or_else(watch_bytes_refusal) else {
            let _ = tx.send(Err(watch_bytes_refusal())).await;
            return false;
        };
        cursors.insert(
            cursor.database_id.clone(),
            HeldCursor { cursor: cursor.clone(), _memory: Some(mem) },
        );
    }
    tx.send(Ok((page, release))).await.is_ok()
}
