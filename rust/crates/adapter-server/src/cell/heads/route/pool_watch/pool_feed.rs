use rtdb_budget::memory::MemoryBudget;
use rtdb_pool_feed::{
    Continuity, FeedEnd, FeedPosition, FeedSubscription, HEAD_READ_PERIOD, HeadReads, HeadSweeps, SubscriptionConfig,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::*;
use super::head_reads::{HeadRead, held_point};
use crate::protocol::{PoolFeedSubscription, status::reason_for_anomaly, watch_bytes_refusal};

/// How many followed databases one pool feed reads the heads of at once.
const HEAD_READS_IN_FLIGHT: usize = 16;

struct FeedState {
    cursors: DatabaseCursors,
    position_memory: Option<Arc<MemoryReservation>>,
    delivered: Option<FeedPosition>,
    /// What the range owners said at `delivered` about the completeness of their ranges.
    horizons: FeedHorizons,
    sweeps: HeadSweeps,
    /// How many pages this subscription has sent.
    pages: u64,
}

/// A time that every clock within its bounds has passed when a sweep of head reads starts now. What such a clock saw
/// acknowledged by then, the sweep reads.
fn sweep_start(watch: &PoolWatch, verifier: &PoolFeedVerifier) -> i64 {
    watch.wall.now().as_micros().saturating_sub(verifier.clock_spread_us()).saturating_sub(1)
}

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
        let (tx, rx) = mpsc::channel::<Reply<(Cleared<proto::PoolWatchPage>, AnswerRelease)>>(4);
        let cancellation = CancellationToken::new();
        let cancel_on_drop = cancellation.clone().drop_guard();

        let mut sweeps = HeadSweeps::new();
        if cursors.is_empty() {
            // Nothing is followed yet, so there is no head to read.
            sweeps.begin(sweep_start(self, &verifier), 0, 0);
            sweeps.finish();
        }
        let verifier = Arc::new(verifier);
        let capability = Arc::new(capability);
        let state = Arc::new(tokio::sync::Mutex::new(FeedState {
            cursors,
            position_memory: None,
            delivered: initial_position.clone(),
            horizons: FeedHorizons::new(),
            sweeps,
            pages: 0,
        }));
        let subscription = FeedSubscription::new(feed, ranges.clone(), initial_position, SubscriptionConfig::default());
        tokio::spawn(async move {
            let heads = HeadSweep {
                node: Arc::clone(&node), principal: Arc::clone(&principal), capability: Arc::clone(&capability),
                verifier: Arc::clone(&verifier), ranges: ranges.clone(), target_ranges: target_ranges.clone(),
                intervals: intervals_wire.clone(), pool: pool.clone(), memory: Arc::clone(&memory),
                state: Arc::clone(&state), tx: tx.clone(), owner_counters,
            };
            let run = subscription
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
                        let FeedState { cursors, position_memory, delivered, horizons, sweeps, pages } = &mut *state;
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
                                    .apply_feed_change(&verifier, &capability, &ranges, change, None, cursors, &mut changes)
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
                                            memory: &memory, position_memory: &mut *position_memory, cursors: &mut *cursors, pages: &mut *pages, tx: &tx,
                                            shard_horizons: Vec::new(), owner_counters,
                                        }, full, delivered.as_ref(), delivered.as_ref()).await;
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
                            memory: &memory, position_memory, cursors, pages, tx: &tx,
                            shard_horizons: wire_horizons(&feed_page.horizons, sweeps), owner_counters,
                        }, changes, delivered.as_ref(), Some(&feed_page.position)).await;
                        if sent {
                            *delivered = Some(feed_page.position.clone());
                            horizons.clone_from(&feed_page.horizons);
                        }
                        sent
                    }
                });
            let end = tokio::select! {
                biased;
                end = run => end,
                () = heads.run() => return,
            };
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

/// Reads the head of every database a pool feed has delivered or was resumed with, once every [`HEAD_READ_PERIOD`].
struct HeadSweep {
    node: Arc<NodeHeads>,
    principal: Arc<Principal>,
    capability: Arc<AdmittedCapability>,
    verifier: Arc<PoolFeedVerifier>,
    ranges: Vec<FeedInterval>,
    target_ranges: Vec<KeyRange>,
    intervals: Vec<proto::FeedKeyInterval>,
    pool: String,
    memory: Arc<MemoryBudget>,
    state: Arc<tokio::sync::Mutex<FeedState>>,
    tx: mpsc::Sender<Reply<(Cleared<proto::PoolWatchPage>, AnswerRelease)>>,
    owner_counters: bool,
}

impl HeadSweep {
    /// Returns once the feed can no longer go on, having sent why.
    async fn run(self) {
        let Some(watch) = self.node.pool_watch.as_ref() else {
            let _ = self.tx.send(Err(Reason::Unavailable(Empty {}))).await;
            return;
        };
        let mut seen = HashMap::<uuid::Uuid, HeadReads>::new();
        let mut due = watch.monotonic.now();
        loop {
            due = due.saturating_add(HEAD_READ_PERIOD).max(watch.monotonic.now());
            watch.monotonic.sleep_until(due).await;
            let followed = self.begin(watch).await;
            seen.retain(|database, _| followed.contains(database));
            let node = &self.node;
            let mut heads = stream::iter(followed)
                .map(|database| async move {
                    (database, node.access.read_feed_head(&watch.pool, database).await)
                })
                .buffer_unordered(HEAD_READS_IN_FLIGHT);
            while let Some((database, change)) = heads.next().await {
                if !self.settle(watch, database, change, seen.entry(database).or_default()).await {
                    return;
                }
            }
            if !self.claim(watch).await {
                return;
            }
        }
    }

    /// Ends a sweep, and tells the reader at once when its ranges are complete further than it was told. Returns whether
    /// the feed goes on.
    async fn claim(&self, watch: &PoolWatch) -> bool {
        let mut state = self.state.lock().await;
        let FeedState { cursors, position_memory, delivered, horizons, sweeps, pages } = &mut *state;
        let told = wire_horizons(horizons, sweeps);
        sweeps.finish();
        let shard_horizons = wire_horizons(horizons, sweeps);
        if shard_horizons == told {
            return true;
        }
        deliver(Delivery {
            watch, node: &self.node, principal: &self.principal, capability: &self.capability,
            pool: &self.pool, intervals: &self.intervals, target_ranges: &self.target_ranges,
            memory: &self.memory, position_memory, cursors, pages, tx: &self.tx,
            shard_horizons, owner_counters: self.owner_counters,
        }, PageChanges::default(), delivered.as_ref(), delivered.as_ref()).await
    }

    /// Starts a sweep over the followed databases that can still advance. They and the pages that named them are taken
    /// together, so a claim never speaks for a database that the sweep did not read.
    async fn begin(&self, watch: &PoolWatch) -> std::collections::BTreeSet<uuid::Uuid> {
        use proto::pool_watch_head::Head as WireHead;
        let mut state = self.state.lock().await;
        let followed: std::collections::BTreeSet<_> = state.cursors.values()
            .filter(|held| !held.cursor.head.as_ref().is_some_and(|head| matches!(head.head, Some(WireHead::Ended(_)))))
            .filter_map(|held| uuid::Uuid::from_slice(&held.cursor.database_id).ok())
            .collect();
        let pages = state.pages;
        state.sweeps.begin(sweep_start(watch, &self.verifier), pages, followed.len());
        followed
    }

    /// Delivers one head read at the feed's own position, which it does not move. Returns whether the feed goes on.
    async fn settle(&self, watch: &PoolWatch, database: uuid::Uuid, head: Result<Option<FeedChange>>, seen: &mut HeadReads) -> bool {
        let mut state = self.state.lock().await;
        let FeedState { cursors, position_memory, delivered, sweeps, pages, .. } = &mut *state;
        if !matches!(head, Ok(Some(_))) {
            // Unreadable, or gone from this pool. The reader was not told of either, so nothing is shown.
            sweeps.missed();
        }
        let change = head.ok().flatten();
        let Some(_read) = self.memory.try_reserve(2 * CHANGE_BYTES) else {
            let _ = self.tx.send(Err(watch_bytes_refusal())).await;
            return false;
        };
        let read = HeadRead {
            verifier: &self.verifier, capability: &self.capability, ranges: &self.ranges, database, from: 0,
        };
        let mut changes = PageChanges::default();
        if let Err(reason) = watch.settle_head(&read, change, seen, cursors, &mut changes).await {
            let _ = self.tx.send(Err(reason)).await;
            return false;
        }
        if !changes.by_database.is_empty() {
            let sent = deliver(Delivery {
                watch, node: &self.node, principal: &self.principal, capability: &self.capability,
                pool: &self.pool, intervals: &self.intervals, target_ranges: &self.target_ranges,
                memory: &self.memory, position_memory, cursors: &mut *cursors, pages, tx: &self.tx,
                shard_horizons: Vec::new(), owner_counters: self.owner_counters,
            }, changes, delivered.as_ref(), delivered.as_ref()).await;
            if !sent {
                return false;
            }
        }
        sweeps.settled(seen, held_point(cursors.get(database.as_bytes().as_slice()).map(|held| &held.cursor), 0, 0));
        true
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
    pages: &'a mut u64,
    tx: &'a mpsc::Sender<Reply<(Cleared<proto::PoolWatchPage>, AnswerRelease)>>,
    shard_horizons: Vec<proto::PoolFeedShardHorizon>,
    owner_counters: bool,
}

/// Sends `changes` as one wire page that starts at `from`, the position delivered last, and ends at `position`. It holds each
/// delivered database cursor for the next page. Returns whether the subscription goes on.
async fn deliver(to: Delivery<'_>, changes: PageChanges, from: Option<&FeedPosition>, position: Option<&FeedPosition>) -> bool {
    let Delivery { watch, node, principal, capability, pool, intervals, target_ranges, memory, position_memory, cursors, pages, tx, shard_horizons, owner_counters } = to;
    let (from, encoded) = match position_bytes(from).and_then(|from| Ok((from, position_bytes(position)?))) {
        Ok(positions) => positions,
        Err(reason) => {
            let _ = tx.send(Err(reason)).await;
            return false;
        }
    };
    let position = proto::PoolWatchPosition {
        cell: node.access.cell().into(),
        pool: pool.to_owned(),
        intervals: intervals.to_vec(),
        root_set_version: watch.roots.versions().cell,
        feed_position: encoded,
    };
    let pos_bytes = from.len() + position.encoded_len() + shard_horizons.iter().map(Message::encoded_len).sum::<usize>();
    let Ok(pos_mem) = memory.try_reserve(4 * pos_bytes).ok_or_else(watch_bytes_refusal) else {
        let _ = tx.send(Err(watch_bytes_refusal())).await;
        return false;
    };
    *position_memory = Some(pos_mem);
    let (row_dues, closure) = match watch.row_dues(node, principal, &changes).await {
        Ok(row_dues) => row_dues.split(),
        Err(reason) => {
            let _ = tx.send(Err(reason)).await;
            return false;
        }
    };
    let owner_counters_asked = owner_counters;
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
    let mut page = proto::PoolWatchPage {
        changes: wire_changes,
        position: Some(position),
        pool_lifecycle: Vec::new(),
        row_dues: row_dues.events,
        clipped_row_due_databases: row_dues.clipped,
        shard_horizons,
        owner_counters,
        from_feed_position: from,
        seal: Bytes::new(),
    };
    if let Err(reason) = watch.state_page(node, capability, &mut page, owner_counters_asked) {
        let _ = tx.send(Err(reason)).await;
        return false;
    }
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
    *pages += 1;
    tx.send(Ok((closure.over(page), release))).await.is_ok()
}
