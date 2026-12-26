#[path = "pool_feed_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_feed_step;

pub(super) use pool_feed_step::{retain_sample, sample_tail};

use std::collections::BTreeSet;

use rtdb_budget::memory::MemoryBudget;
use rtdb_pool_feed::{
    Continuity, FeedEnd, FeedPosition, FeedSubscription, HEAD_READ_PERIOD, HeadReads, HeadSweeps, SubscriptionConfig,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::*;
use super::head_reads::{HeadRead, held_point};
use crate::protocol::renewed::RENEWAL_PATIENCE;
use crate::protocol::{PoolFeedSubscription, watch_bytes_refusal};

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
    pool_feed_step::sweep_cut(watch.wall.now().as_micros(), verifier.clock_spread_us())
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
        if pool_feed_step::sample_tail(initial_position.as_ref().map(FeedPosition::is_empty)) {
            // The first page may be split. Its first part then carries this sample: an empty position would make a
            // reader resuming from it sample a later tail and lose the rest of the page.
            let sampled = feed.lookup(&selection.feed.intervals).await.map_err(feed_poll_refusal)?;
            initial_position = pool_feed_step::retain_sample(sampled.is_empty()).then_some(sampled);
        }
        let ranges = selection.feed.intervals;
        let cursors = database_cursors(selection.databases);
        let owner_counters = selection.owner_counters;
        let by_id = selection.follow;
        let intervals_wire: Vec<_> = ranges.iter().cloned().map(super::subscription::store_interval).collect();
        let pool = self.pool.clone();
        let (tx, rx) = mpsc::channel::<Reply<(Cleared<proto::PoolWatchPage>, AnswerRelease)>>(4);
        let cancellation = CancellationToken::new();
        let cancel_on_drop = cancellation.clone().drop_guard();

        let mut sweeps = HeadSweeps::new();
        if pool_feed_step::empty_sweep(cursors.len()) {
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
                state: Arc::clone(&state), tx: tx.clone(), owner_counters, by_id,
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
                        let reader = FeedReader {
                            node: &node, principal: &principal, capability: &capability, verifier: &verifier, ranges: &ranges,
                        };
                        for change in &feed_page.changes {
                            loop {
                                match watch
                                    .apply_feed_change(&reader, change, None, cursors, &mut changes)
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
                                            shard_horizons: Vec::new(), owner_counters, not_covered: Vec::new(),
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
                            shard_horizons: wire_horizons(&feed_page.horizons, sweeps), owner_counters, not_covered: Vec::new(),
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

        Ok(until_refused(rx, cancel_on_drop))
    }
}

/// The pages of a feed up to the refusal that ends it. A watch has no end of its own, so a feed that stops without a
/// reason, as one whose task failed does, is refused too: its reader would else take what it has for all there is.
fn until_refused<T: Send + 'static>(
    pages: mpsc::Receiver<Reply<T>>, running: tokio_util::sync::DropGuard,
) -> stream::BoxStream<'static, Reply<T>> {
    stream::unfold(Some((pages, running)), |feed| async move {
        let (mut pages, running) = feed?;
        let received = pages.recv().await;
        Some(pool_feed_step::receive(received, (pages, running), Reason::Unavailable(Empty {})))
    }).boxed()
}

#[cfg(test)]
#[tokio::test]
async fn a_feed_that_stops_without_a_reason_is_refused() {
    let (pages, received) = mpsc::channel(4);
    pages.send(Ok(1)).await.unwrap();
    drop(pages);
    let told: Vec<Reply<u8>> = until_refused(received, CancellationToken::new().drop_guard()).collect().await;
    assert_eq!(told, [Ok(1), Err(Reason::Unavailable(Empty {}))]);
}

#[cfg(test)]
#[tokio::test]
async fn a_refusal_ends_the_feed_even_with_a_buffered_page() {
    let (pages, received) = mpsc::channel(2);
    pages.send(Err(Reason::Forbidden(Empty {}))).await.unwrap();
    pages.send(Ok(1)).await.unwrap();
    drop(pages);
    let cancelled = CancellationToken::new();
    let told: Vec<Reply<u8>> = until_refused(received, cancelled.clone().drop_guard()).collect().await;
    assert_eq!(told, [Err(Reason::Forbidden(Empty {}))]);
    assert!(cancelled.is_cancelled());
}

/// Reads the head of every database a pool feed has delivered, was resumed with or was asked for by id, once every
/// [`HEAD_READ_PERIOD`]. The first read of those asked for by id starts at once. The feed's position was sampled or given
/// before that, so a change is in the head that is read here or lies after the position.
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
    /// The databases the reader asked for by id.
    by_id: BTreeSet<uuid::Uuid>,
}

/// The heads one sweep reads.
struct Round {
    /// The databases whose cursor is held. The sweep's claim counts them.
    followed: BTreeSet<uuid::Uuid>,
    /// Those of `followed` that this feed has not found to be the reader's yet: it knows them from the request alone.
    unproved: BTreeSet<uuid::Uuid>,
    /// The databases asked for by id whose cursor is not held. No claim speaks of them.
    unheld: BTreeSet<uuid::Uuid>,
}

fn followed_database(held: &HeldCursor) -> Option<uuid::Uuid> {
    use proto::pool_watch_head::Head as WireHead;
    let ended = held.cursor.head.as_ref().map(|head| matches!(head.head, Some(WireHead::Ended(_))));
    if !pool_feed_step::can_advance(ended) { return None; }
    uuid::Uuid::from_slice(&held.cursor.database_id).ok()
}

impl HeadSweep {
    /// Returns once the feed can no longer go on, having sent why.
    async fn run(self) {
        use pool_feed_step::FirstRead;

        let Some(watch) = self.node.pool_watch.as_ref() else {
            let _ = self.tx.send(Err(Reason::Unavailable(Empty {}))).await;
            return;
        };
        let mut seen = HashMap::<uuid::Uuid, HeadReads>::new();
        // The databases asked for by id that the reader was told are not covered.
        let mut told = BTreeSet::new();
        let mut due = watch.monotonic.now();
        let mut at_once = pool_feed_step::read_immediately(self.by_id.len());
        loop {
            if !std::mem::take(&mut at_once) {
                due = due.saturating_add(HEAD_READ_PERIOD).max(watch.monotonic.now());
                watch.monotonic.sleep_until(due).await;
            }
            let Round { followed, unproved, unheld } = self.begin(watch).await;
            let unproved = &unproved;
            // A change that named one took the statement back.
            told.retain(|database| !followed.contains(database));
            let sweep = &self;
            seen.retain(|database, _| followed.contains(database));
            let mut not_covered = BTreeSet::new();
            let mut heads = stream::iter(unheld)
                .map(|database| async move { (database, sweep.read_covered(watch, database).await) })
                .buffer_unordered(HEAD_READS_IN_FLIGHT);
            while let Some((database, head)) = heads.next().await {
                match pool_feed_step::first_read(head, told.contains(&database)) {
                    FirstRead::Open(change) => {
                        told.remove(&database);
                        if !self.open(watch, database, change).await {
                            return;
                        }
                    }
                    FirstRead::Missing => {
                        not_covered.insert(database);
                    }
                    FirstRead::Retry => {}
                }
            }
            drop(heads);
            let mut heads = stream::iter(followed)
                .map(|database| async move {
                    let head = if unproved.contains(&database) {
                        sweep.read_covered(watch, database).await
                    } else {
                        sweep.node.access.read_feed_head(&watch.pool, database).await
                    };
                    (database, head)
                })
                .buffer_unordered(HEAD_READS_IN_FLIGHT);
            while let Some((database, change)) = heads.next().await {
                if pool_feed_step::report_missing(matches!(change, Ok(None)), self.by_id.contains(&database)) {
                    not_covered.insert(database);
                }
                if !self.settle(watch, database, change, seen.entry(database).or_default()).await {
                    return;
                }
            }
            drop(heads);
            // All at once, so the time of an answer does not tell which of the reasons it has.
            if !self.tell_not_covered(watch, not_covered.iter().copied().collect()).await {
                return;
            }
            told.extend(not_covered);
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
            shard_horizons, owner_counters: self.owner_counters, not_covered: Vec::new(),
        }, PageChanges::default(), delivered.as_ref(), delivered.as_ref()).await
    }

    /// The present head of a database that only the request named, or `None` when this feed does not serve it to the caller. The caller's
    /// right to the database is the one decision of the head answers and of a database subscription
    /// ([`PoolWatch::covered_birth`]). The interval, and again the right, are those of every delivered advance.
    async fn read_covered(&self, watch: &PoolWatch, database: uuid::Uuid) -> Result<Option<FeedChange>> {
        let Some(birth) = watch.covered_birth(&self.node, &self.principal, database).await? else { return Ok(None) };
        if !self.ranges.iter().any(|range| range.contains(&birth)) {
            return Ok(None);
        }
        self.node.access.read_feed_head(&watch.pool, database).await
    }

    /// Delivers the present head of a database asked for by id. A head that the log cannot supply now is read again by the
    /// next sweep and ends no feed, because the reader was told nothing of the database.
    async fn open(&self, watch: &PoolWatch, database: uuid::Uuid, change: FeedChange) -> bool {
        let mut state = self.state.lock().await;
        self.deliver_head(watch, &mut state, database, Some(change), &mut HeadReads::new(), true).await
    }

    /// Tells the reader which databases it asked for by id are not covered, and forgets their cursors. A change that names
    /// one again starts from its present head.
    async fn tell_not_covered(&self, watch: &PoolWatch, databases: Vec<uuid::Uuid>) -> bool {
        if databases.is_empty() {
            return true;
        }
        let mut state = self.state.lock().await;
        let FeedState { cursors, position_memory, delivered, pages, .. } = &mut *state;
        for database in &databases {
            cursors.remove(database.as_bytes().as_slice());
        }
        deliver(Delivery {
            watch, node: &self.node, principal: &self.principal, capability: &self.capability,
            pool: &self.pool, intervals: &self.intervals, target_ranges: &self.target_ranges,
            memory: &self.memory, position_memory, cursors, pages, tx: &self.tx,
            shard_horizons: Vec::new(), owner_counters: self.owner_counters,
            not_covered: databases.iter().map(|database| Bytes::copy_from_slice(database.as_bytes())).collect(),
        }, PageChanges::default(), delivered.as_ref(), delivered.as_ref()).await
    }

    /// Starts a sweep over the followed databases that can still advance. They and the pages that named them are taken
    /// together, so a claim never speaks for a database that the sweep did not read.
    async fn begin(&self, watch: &PoolWatch) -> Round {
        let mut state = self.state.lock().await;
        let followed: BTreeSet<_> = state.cursors.values()
            .filter_map(followed_database)
            .collect();
        let pages = state.pages;
        state.sweeps.begin(sweep_start(watch, &self.verifier), pages, followed.len());
        let unheld = self.by_id.iter().copied()
            .filter(|database| !state.cursors.contains_key(database.as_bytes().as_slice())).collect();
        let unproved = followed.iter().copied()
            .filter(|database| pool_feed_step::needs_proof(
                state.cursors.get(database.as_bytes().as_slice()).map(|held| held.admitted),
            )).collect();
        Round { followed, unproved, unheld }
    }

    /// Delivers one head read at the feed's own position, which it does not move. Returns whether the feed goes on.
    async fn settle(&self, watch: &PoolWatch, database: uuid::Uuid, head: Result<Option<FeedChange>>, seen: &mut HeadReads) -> bool {
        let mut state = self.state.lock().await;
        if !matches!(head, Ok(Some(_))) {
            // Unreadable, or gone from this pool. The reader was not told of either, so nothing is shown.
            state.sweeps.missed();
        } else if let Some(held) = state.cursors.get_mut(database.as_bytes().as_slice()) {
            held.admitted = true;
        }
        if !self.deliver_head(watch, &mut state, database, head.ok().flatten(), seen, false).await {
            return false;
        }
        let FeedState { cursors, sweeps, .. } = &mut *state;
        sweeps.settled(seen, held_point(cursors.get(database.as_bytes().as_slice()).map(|held| &held.cursor), 0, 0));
        true
    }

    async fn refuse_head(&self, reason: Reason) -> bool {
        let _ = self.tx.send(Err(reason)).await;
        false
    }

    /// Judges one head read against what the reader holds and delivers what is missing. Returns whether the feed goes on.
    async fn deliver_head(
        &self, watch: &PoolWatch, state: &mut FeedState, database: uuid::Uuid, change: Option<FeedChange>, seen: &mut HeadReads,
        by_id: bool,
    ) -> bool {
        let FeedState { cursors, position_memory, delivered, pages, .. } = state;
        let Some(_read) = self.memory.try_reserve(2 * CHANGE_BYTES) else {
            return self.refuse_head(watch_bytes_refusal()).await;
        };
        let read = HeadRead {
            reader: FeedReader {
                node: &self.node, principal: &self.principal, capability: &self.capability, verifier: &self.verifier,
                ranges: &self.ranges,
            },
            database, from: 0, by_id,
        };
        let mut changes = PageChanges::default();
        if let Err(reason) = watch.settle_head(&read, change, seen, cursors, &mut changes).await {
            return self.refuse_head(reason).await;
        }
        if pool_feed_step::send_changes(changes.by_database.len()) {
            let sent = deliver(Delivery {
                watch, node: &self.node, principal: &self.principal, capability: &self.capability,
                pool: &self.pool, intervals: &self.intervals, target_ranges: &self.target_ranges,
                memory: &self.memory, position_memory, cursors: &mut *cursors, pages, tx: &self.tx,
                shard_horizons: Vec::new(), owner_counters: self.owner_counters, not_covered: Vec::new(),
            }, changes, delivered.as_ref(), delivered.as_ref()).await;
            if !sent {
                return false;
            }
        }
        true
    }
}

fn feed_end_refusal(end: FeedEnd) -> Option<Reason> {
    let fault = match end {
        FeedEnd::NotInScope | FeedEnd::StorageDenied { .. } => FeedFault::NotInScope,
        FeedEnd::MalformedRequest => FeedFault::Malformed,
        FeedEnd::Unavailable { .. } => FeedFault::Keeper,
        FeedEnd::Corrupted | FeedEnd::MalformedFrame { .. } => FeedFault::Corrupted,
        FeedEnd::Cancelled => return None,
    };
    Some(super::feed_reason(fault).unwrap_or(Reason::Unavailable(Empty {})))
}

#[cfg(test)]
#[test]
fn keeper_outages_and_invalid_frames_are_distinct_from_cancellation() {
    assert_eq!(feed_end_refusal(FeedEnd::Cancelled), None);
    assert_eq!(feed_end_refusal(FeedEnd::Unavailable { position: None }), Some(Reason::Unavailable(Empty {})));
    assert_eq!(feed_end_refusal(FeedEnd::Corrupted), Some(Reason::IncompleteHistory(Empty {})));
    assert_eq!(feed_end_refusal(FeedEnd::MalformedFrame { detail: String::new() }), Some(Reason::IncompleteHistory(Empty {})));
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
    /// The databases asked for by id that this page says are not covered.
    not_covered: Vec<Bytes>,
    owner_counters: bool,
}

/// Sends `changes` as one wire page that starts at `from`, the position delivered last, and ends at `position`. It holds each
/// delivered database cursor for the next page. Returns whether the subscription goes on.
async fn deliver(to: Delivery<'_>, changes: PageChanges, from: Option<&FeedPosition>, position: Option<&FeedPosition>) -> bool {
    let Delivery { watch, node, principal, capability, pool, intervals, target_ranges, memory, position_memory, cursors, pages, tx, shard_horizons, not_covered, owner_counters } = to;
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
    // The page is ready and stays here until the caller's account is known to hold.
    let renewed = tokio::select! {
        biased;
        renewed = Renewed::within(principal, RENEWAL_PATIENCE, watch.monotonic.as_ref(), watch.wall.as_ref()) => renewed,
        () = tx.closed() => return false,
    };
    let release = match renewed.map_err(|error| refusal(&error)).and_then(|renewed| watch.release_feed(node, renewed, target_ranges)) {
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
        not_covered,
        shard_horizons,
        owner_counters,
        from_feed_position: from,
        seal: Bytes::new(),
        listed: None,
    }.counted();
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
            HeldCursor { cursor: cursor.clone(), admitted: true, _memory: Some(mem) },
        );
    }
    *pages += 1;
    tx.send(Ok((closure.over(page), release))).await.is_ok()
}
