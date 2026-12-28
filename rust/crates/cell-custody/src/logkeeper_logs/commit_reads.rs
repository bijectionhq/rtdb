//! What a node reads once for all the pool-feed subscribers on it: the keepers' commits, the heads that they name, the feed
//! keys of the databases, and which keepers there are.
//!
//! Subscribers that have read everything ask each keeper the same question four times a second, and every subscriber that a
//! commit wakes reads the same head. [`CommitReads`] joins equal questions that are in flight, and answers from the last end of
//! a keeper's log for one [`COMMIT_POLL_PERIOD`]. A read is polled by those who wait for it, never by a task of its own, and
//! dropping the last of them drops the read.
//!
//! It is sharing below the port `rtdb_pool_feed::CommitSource`, and no broker: `rtdb_pool_feed` alone decides what to read next.
//!
//! No keeper names the others, so [`Roster`] learns them from the members of open segments.

#[path = "commit_reads_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod commit_reads_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod commit_reads_w49_step;

use std::{collections::BTreeMap, sync::{Arc, Weak}, time::Duration};

use bytes::Bytes;
use futures::{StreamExt, future::{BoxFuture, FutureExt, Shared, WeakShared}, stream};
use {logkeeper_proto::{CommitPage, Head, ReadResult}, logkeeper_contract::{KeeperId, Lsn, SegmentId, StoreIncarnation}};
use bijection_effects::{Monotonic, Tick};
use parking_lot::Mutex;
use rtdb_pool_feed::{COMMIT_POLL_PERIOD, DatabasePage, FeedChange, HEAD_READ_PERIOD, KeeperRoster};
use rtdb_value::error::Result;
use uuid::Uuid;

use super::logkeeper_logs_w42_step::roster_due;
use commit_reads_step::{absent_from_pass, clear_feed_keys, lands, next_flight, remaining_seats, still_ends};
use commit_reads_w49_step::{ListingFailure, Progress, advance, listing_failure};

/// How many feed keys are kept. A key never changes, so they are only dropped for room.
const FEED_KEYS: usize = 64 * 1024;

/// How many heads one part of a pass over the pool reads, and how many of them at the same time.
const PART: usize = 1024;
const HEADS_AT_ONCE: usize = 16;

/// One question to a keeper.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct PageAsk {
    pub(super) keeper: KeeperId,
    pub(super) since: u64,
    pub(super) max: u32,
}

/// Where the log of a keeper ended.
#[derive(Clone, Copy)]
struct KeeperEnd {
    store: StoreIncarnation,
    wal_seq: u64,
    /// When the read that saw it began.
    read: Tick,
}

/// The commit that a head read follows.
type Commit = (Uuid, SegmentId, Lsn);

/// Monitor Object: the reads of the keepers and the heads that callers on this node share.
pub(super) struct CommitReads {
    pages: Flights<PageAsk, ReadResult<CommitPage>>,
    ends: Mutex<BTreeMap<KeeperId, KeeperEnd>>,
    heads: Flights<Commit, Result<Option<FeedChange>>>,
    feed_keys: Mutex<BTreeMap<Uuid, Bytes>>,
    pub(super) roster: Roster,
}

impl CommitReads {
    pub(super) fn new() -> Self {
        Self {
            pages: Flights::new(), ends: Mutex::default(), heads: Flights::new(), feed_keys: Mutex::default(), roster: Roster::new(),
        }
    }

    /// The answer to `ask`. `read` asks the keeper, if nobody is doing so and its log did not just end there.
    pub(super) async fn page(
        &self, clock: &dyn Monotonic, ask: PageAsk, read: impl FnOnce() -> BoxFuture<'static, ReadResult<CommitPage>>,
    ) -> ReadResult<CommitPage> {
        let now = clock.now();
        let end = self.ends.lock().get(&ask.keeper).copied();
        if let Some(end) = end && still_ends(
            end.wal_seq, ask.since, now.saturating_duration_since(end.read).as_nanos(), COMMIT_POLL_PERIOD.as_nanos(),
        ) {
            return Ok(CommitPage { store: end.store, from_wal_seq: end.wal_seq, next_wal_seq: end.wal_seq, commits: Vec::new() });
        }
        let page = self.pages.join(ask, read).await?;
        if page.is_current() {
            self.ends.lock().insert(ask.keeper, KeeperEnd { store: page.store, wal_seq: page.next_wal_seq, read: now });
        }
        Ok(page)
    }

    /// What `read` says of `db`. Those who follow the same commit share it. Without a commit nothing says that a read in
    /// flight is recent enough, so each such caller reads itself.
    pub(super) async fn head(
        &self, db: Uuid, claim: Option<(SegmentId, Lsn)>, read: impl FnOnce() -> BoxFuture<'static, Result<Option<FeedChange>>>,
    ) -> Result<Option<FeedChange>> {
        let told = match claim {
            Some((segment, end)) => self.heads.join((db, segment, end), read).await?,
            None => read().await?,
        };
        self.roster.known.lock().learn(db, told.as_ref().and_then(|change| open_members(&change.head)));
        Ok(told)
    }

    pub(super) fn feed_key(&self, db: Uuid) -> Option<Bytes> { self.feed_keys.lock().get(&db).cloned() }

    pub(super) fn keep_feed_key(&self, db: Uuid, feed_key: Bytes) {
        let mut kept = self.feed_keys.lock();
        if clear_feed_keys(kept.len(), FEED_KEYS) {
            kept.clear();
        }
        kept.insert(db, feed_key);
    }
}

/// The keepers of the segment that `head` has open.
pub(super) fn open_members(head: &Head) -> Option<Vec<KeeperId>> {
    match head {
        Head::Open { genesis, .. } => Some(genesis.members.iter().map(|member| member.keeper).collect()),
        Head::Sealed { .. } | Head::Ended { .. } => None,
    }
}

/// What a pass over the heads of the pool reads.
#[async_trait::async_trait]
pub(super) trait PoolHeads: Send + Sync {
    /// Some databases of the pool after `after`.
    async fn part(&self, after: Option<Uuid>, limit: usize) -> Result<DatabasePage>;

    /// The keepers of the segment that `db` has open. `None` where it has none, or the pool does not hold it.
    async fn members(&self, db: Uuid) -> Result<Option<Vec<KeeperId>>>;
}

/// Monitor Object: the keepers that hold an open segment of the pool.
///
/// A head that a subscriber reads adds its keepers at once. A keeper that only holds databases nobody read is found by a pass
/// over all heads, of which the callers carry out one part per [`HEAD_READ_PERIOD`]. The first pass takes no pauses.
pub(super) struct Roster {
    known: Mutex<Known>,
    pass: tokio::sync::Mutex<Pass>,
}

/// How far the pass over the heads got.
#[derive(Default)]
struct Pass {
    after: Option<Uuid>,
    /// A head of this pass could not be read.
    missed: bool,
    due: Option<Tick>,
}

#[derive(Default)]
struct Known {
    open: BTreeMap<Uuid, Seen>,
    /// How many open segments each keeper holds.
    seats: BTreeMap<KeeperId, usize>,
    /// The number of the pass that runs, or of the last one.
    pass: u64,
    /// A pass has ended.
    passed: bool,
    /// The last pass that ended read every head.
    complete: bool,
}

struct Seen {
    keepers: Vec<KeeperId>,
    /// The pass in which the head was last read.
    pass: u64,
}

impl Known {
    fn learn(&mut self, db: Uuid, keepers: Option<Vec<KeeperId>>) {
        if let Some(seen) = self.open.remove(&db) {
            self.leave(&seen.keepers);
        }
        if let Some(keepers) = keepers {
            for keeper in &keepers {
                *self.seats.entry(*keeper).or_default() += 1;
            }
            self.open.insert(db, Seen { keepers, pass: self.pass });
        }
    }

    /// The head of `db` could not be read, so what is known of it stays.
    fn keep(&mut self, db: Uuid) {
        if let Some(seen) = self.open.get_mut(&db) {
            seen.pass = self.pass;
        }
    }

    fn leave(&mut self, keepers: &[KeeperId]) {
        for keeper in keepers {
            if let Some(held) = self.seats.get_mut(keeper) {
                match remaining_seats(*held) {
                    Some(left) => *held = left,
                    None => { self.seats.remove(keeper); }
                }
            }
        }
    }

    /// Ends the pass. A database that neither it nor a subscriber came across is no longer in the pool.
    fn end(&mut self, complete: bool) {
        let gone: Vec<Uuid> = self.open.iter().filter(|(_, seen)| absent_from_pass(seen.pass, self.pass)).map(|(db, _)| *db).collect();
        for db in gone {
            self.learn(db, None);
        }
        self.passed = true;
        self.complete = complete;
    }

    fn roster(&self) -> KeeperRoster {
        KeeperRoster { keepers: self.seats.keys().copied().collect(), complete: self.complete }
    }
}

impl Roster {
    fn new() -> Self { Self { known: Mutex::default(), pass: tokio::sync::Mutex::default() } }

    /// The keepers known now, after a part of the pass over the heads if one is due.
    pub(super) async fn keepers(&self, heads: &dyn PoolHeads, clock: &dyn Monotonic) -> Result<KeeperRoster> {
        let passed = self.known.lock().passed;
        // Before the first pass ended there is more to find with every part, so the callers take turns.
        let turn = if passed { self.pass.try_lock().ok() } else { Some(self.pass.lock().await) };
        if let Some(mut pass) = turn {
            let remaining = pass.due.map(|due| due.saturating_duration_since(clock.now()).as_nanos());
            if roster_due(remaining) {
                self.read_part(&mut pass, heads, clock).await?;
            }
        }
        Ok(self.known.lock().roster())
    }

    /// Reads one part. Only a part that was read moves the pass on, so one that is dropped halfway is read again.
    async fn read_part(&self, pass: &mut Pass, heads: &dyn PoolHeads, clock: &dyn Monotonic) -> Result<()> {
        if pass.after.is_none() {
            self.known.lock().pass += 1;
            pass.missed = false;
        }
        let part = match heads.part(pass.after, PART).await {
            Ok(part) => part,
            Err(error) => {
                let failure = listing_failure(self.known.lock().passed, error);
                let error = match failure {
                    ListingFailure::Propagate(error) => return Err(error),
                    ListingFailure::Retry(error) => error,
                };
                tracing::warn!(code = %error.code.name, "The pool's databases could not be listed for their keepers; it is retried");
                pass.due = Some(clock.now().saturating_add(HEAD_READ_PERIOD));
                return Ok(());
            }
        };
        let last = part.databases.last().copied();
        self.read_heads(pass, heads, part.databases).await;
        let mut known = self.known.lock();
        match advance(last, part.more, pass.missed) {
            Progress::Continue(after) => pass.after = Some(after),
            Progress::End(complete) => {
                pass.after = None;
                known.end(complete);
            }
        }
        pass.due = known.passed.then(|| clock.now().saturating_add(HEAD_READ_PERIOD));
        Ok(())
    }

    async fn read_heads(&self, pass: &mut Pass, heads: &dyn PoolHeads, databases: Vec<Uuid>) {
        let mut read = stream::iter(databases)
            .map(|db| async move { (db, heads.members(db).await) }).buffer_unordered(HEADS_AT_ONCE);
        while let Some((db, members)) = read.next().await {
            match members {
                Ok(members) => self.known.lock().learn(db, members),
                Err(error) => {
                    tracing::warn!(%db, code = %error.code.name, "A head could not be read for its keepers");
                    self.known.lock().keep(db);
                    pass.missed = true;
                }
            }
        }
    }
}

/// In-flight reads keyed by what they read. Joining a key with a read in flight shares that read; otherwise `start`
/// begins one. A read leaves the map when it completes or when its last caller drops it.
struct Flights<K, V> {
    open: Arc<Mutex<Open<K, V>>>,
}

struct Open<K, V> {
    flights: BTreeMap<K, Flight<V>>,
    started: u64,
}

struct Flight<V> {
    id: u64,
    read: WeakShared<BoxFuture<'static, V>>,
}

impl<K, V> Flights<K, V>
where
    K: Ord + Clone + Send + 'static,
    V: Clone + Send + Sync + 'static,
{
    fn new() -> Self {
        Self { open: Arc::new(Mutex::new(Open { flights: BTreeMap::new(), started: 0 })) }
    }

    fn join(&self, key: K, start: impl FnOnce() -> BoxFuture<'static, V>) -> Shared<BoxFuture<'static, V>> {
        let mut open = self.open.lock();
        if let Some(read) = open.flights.get(&key).and_then(|flight| flight.read.upgrade()) {
            return read;
        }
        open.started = next_flight(open.started);
        let id = open.started;
        let landing = Landing { open: Arc::downgrade(&self.open), key: Some(key.clone()), id };
        let read = start();
        let shared = async move {
            let _landing = landing;
            read.await
        }
        .boxed()
        .shared();
        if let Some(read) = shared.downgrade() { open.flights.insert(key, Flight { id, read }); }
        shared
    }

    #[cfg(test)]
    fn in_flight(&self) -> usize {
        self.open.lock().flights.len()
    }
}

/// Takes its read out of the map once the read completes or its last caller drops it, unless a later read of the same
/// key already took its place.
struct Landing<K: Ord, V> {
    open: Weak<Mutex<Open<K, V>>>,
    key: Option<K>,
    id: u64,
}

impl<K: Ord, V> Drop for Landing<K, V> {
    fn drop(&mut self) {
        let (Some(open), Some(key)) = (self.open.upgrade(), self.key.take()) else { return };
        let mut open = open.lock();
        if lands(open.flights.get(&key).map(|flight| flight.id), self.id) {
            open.flights.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests;
