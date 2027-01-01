//! The reader of the pool feed. It pulls from each keeper the commits that keeper's write-ahead log holds, and reads the
//! head of every database they name.
//!
//! One keeper's word proves nothing: it can name a commit that no quorum holds, or name none. So a commit only says which
//! database to read, and what a page tells comes from that database's register and from a quorum of its segment's keepers.
//! In the other direction every commit is on a quorum of keepers, so while one of them answers, it is named.
//!
//! A page that does not go on from where the reader stands can hide commits of any database. The reader then reads every
//! head of the pool ([`super::FeedPosition`] keeps how far that got), so a gap costs reads and no change is passed over.
//!
//! A head that changed without a commit is named by no keeper. Followers find it by their own reads of the heads
//! ([`super::HeadReads`]).

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex, MutexGuard, PoisonError}, time::Duration};

use async_trait::async_trait;
use bijection_effects::Tick;
use bytes::Bytes;
use futures::future::{join_all, try_join_all};
use rtdb_log::{CommitHint, SourceId, StorageRefusal};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_domain::feed_key::FeedInterval;

use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::{FeedChange, FeedChanges, FeedPage, FeedPageEnd, FeedPollError, errors, page_step, ring_step};
use super::page_step::Poll;
use super::position::{FeedPosition, KeeperCursor, KeeperPoint};

mod pending;
use pending::Pending;

/// How often a reader that has read everything asks the keepers again.
pub const COMMIT_POLL_PERIOD: Duration = Duration::from_millis(250);

/// How often one page asks a keeper that always has more. The next page goes on.
const PAGE_ROUNDS: usize = 16;
const MAX_COMMITS: u32 = 128;

/// How many pages a new reader passes at most to stand at the end of each keeper's log. A reader that stands earlier is
/// told again of commits that it did not need.
const LOOKUP_ROUNDS: usize = 64;

/// How many heads one page reads at the same time.
const HEADS_AT_ONCE: usize = 16;

/// The keepers whose commits make up the feed of a pool.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeeperRoster {
    pub keepers: Vec<SourceId>,
    /// Every open segment of the pool was read for its members, so a keeper that is not here holds none of them.
    pub complete: bool,
}

impl KeeperRoster {
    fn page_due(&self, position: &FeedPosition) -> bool {
        let joined = self.keepers.iter().any(|keeper| !position.holds(*keeper));
        let missing = position.cursors().iter().any(|held| !self.keepers.contains(&held.keeper));
        page_step::page_due(position.owes_heads(), joined, self.complete, missing)
    }
}

/// Some databases of the pool in the order of their ids.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatabasePage {
    pub databases: Vec<Uuid>,
    /// Others follow. Never true for a page without databases.
    pub more: bool,
}

/// What the pool feed reads.
#[async_trait]
pub trait CommitSource: Send + Sync {
    /// The keepers to read.
    async fn keepers(&self) -> Result<KeeperRoster>;

    /// The commits that `keeper` holds for the pool after `since` ([`the keeper commit feed`]). It answers at once.
    async fn read_commits(&self, keeper: SourceId, since: u64, max: u32) -> std::result::Result<rtdb_log::CommitPage, StorageRefusal>;

    /// The feed key that `db` was born with, from its birth record. `None` for a database without one, which no feed tells.
    async fn feed_key(&self, db: Uuid) -> Result<Option<Bytes>>;

    /// The databases of the pool after `after`.
    async fn databases(&self, after: Option<Uuid>, limit: usize) -> Result<DatabasePage>;

    /// What the register of `db` and the keepers of its segment say now. `None` once the pool no longer holds it. The reads
    /// begin after the commit of `claim`, or after this call where there is no claim. So callers with one claim can share them.
    async fn observe(&self, db: Uuid, feed_key: Bytes, claim: Option<Lsn>) -> Result<Option<FeedChange>>;
}

/// The request start belongs to the shared keeper read, even if a later waiter is the first to receive the answer.
#[derive(Debug)]
struct KeeperReply {
    started: Tick,
    page: rtdb_log::CommitPage,
}

impl std::ops::Deref for KeeperReply {
    type Target = rtdb_log::CommitPage;

    fn deref(&self) -> &Self::Target { &self.page }
}

type CommitPage = Arc<KeeperReply>;

/// One confirmed end per keeper, for pacing waits only.
/// A hit never moves its timestamp. Entries for departed keepers age out on the next sweep.
#[derive(Default)]
struct KeeperEnds {
    swept: Option<Tick>,
    pages: BTreeMap<SourceId, CommitPage>,
}

impl KeeperEnds {
    fn recent(&mut self, cursor: &KeeperCursor, now: Tick) -> Option<CommitPage> {
        let fresh = |at| page_step::fresh_end(now.saturating_duration_since(at).as_nanos(), COMMIT_POLL_PERIOD.as_nanos());
        if !self.swept.is_some_and(fresh) {
            self.pages.retain(|_, page| fresh(page.started));
            self.swept = Some(now);
        }
        let page = self.pages.get(&cursor.keeper)?;
        let joined = matches!(cursor.point, KeeperPoint::Joined);
        page_step::reuse_end(joined, fresh(page.started), cursor.is_continued_by(page)).then(|| Arc::clone(page))
    }

    fn remember(&mut self, page: &CommitPage) {
        let source = page.from.source;
        if self.pages.get(&source).is_some_and(|held| page_step::keep_end(held.started > page.started, Arc::ptr_eq(held, page))) {
            return;
        }
        self.pages.insert(source, Arc::clone(page));
    }
}

/// The databases that a reader may be told of.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FeedSelection {
    Intervals(Vec<FeedInterval>),
    Database(Uuid),
}

impl FeedSelection {
    fn may_tell(&self, db: Uuid) -> bool {
        match self {
            Self::Intervals(_) => true,
            Self::Database(selected) => *selected == db,
        }
    }

    fn tells(&self, db: Uuid, feed_key: &[u8]) -> bool {
        match self {
            Self::Intervals(intervals) => intervals.iter().any(|interval| interval.contains(feed_key)),
            Self::Database(selected) => *selected == db,
        }
    }
}

/// How a wait for commits ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitWait {
    /// There is a page to read.
    Due,
    /// No keeper named a selected database in time.
    Elapsed,
}

/// The commits of one database on one page.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Named {
    keeper: SourceId,
    wal_seq: u64,
    /// The commit that the others are not after, and `None` where they are of several segments.
    claim: Option<Lsn>,
}

/// One page while it is read.
struct Reading {
    position: FeedPosition,
    /// The keepers that had nothing more to tell.
    current: BTreeSet<SourceId>,
    refused: BTreeMap<SourceId, StorageRefusal>,
    named: BTreeMap<Uuid, Named>,
    /// The commits that the page still takes.
    left: usize,
}

impl Reading {
    fn is_open(&self, keeper: SourceId) -> bool {
        page_step::keeper_open(self.current.contains(&keeper), self.refused.contains_key(&keeper))
    }

    fn open(&self) -> Vec<KeeperCursor> {
        self.position.cursors().iter().filter(|held| self.is_open(held.keeper)).copied().collect()
    }

    fn take(&mut self, selection: &FeedSelection, keeper: SourceId, reply: std::result::Result<CommitPage, StorageRefusal>) {
        let page = match reply {
            Ok(page) => page,
            Err(cause) => {
                self.refused.insert(keeper, cause);
                return;
            }
        };
        self.position.take(keeper, &page);
        if page.is_current() {
            self.current.insert(keeper);
        }
        self.charge(selection, keeper, &page);
    }

    /// Charges every commit of the page, and names the databases that the reader may be told of.
    fn charge(&mut self, selection: &FeedSelection, keeper: SourceId, page: &CommitPage) {
        self.left = page_step::charge_commits(self.left, page.hints.len());
        for commit in &page.hints {
            let db = commit.database.uuid();
            if selection.may_tell(db) {
                self.name(db, Named { keeper, wal_seq: page.next.sequence, claim: Some(commit.through) });
            }
        }
    }

    fn name(&mut self, db: Uuid, named: Named) {
        self.named.entry(db).and_modify(|held| match (held.claim, named.claim) {
            (Some(through), Some(end)) => {
                if through < end {
                    *held = named;
                }
            }
            _ => held.claim = None,
        }).or_insert(named);
    }

    /// Ends the reading of keepers that hold no open segment of the pool. One that told everything is not missed. One that
    /// refuses may have held a commit that this reader never saw.
    fn dismiss(&mut self, roster: &KeeperRoster) {
        if !roster.complete {
            return;
        }
        let gone: Vec<SourceId> = self.position.cursors().iter().map(|held| held.keeper)
            .filter(|keeper| !roster.keepers.contains(keeper)).collect();
        for keeper in gone {
            self.depart(keeper);
        }
    }

    fn depart(&mut self, keeper: SourceId) {
        let (leaves, owes) = page_step::departure(self.refused.contains_key(&keeper), self.current.contains(&keeper));
        if owes {
            self.position.owe_heads();
        }
        if leaves {
            self.position.leave(keeper);
        }
    }

    /// The refusal that stands for the page where no keeper answered it.
    fn refusal(&self) -> Option<StorageRefusal> {
        let silent = self.position.cursors().iter().all(|held| self.refused.contains_key(&held.keeper));
        page_step::page_refusal(silent, worst(self.refused.values()))
    }
}

/// The feed of one pool.
pub struct PoolFeed {
    pub(crate) clock: Arc<dyn bijection_effects::Monotonic>,
    source: Arc<Observations>,
    batches: Arc<Pending<Batch, std::result::Result<FeedChanges, FeedPollError>>>,
    ends: Mutex<KeeperEnds>,
}

impl PoolFeed {
    pub fn new(clock: Arc<dyn bijection_effects::Monotonic>, source: Arc<dyn CommitSource>) -> Self {
        let source = Arc::new(Observations {
            reader: source, clock: Arc::clone(&clock), pages: Pending::new(), births: Pending::new(), heads: Pending::new(),
        });
        Self { clock, source, batches: Pending::new(), ends: Mutex::default() }
    }

    /// Reads one page of at most `max` commits. A page that goes backwards or holds more is no answer.
    async fn read_commits(&self, cursor: &KeeperCursor, max: usize) -> std::result::Result<CommitPage, StorageRefusal> {
        let max = page_step::request_size(max, MAX_COMMITS);
        let page = self.source.read_commits(cursor.keeper, cursor.since(), max).await?;
        if rtdb_buggify::buggify!("pool_feed::delay_commit_reply") {
            rtdb_effects::yield_now().await;
        }
        if !answers(cursor, &page, max) {
            return Err(StorageRefusal::IntegrityFault);
        }
        Ok(page)
    }

    async fn read_each(&self, cursors: &[KeeperCursor], max: usize) -> Vec<(SourceId, std::result::Result<CommitPage, StorageRefusal>)> {
        join_all(cursors.iter().map(|cursor| async move { (cursor.keeper, self.read_commits(cursor, max).await) })).await
    }

    /// A position after the commits that the keepers hold now. A keeper that does not answer is not in it, and every head is
    /// read once it does ([`KeeperPoint::Joined`]).
    pub async fn lookup(&self) -> std::result::Result<FeedPosition, FeedPollError> {
        let roster = self.source.keepers().await.map_err(FeedPollError::Unread)?;
        self.look_up(&roster).await
    }

    async fn look_up(&self, roster: &KeeperRoster) -> std::result::Result<FeedPosition, FeedPollError> {
        let ends = join_all(roster.keepers.iter().map(|keeper| self.end_of(*keeper))).await;
        let (cursors, refused) = sorted(ends);
        match page_step::page_refusal(cursors.is_empty(), worst(refused.iter())) {
            Some(cause) => Err(FeedPollError::KeeperRefused(cause)),
            None => Ok(FeedPosition::new(cursors)),
        }
    }

    async fn end_of(&self, keeper: SourceId) -> std::result::Result<KeeperCursor, StorageRefusal> {
        let mut cursor = KeeperCursor { keeper, point: KeeperPoint::Joined };
        for _ in 0..LOOKUP_ROUNDS {
            let page = self.read_commits(&cursor, MAX_COMMITS as usize).await?;
            cursor.point = KeeperPoint::At { store: page.next.store, wal_seq: page.next.sequence };
            if page.is_current() {
                break;
            }
        }
        Ok(cursor)
    }

    /// Where a page begins: at `position` or else where the keepers stand now, with every keeper of the roster in it.
    async fn starting_at(
        &self, position: Option<&FeedPosition>, roster: &KeeperRoster,
    ) -> std::result::Result<FeedPosition, FeedPollError> {
        let mut position = match position {
            Some(position) => position.clone(),
            None => self.look_up(roster).await?,
        };
        position.join(&roster.keepers);
        Ok(position)
    }

    /// Reads what the feed tells after `position`, of at most `limit` databases, or from now on where there is no position.
    pub async fn read_page(
        &self, selection: &FeedSelection, position: Option<&FeedPosition>, limit: usize,
    ) -> std::result::Result<FeedPage, FeedPollError> {
        let roster = self.source.keepers().await.map_err(FeedPollError::Unread)?;
        let position = self.starting_at(position, &roster).await?;
        let budget = page_step::page_budget(limit);
        let share = page_step::commit_budget(budget, position.owes_heads());
        let mut reading = Reading {
            position, current: BTreeSet::new(), refused: BTreeMap::new(), named: BTreeMap::new(), left: share,
        };
        self.read_keepers(selection, &mut reading).await;
        if let Some(cause) = reading.refusal() {
            return Err(FeedPollError::KeeperRefused(cause));
        }
        reading.dismiss(&roster);
        let taken = share - reading.left;
        let owed = self.read_ring(selection, &mut reading.position, budget - taken).await?;

        let mut wanted: BTreeMap<Uuid, Option<Named>> = owed.into_iter().map(|db| (db, None)).collect();
        wanted.extend(reading.named.iter().map(|(db, named)| (*db, Some(*named))));
        let changes = self.tell(selection, wanted).await?;
        let caught_up = page_step::caught_up(reading.position.owes_heads(), reading.open().is_empty());
        Ok(FeedPage {
            changes,
            position: reading.position,
            end: if caught_up { FeedPageEnd::CaughtUp } else { FeedPageEnd::More },
        })
    }

    async fn read_keepers(&self, selection: &FeedSelection, reading: &mut Reading) {
        for _ in 0..PAGE_ROUNDS {
            if !self.read_round(selection, reading).await {
                return;
            }
        }
    }

    /// Asks each keeper that is still open once, as far as the page has room. Whether there was one to ask.
    async fn read_round(&self, selection: &FeedSelection, reading: &mut Reading) -> bool {
        let mut open = reading.open();
        let cut = open.len() > reading.left;
        open.truncate(reading.left);
        if open.is_empty() {
            return false;
        }
        let each = page_step::commits_each(rtdb_buggify::buggify!("pool_feed::short_commit_read"), reading.left, open.len());
        for (keeper, reply) in self.read_each(&open, each).await {
            reading.take(selection, keeper, reply);
        }
        if cut {
            let read: Vec<SourceId> = open.iter().map(|held| held.keeper).collect();
            reading.position.pass_turn(&read);
        }
        true
    }

    /// The next `limit` databases that a gap left to read.
    async fn read_ring(
        &self, selection: &FeedSelection, position: &mut FeedPosition, limit: usize,
    ) -> std::result::Result<Vec<Uuid>, FeedPollError> {
        let Some(ring) = position.ring().filter(|_| limit > 0) else { return Ok(Vec::new()) };
        if let FeedSelection::Database(db) = selection {
            position.set_ring(None);
            return Ok(vec![*db]);
        }
        let page = self.source.databases(ring.after.map(Uuid::from_u128), limit).await.map_err(FeedPollError::Unread)?;
        let next = ring_step::page_end(page.more, page.databases.last().map(Uuid::as_u128)).ok_or_else(endless_page)?;
        position.set_ring(ring_step::taken(ring, next));
        Ok(page.databases.into_iter().filter(|db| ring_step::takes(ring, db.as_u128())).collect())
    }

    /// Reads the heads of the `wanted` databases that `selection` tells of.
    async fn tell(
        &self, selection: &FeedSelection, wanted: BTreeMap<Uuid, Option<Named>>,
    ) -> std::result::Result<FeedChanges, FeedPollError> {
        if wanted.is_empty() {
            return Ok(FeedChanges::default());
        }
        let wanted: Vec<(Uuid, Option<Named>)> = wanted.into_iter().collect();
        if wanted.iter().any(|(_, named)| named.and_then(|named| named.claim).is_none()) {
            return BatchReader { source: &self.source, selection, wanted: &wanted }.read().await.map(FeedChanges::new);
        }
        let source = Arc::clone(&self.source);
        self.batches.join(Batch { wanted, selection: selection.clone() }, move |batch| async move {
            BatchReader { source: &source, selection: &batch.selection, wanted: &batch.wanted }.read().await.map(FeedChanges::new)
        }).await
    }

    /// Waits until a page after `position` has something to tell, at most for `bound`. Meanwhile `position` moves past the
    /// commits of databases that `selection` does not tell of, and past nothing else.
    pub async fn await_commit(
        &self, selection: &FeedSelection, position: &mut FeedPosition, bound: Duration,
    ) -> std::result::Result<CommitWait, FeedPollError> {
        if rtdb_buggify::buggify!("pool_feed::delay_commit_wait") {
            rtdb_effects::yield_now().await;
        }
        match bijection_effects::within(self.clock.as_ref(), bound, self.until_due(selection, position)).await {
            Some(due) => due.map(|()| CommitWait::Due),
            None => Ok(CommitWait::Elapsed),
        }
    }

    async fn until_due(
        &self, selection: &FeedSelection, position: &mut FeedPosition,
    ) -> std::result::Result<(), FeedPollError> {
        let mut poll = Poll::Quiet;
        while !page_step::is_due(poll) {
            self.pace(poll).await;
            poll = self.poll_once(selection, position).await?;
        }
        Ok(())
    }

    /// Waits for the next period, unless the last poll left something to read.
    async fn pace(&self, last: Poll) {
        if page_step::rests(last) {
            self.clock.sleep(COMMIT_POLL_PERIOD).await;
        }
    }

    async fn poll_once(
        &self, selection: &FeedSelection, position: &mut FeedPosition,
    ) -> std::result::Result<Poll, FeedPollError> {
        let roster = self.source.keepers().await.map_err(FeedPollError::Unread)?;
        if roster.page_due(position) {
            return Ok(Poll::Due);
        }
        self.poll_keepers(selection, position).await
    }

    /// Whether `page` names a selected database, and `None` for a page that does not go on from `cursor`.
    async fn selected(
        &self, selection: &FeedSelection, cursor: &KeeperCursor, page: &CommitPage,
    ) -> std::result::Result<Option<bool>, FeedPollError> {
        Ok(if cursor.is_continued_by(page) {
            Some(self.names_selected(selection, page).await?)
        } else {
            None
        })
    }

    fn ends(&self) -> MutexGuard<'_, KeeperEnds> { self.ends.lock().unwrap_or_else(PoisonError::into_inner) }

    /// Only waits ask this question, always for the same maximum.
    /// An empty page that moved through non-commit rows still has to advance its own reader.
    async fn read_for_wait(&self, cursor: &KeeperCursor) -> std::result::Result<CommitPage, StorageRefusal> {
        let now = self.clock.now();
        if let Some(end) = self.ends().recent(cursor, now) { return Ok(end); }
        let page = self.read_commits(cursor, MAX_COMMITS as usize).await?;
        if page_step::confirmed_end(page.is_current(), page.hints.len(), cursor.is_continued_by(&page)) {
            self.ends().remember(&page);
        }
        Ok(page)
    }

    async fn poll_keepers(
        &self, selection: &FeedSelection, position: &mut FeedPosition,
    ) -> std::result::Result<Poll, FeedPollError> {
        let replies = join_all(position.cursors().iter().map(|cursor| async move {
            (*cursor, self.read_for_wait(cursor).await)
        })).await;
        let mut poll = Poll::Unanswered;
        let mut refused = Vec::new();
        for (ref cursor, reply) in replies {
            let keeper = cursor.keeper;
            let page = match reply {
                Ok(page) => page,
                Err(cause) => {
                    refused.push(cause);
                    continue;
                }
            };
            let selected = self.selected(selection, cursor, &page).await?;
            let (next, advance) = page_step::wait_page(poll, selected, page.is_current());
            poll = next;
            if advance {
                position.take(keeper, &page);
            }
        }
        if let Some(cause) = page_step::poll_refusal(poll, worst(refused.iter())) {
            return Err(FeedPollError::KeeperRefused(cause));
        }
        Ok(poll)
    }

    async fn names_selected(&self, selection: &FeedSelection, page: &CommitPage) -> std::result::Result<bool, FeedPollError> {
        if let FeedSelection::Database(db) = selection {
            let latest = page.hints.iter().filter(|commit| commit.database.uuid() == *db).max_by_key(|commit| commit.through);
            let Some(commit) = latest else { return Ok(false) };
            return self.selected_key(selection, commit).await;
        }
        match page.hints.as_slice() {
            [] => return Ok(false),
            [one] => return self.selected_key(selection, one).await,
            _ => {}
        }
        let mut named: Vec<_> = page.hints.iter().collect();
        named.sort_unstable_by_key(|commit| (commit.database.uuid(), std::cmp::Reverse(commit.through)));
        named.dedup_by_key(|commit| commit.database.uuid());
        for commit in named {
            if self.selected_key(selection, commit).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn selected_key(&self, selection: &FeedSelection, commit: &CommitHint) -> std::result::Result<bool, FeedPollError> {
        let db = commit.database.uuid();
        let lookup = self.source.poll_birth(db, commit.through).await.map(|key| key.map(|key| selection.tells(db, &key)));
        page_step::key_selected(lookup).map_err(FeedPollError::Unread)
    }
}

/// Sharing a complete answer requires the same selection and the same keeper diagnostics.
/// Each caller still computes its own cursor, gap debt and page end.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Batch {
    wanted: Vec<(Uuid, Option<Named>)>,
    selection: FeedSelection,
}

struct BatchReader<'a> {
    source: &'a Observations,
    selection: &'a FeedSelection,
    wanted: &'a [(Uuid, Option<Named>)],
}

impl BatchReader<'_> {
    async fn read(&self) -> std::result::Result<Vec<FeedChange>, FeedPollError> {
        let selection = self.selection;
        let wanted = self.wanted;
        let mut changes = Vec::with_capacity(wanted.len().min(HEADS_AT_ONCE));
        for some in wanted.chunks(HEADS_AT_ONCE) {
            let told = try_join_all(some.iter().map(|(db, named)| self.tell_one(selection, *db, *named))).await;
            changes.extend(told.map_err(FeedPollError::Unread)?.into_iter().flatten());
        }
        Ok(changes)
    }

    async fn tell_one(&self, selection: &FeedSelection, db: Uuid, named: Option<Named>) -> Result<Option<FeedChange>> {
        let Some(feed_key) = self.source.feed_key(db).await? else { return Ok(None) };
        if !selection.tells(db, &feed_key) {
            return Ok(None);
        }
        let mut change = self.source.observe(db, feed_key, named.and_then(|named| named.claim)).await?;
        if let (Some(change), Some(named)) = (change.as_mut(), named) {
            change.source_id = keeper_name(named.keeper);
            change.source_seq = named.wal_seq;
        }
        Ok(change)
    }
}

/// Concurrent readers of one pool share keeper requests and observations of named commits.
struct Observations {
    reader: Arc<dyn CommitSource>,
    clock: Arc<dyn bijection_effects::Monotonic>,
    pages: Arc<Pending<(SourceId, u64, u32), std::result::Result<CommitPage, StorageRefusal>>>,
    births: Arc<Pending<(Uuid, Lsn), Result<Option<Bytes>>>>,
    heads: Arc<Pending<(Uuid, Lsn, Bytes), Result<Option<FeedChange>>>>,
}

impl Observations {
    async fn keepers(&self) -> Result<KeeperRoster> { self.reader.keepers().await }

    async fn databases(&self, after: Option<Uuid>, limit: usize) -> Result<DatabasePage> {
        self.reader.databases(after, limit).await
    }

    /// Only the request to the keeper is common. Each cursor checks the store and continuity itself.
    async fn read_commits(self: &Arc<Self>, keeper: SourceId, since: u64, max: u32) -> std::result::Result<CommitPage, StorageRefusal> {
        let source = Arc::clone(self);
        self.pages.join((keeper, since, max), move |question| async move {
            let (keeper, since, max) = *question;
            let started = source.clock.now();
            let page = source.reader.read_commits(keeper, since, max).await?;
            Ok(Arc::new(KeeperReply { started, page }))
        }).await
    }

    async fn feed_key(&self, db: Uuid) -> Result<Option<Bytes>> { self.reader.feed_key(db).await }

    /// Waiters for the same commit share the birth record lookup and apply their own selection to its key.
    async fn poll_birth(&self, db: Uuid, at: Lsn) -> Result<Option<Bytes>> {
        let reader = Arc::clone(&self.reader);
        self.births.join((db, at), move |key| async move { reader.feed_key(key.0).await }).await
    }

    /// A claim bounds how early a shared read may have begun. A gap without one needs a fresh read.
    async fn observe(&self, db: Uuid, feed_key: Bytes, claim: Option<Lsn>) -> Result<Option<FeedChange>> {
        let at = match page_step::head_read(claim) {
            page_step::HeadRead::Fresh => return self.reader.observe(db, feed_key, None).await,
            page_step::HeadRead::Shared(at) => at,
        };
        let reader = Arc::clone(&self.reader);
        self.heads.join((db, at, feed_key), move |key| async move {
            let (db, at, feed_key) = &*key;
            reader.observe(*db, feed_key.clone(), Some(*at)).await
        }).await
    }
}

/// The answers among some replies, and the refusals, each in the order of the replies.
fn sorted<T, E>(replies: impl IntoIterator<Item = std::result::Result<T, E>>) -> (Vec<T>, Vec<E>) {
    let replies = replies.into_iter();
    let mut answered = Vec::with_capacity(replies.size_hint().0);
    let mut refused = Vec::new();
    for reply in replies {
        match reply {
            Ok(answer) => answered.push(answer),
            Err(cause) => refused.push(cause),
        }
    }
    (answered, refused)
}

/// Whether `page` answers the request for at most `max` commits after `cursor`.
fn answers(cursor: &KeeperCursor, page: &CommitPage, max: u32) -> bool {
    page_step::one_store(cursor.keeper.0, page.from.source.0, page.next.source.0, page.from.store.0, page.next.store.0)
        && page_step::admit_commits(page.from.sequence, page.next.sequence, page.hints.len(), max)
}

fn endless_page() -> FeedPollError {
    FeedPollError::Unread(Anomaly::from_code(errors::POOL_FEED_CODEC, "A page without databases says that others follow"))
}

/// The low half of the keeper's id, which names it in diagnostics.
#[allow(clippy::cast_possible_truncation, reason = "The low half is what is meant.")]
fn keeper_name(keeper: SourceId) -> u64 { keeper.0 as u64 }

/// The refusal that stands for those of several keepers. One that another attempt can change comes first, because that keeper
/// may answer then.
fn worst<'a>(causes: impl Iterator<Item = &'a StorageRefusal>) -> Option<StorageRefusal> {
    let mut definite = None;
    for cause in causes {
        if !is_definite(cause) {
            return Some(cause.clone());
        }
        definite.get_or_insert(cause);
    }
    definite.cloned()
}

/// Whether no second attempt changes the refusal.
pub(super) fn is_definite(cause: &StorageRefusal) -> bool {
    matches!(cause, StorageRefusal::Invalid | StorageRefusal::Unauthorized | StorageRefusal::IntegrityFault | StorageRefusal::Gone | StorageRefusal::Unsupported)
}

#[cfg(test)]
mod tests;
