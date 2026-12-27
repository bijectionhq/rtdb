//! Ownership and reconciliation of the due queue ranges assigned to this process.

use std::collections::VecDeque;

use rtdb_effects::actor::{Desk, Sources, drive_exclusive};

use super::tenure::{Tenure, TenureAct, TenureNews, TenureSource};
use super::*;
use crate::due_queue::{DueRegisters, DueRepairCursor, StrayKey};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ranges_step;

impl DueRunner {
    /// Return the exact child to the director even on revocation. A later
    /// acquisition takes it back before subscribing or scanning from page one.
    pub(super) async fn serve_bucket(
        self: Arc<Self>, shard: DueBucket, grant: BucketGrant, ranges: watch::Receiver<RangeRevisions>,
        lease: Arc<WorkerLease>, mut rotation: Rotation, mut standby: Option<Standby>,
    ) -> (DueBucket, Rotation, Option<Standby>, Arc<WorkerLease>) {
        self.run_bucket(shard.clone(), grant.split, &grant.stop, ranges, &mut standby, &lease, &mut rotation).await;
        (shard, rotation, standby, lease)
    }

    pub(super) fn observe_delivery(&self, pool: &Semaphore) {
        if pool.available_permits() == 0 {
            self.budget.saturation.notify_waiters();
        }
    }

    /// Register before sampling so even a short observed burst survives the
    /// initial listing budget. A later tenure starts with a fresh registration.
    pub(super) async fn pressure(&self, extra_intervals: u32) {
        let burst = self.budget.saturation.notified();
        tokio::pin!(burst);
        burst.as_mut().enable();
        let full = || self.budget.capacity.available_permits() == 0 || self.budget.promotions.available_permits() == 0;
        let initially_full = full();
        self.monotonic.sleep(BUCKET_REVIEW_EVERY * ranges_step::review_intervals(extra_intervals)).await;
        // A reservation can exhaust capacity before its recipient is polled.
        while !initially_full && !full() {
            tokio::select! {
                biased;
                () = &mut burst => return,
                () = self.monotonic.sleep(BUCKET_REVIEW_EVERY) => (),
            }
        }
    }

    pub(super) async fn promotion_after_join(
        &self, standby: &mut Option<Standby>,
    ) -> Arc<tokio::sync::OwnedSemaphorePermit> {
        if let Some(child) = standby.as_mut() {
            let _ = child.task.join_next().await;
            // Do not transfer a joined charge past older node waiters.
            *standby = None;
        } else {
            self.monotonic.sleep(BUCKET_REVIEW_EVERY).await;
        }
        let charge = owned_permit(&self.budget.promotions).await;
        self.observe_delivery(&self.budget.promotions);
        Arc::new(charge)
    }

    /// [`Self::promotion_after_join`], or `None` after one escalation ceiling. The one standby of a shard can hang until the
    /// hard limit of its act ([`limits::STOPPED_AFTER`]), and so can those of the other shards that hold every promotion.
    pub(super) async fn promotion_within(&self, standby: &mut Option<Standby>) -> Option<Arc<tokio::sync::OwnedSemaphorePermit>> {
        tokio::select! {
            biased;
            charge = self.promotion_after_join(standby) => Some(charge),
            () = self.monotonic.sleep(self.config.escalation_ceiling) => None,
        }
    }

    /// One tenure of an owned shard. Acquisition reconciles this shard alone: [`DueRegisters::repair_page`] publishes what its
    /// summary announced and pages its queue; nothing else in the pool is listed. The tenure ends when the node no longer
    /// ranks first for the shard (asked before every batch and again before every fire in it), when a review stops it, or
    /// at cancellation. Whatever it has not fired is still queued, so the next owner fires it.
    ///
    /// [`DueRegisters::repair_page`]: crate::due_queue::DueRegisters::repair_page
    async fn run_bucket(
        self: &Arc<Self>, shard: DueBucket, split: bool, stop: &CancellationToken, mut review_range: watch::Receiver<RangeRevisions>,
        standby: &mut Option<Standby>, lease: &Arc<WorkerLease>,
        hints: &mut Rotation,
    ) {
        let Rotation { fire_after, announcement_after, extra_intervals } = hints;
        let subscription = self.registers.timer_notices().subscribe(&self.pool, &shard);
        let family = Family { rank_key: shard.rank_key(&self.pool), children: shard.children(), shard };
        let seen = family.revisions(&review_range.borrow_and_update());
        let mut desk = ShardDesk {
            runner: self, timers: self.registers.timers(), family, subscription, review_range, seen, standby,
            director: &lease._director, deadlines: BTreeMap::new(), batch: VecDeque::new(), cursor: None,
            walk: rtdb_blob::ListingWalk::begin(), listed: BTreeSet::new(), strays: BTreeSet::new(), ahead: false, read_at: 0, learned: false, fire_after, announcement_after,
        };
        let mut interrupts = Interrupts { stop, pressure: self.pressure(*extra_intervals).boxed() };
        let tenure = drive_exclusive(Tenure::new(split), &mut desk, &mut interrupts).await;
        // A fixed timeout can starve even a returning first scan. Budget
        // another interval on each interrupted acquisition of this prefix.
        *extra_intervals = ranges_step::after_acquisition(*extra_intervals, tenure.scanned(), tenure.swept());
    }
}

/// A shard and the names that follow from it.
struct Family {
    shard: DueBucket,
    rank_key: String,
    children: Option<[DueBucket; 2]>,
}

/// The announced revision of a shard, and those of its halves.
type Revisions = (Option<u64>, Option<[Option<u64>; 2]>);

impl Family {
    fn revisions(&self, ranges: &RangeRevisions) -> Revisions {
        let children = self.children.as_ref().map(|children| children.each_ref().map(|child| ranges.get(child).copied()));
        (ranges.get(&self.shard).copied(), children)
    }
}

/// What ends a tenure or its acts from outside.
struct Interrupts<'a> {
    stop: &'a CancellationToken,
    pressure: BoxFuture<'a, ()>,
}

type Invitation = std::result::Result<(DueWork, bool), broadcast::error::RecvError>;

enum ShardNews {
    /// What the tenure is told as it is.
    Plain(TenureNews<logkeeper_effects::Tick>),
    ChildEnded,
    Woke,
    /// `None`: the director is gone.
    Ranges(Option<Revisions>),
    Invitation(Invitation),
    Batch,
}

impl Sources<Tenure<logkeeper_effects::Tick>, ShardNews> for Interrupts<'_> {
    fn sources(&mut self, _: &Tenure<logkeeper_effects::Tick>) -> Vec<(TenureSource, BoxFuture<'_, ShardNews>)> {
        vec![
            (TenureSource::Stop, self.stop.cancelled().map(|()| ShardNews::Plain(TenureNews::Stop)).boxed()),
            (TenureSource::Pressure, self.pressure.as_mut().map(|()| ShardNews::Plain(TenureNews::Pressure)).boxed()),
        ]
    }
}

async fn repair_due(clock: &dyn logkeeper_effects::Monotonic, at: Option<logkeeper_effects::Tick>) -> ShardNews {
    if let Some(at) = at { clock.sleep_until(at).await; }
    ShardNews::Plain(TenureNews::RepairDue)
}

/// A subscription without its receiver hears nothing more, which ends the tenure as a closed one does.
fn next_invitation<'s>(subscription: &'s mut Subscription<'_>) -> BoxFuture<'s, Invitation> {
    match subscription.receiver.as_mut() {
        Some(receiver) => receiver.recv().boxed(),
        None => future::ready(Err(broadcast::error::RecvError::Closed)).boxed(),
    }
}

/// The queue and the cached invitations of one shard, worked on by the acts of its [`Tenure`].
struct ShardDesk<'a> {
    runner: &'a Arc<DueRunner>,
    timers: DueRegisters<'a>,
    family: Family,
    subscription: Subscription<'a>,
    review_range: watch::Receiver<RangeRevisions>,
    seen: Revisions,
    standby: &'a mut Option<Standby>,
    director: &'a Arc<tokio::sync::OwnedSemaphorePermit>,
    deadlines: BTreeMap<String, DueWork>,
    /// Taken out of `deadlines` to be fired. What a tenure leaves here is still queued.
    batch: VecDeque<DueWork>,
    /// Where the open listing goes on.
    cursor: Option<DueRepairCursor>,
    /// The places of the open listing.
    walk: rtdb_blob::ListingWalk,
    /// What the open listing showed, and what was armed since it began.
    listed: BTreeSet<String>,
    /// The keys that this tenure named to an operator, because this build cannot read them.
    strays: BTreeSet<String>,
    /// Whether something in `deadlines` can stand further ahead than its whole wait.
    ahead: bool,
    /// The wall clock when it was last read. A clock that was put back can show more such dues.
    read_at: Millis,
    /// Whether this tenure read for what time its first row dues were armed.
    learned: bool,
    fire_after: &'a mut String,
    announcement_after: &'a mut String,
}

impl Sources<Tenure<logkeeper_effects::Tick>, ShardNews> for ShardDesk<'_> {
    fn sources(&mut self, tenure: &Tenure<logkeeper_effects::Tick>) -> Vec<(TenureSource, BoxFuture<'_, ShardNews>)> {
        let next = self.next_due();
        let repair_at = tenure.repair_at().copied();
        let Self { runner, family, subscription, review_range, seen, standby, .. } = self;
        let (family, seen) = (&*family, &*seen);
        vec![
            (TenureSource::Repair, repair_due(self.runner.monotonic.as_ref(), repair_at).boxed()),
            (TenureSource::Child, Standby::joined(standby).map(|()| ShardNews::ChildEnded).boxed()),
            (TenureSource::Dues, runner.until_wall(next).map(|()| ShardNews::Woke).boxed()),
            (TenureSource::Sweep, future::ready(ShardNews::Woke).boxed()),
            (TenureSource::Ranges, async move {
                let changed = review_range.wait_for(|ranges| family.revisions(ranges) != *seen).await;
                ShardNews::Ranges(changed.map(|ranges| family.revisions(&ranges)).ok())
            }.boxed()),
            (TenureSource::Invitations, next_invitation(subscription).map(ShardNews::Invitation).boxed()),
            (TenureSource::Batch, future::ready(ShardNews::Batch).boxed()),
        ]
    }
}

impl Desk<Tenure<logkeeper_effects::Tick>, ShardNews> for ShardDesk<'_> {
    fn hear(&mut self, news: ShardNews) -> TenureNews<logkeeper_effects::Tick> {
        match news {
            ShardNews::Plain(news) => news,
            ShardNews::ChildEnded => self.child_ended(),
            ShardNews::Woke => {
                let now = self.now();
                let ranks = self.ranks_first(now);
                if ranks {
                    self.batch = take_ready(&mut self.deadlines, self.fire_after, now).into();
                }
                let more = self.settle_woken(ranks, now);
                TenureNews::Woke { ranks, taken: !self.batch.is_empty(), more }
            }
            ShardNews::Ranges(None) => TenureNews::Unlinked,
            ShardNews::Ranges(Some(latest)) => self.ranges_changed(latest),
            ShardNews::Invitation(invitation) => self.invited(invitation),
            ShardNews::Batch => Tenure::batch_news(self.batch.front().map(|_| self.ranks_first(self.now())), self.deadlines.is_empty()),
        }
    }

    async fn carry_out(&mut self, act: TenureAct) -> TenureNews<logkeeper_effects::Tick> {
        match act {
            TenureAct::Merge => self.merge().await,
            TenureAct::Split => self.split().await,
            TenureAct::Fire { split } => self.fire_next(split).await,
            TenureAct::ReadPage { acquire } => self.read_page(if acquire { QueueScan::Acquire } else { QueueScan::Repair }).await,
            TenureAct::CloseListing { prune } => { self.close_listing(prune).await }
        }
    }
}

impl ShardDesk<'_> {
    fn child_ended(&mut self) -> TenureNews<logkeeper_effects::Tick> {
        *self.standby = None;
        TenureNews::ChildEnded
    }

    fn ranges_changed(&mut self, latest: Revisions) -> TenureNews<logkeeper_effects::Tick> {
        let seen = std::mem::replace(&mut self.seen, latest);
        TenureNews::Ranges { own: latest.0 != seen.0, children: latest.1 != seen.1, empty: self.deadlines.is_empty() }
    }

    fn invited(&mut self, invitation: Invitation) -> TenureNews<logkeeper_effects::Tick> {
        match invitation {
            Ok((work, true)) => self.arm(work),
            Ok((work, false)) => self.disarm(&work),
            Err(broadcast::error::RecvError::Lagged(_)) => TenureNews::Missed,
            Err(broadcast::error::RecvError::Closed) => TenureNews::Unlinked,
        }
    }

    fn arm(&mut self, work: DueWork) -> TenureNews<logkeeper_effects::Tick> {
        let key = work.key();
        if self.cursor.is_some() {
            self.listed.insert(key.clone());
        }
        self.ahead = ranges_step::stays_ahead(self.ahead, self.runner.stands_ahead(&work, self.now()));
        self.deadlines.insert(key, work);
        self.watch_first();
        TenureNews::Armed
    }

    fn disarm(&mut self, work: &DueWork) -> TenureNews<logkeeper_effects::Tick> {
        self.deadlines.remove(&work.key());
        self.watch_first();
        TenureNews::Removed { empty: self.deadlines.is_empty() }
    }

    async fn merge(&mut self) -> TenureNews<logkeeper_effects::Tick> {
        let merged = self.timers.merge_if_empty(&self.runner.pool, &self.family.shard).await;
        let retry = merged.err().map(|error| {
            tracing::warn!(code = %error.code, shard = self.family.shard.as_str(), "Could not merge an empty due shard");
            self.next_review()
        });
        TenureNews::Merged { retry }
    }

    async fn split(&mut self) -> TenureNews<logkeeper_effects::Tick> {
        let split = self.timers.split(&self.runner.pool, &self.family.shard).await.unwrap_or_else(|error| {
            tracing::warn!(code = %error.code, shard = self.family.shard.as_str(), "Could not split a due shard");
            false
        });
        TenureNews::Split { split }
    }

    async fn fire_next(&mut self, split: bool) -> TenureNews<logkeeper_effects::Tick> {
        let fired = self.fire(split).await;
        self.watch_first();
        TenureNews::Fired { retry: (!fired).then(|| self.next_review()) }
    }

    /// Provider order is opaque. Only a complete, unchanged scan can drop cached nominations missing from the listing.
    async fn close_listing(&mut self, prune: bool) -> TenureNews<logkeeper_effects::Tick> {
        if prune {
            self.deadlines.retain(|key, _| self.listed.contains(key));
        }
        self.leave_listing();
        self.watch_first();
        self.learn_deadlines().await;
        TenureNews::Closed { empty: self.deadlines.is_empty(), retry: self.next_review() }
    }

    fn now(&self) -> Millis {
        rtdb_cell_registers::timing::wall_millis(self.runner.wall.as_ref())
    }

    /// The time of the first due that the desk holds. The one that its standby fires is no longer cached.
    fn next_due(&mut self) -> Option<Millis> {
        if let Some(child) = self.standby.as_ref() {
            self.deadlines.remove(&child.key);
        }
        ranges_step::wakes_at(self.ahead, self.first_due())
    }

    fn first_due(&self) -> Option<Millis> {
        self.deadlines.first_key_value().map(|(_, work)| work.marker.at)
    }

    /// Ends the turn of a wake once the batch holds what is due. The answer says whether more is due than the batch holds.
    fn settle_woken(&mut self, ranks: bool, now: Millis) -> bool {
        if ranks { self.take_ahead(now); }
        let more = ranges_step::is_due(self.first_due(), now);
        self.watch_first();
        more
    }

    /// Puts the dues whose time a wrong clock set into the batch, which brings them back ([`DueRunner::fire_work`]).
    fn take_ahead(&mut self, now: Millis) {
        let read_at = std::mem::replace(&mut self.read_at, now);
        if !ranges_step::looks_ahead(std::mem::take(&mut self.ahead), now, read_at) { return; }
        let keys: Vec<String> = self.deadlines.iter().filter(|(_, work)| self.runner.stands_ahead(work, now))
            .take(FIRE_BATCH).map(|(key, _)| key.clone()).collect();
        self.ahead = ranges_step::more_may_follow(keys.len(), FIRE_BATCH);
        self.batch.extend(keys.iter().filter_map(|key| self.deadlines.remove(key)));
    }

    /// Tells the watch the first row due that the shard holds.
    fn watch_first(&self) {
        let row = |work: &&DueWork| late::is_row_due(&work.marker);
        // The cache is in the order of time.
        let first = self.batch.iter().filter(row).chain(self.deadlines.values().find(row)).map(|work| work.marker.at)
            .fold(None, ranges_step::earlier);
        self.runner.late.first(&self.family.shard, first);
    }

    /// Once in a tenure, after its first listing: what fails later, this worker hears itself. An item waits for its next
    /// attempt for one escalation ceiling at most, so a later one was never tried.
    async fn learn_deadlines(&mut self) {
        if std::mem::replace(&mut self.learned, true) { return; }
        let until = ranges_step::tried_until(self.now(), millis(self.runner.config.escalation_ceiling));
        let fired_now = self.standby.as_ref().map(|child| child.key.as_str());
        let rows: Vec<_> = self.deadlines.iter().take_while(|(_, work)| ranges_step::may_be_tried(work.marker.at, until))
            .filter(|(key, work)| ranges_step::learns(late::is_row_due(&work.marker), Some(key.as_str()) == fired_now))
            .map(|(_, work)| work.marker.clone()).take(late::READ_AT_MOST).collect();
        self.runner.learn_deadlines(&self.family.shard, &rows).await;
    }

    fn ranks_first(&self, now: Millis) -> bool {
        self.runner.takes(&self.family.rank_key, now)
    }

    fn next_review(&self) -> logkeeper_effects::Tick {
        self.runner.monotonic.now().saturating_add(BUCKET_REVIEW_EVERY)
    }

    /// Fires the next invitation of the batch, or parks it as the standby once it holds the shard up for too long.
    /// `false`: it failed.
    ///
    /// Where it can be no standby either, the shard drops it and goes on. Its item stands at the time of its claim, which is
    /// one escalation ceiling away at most, and the listing that follows every batch finds it again. A second slow act of a
    /// shard gets no further than that while the first one is the standby.
    async fn fire(&mut self, split: bool) -> bool {
        let Some(work) = self.batch.pop_front() else { return true };
        let runner = Arc::clone(self.runner);
        let key = work.key();
        let director = Arc::clone(self.director);
        let mut fire = Box::pin(async move {
            let _director = director;
            if let Err(error) = runner.fire_work(&work, split).await {
                runner.refusals(&work.marker, Some(&error));
                tracing::warn!(code = %error.code, key = %work.marker.key(), "Could not fire a due invitation");
                return false;
            }
            runner.refusals(&work.marker, None);
            true
        });
        tokio::select! {
            biased;
            returned = &mut fire => returned,
            promoted = self.runner.promotion_within(self.standby) => {
                let Some(charge) = promoted else {
                    tracing::warn!(key, shard = self.family.shard.as_str(), "A due act went back, because an earlier one of its shard did not end");
                    return true;
                };
                let mut task = JoinSet::new();
                let held = Arc::clone(&charge);
                task.spawn(async move {
                    let _charge = held;
                    fire.await;
                });
                *self.standby = Some(Standby { key, _charge: charge, task });
                true
            }
        }
    }

    async fn read_page(&mut self, scan: QueueScan) -> TenureNews<logkeeper_effects::Tick> {
        let shard = &self.family.shard;
        let page = match self.timers.repair_page(&self.runner.pool, shard, self.cursor.clone(), scan, self.announcement_after).await {
            Ok(page) => page,
            Err(error) => {
                tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not reconcile a due shard range");
                return self.page_failed();
            }
        };
        if !self.goes_on(page.through.as_ref()) { return self.page_failed(); }
        self.name_strays(page.strays);
        self.note_ahead(&page.work);
        self.cursor = page.through;
        for work in page.work {
            let key = work.key();
            self.listed.insert(key.clone());
            self.deadlines.insert(key, work);
        }
        TenureNews::Page { more: self.cursor.is_some(), rescan: page.rescan, retry: page.retry_repair }
    }

    fn page_failed(&mut self) -> TenureNews<logkeeper_effects::Tick> {
        self.leave_listing();
        TenureNews::PageFailed { retry: self.next_review() }
    }

    /// Whether the open listing goes on at a place where it was not before.
    fn goes_on(&mut self, next: Option<&DueRepairCursor>) -> bool {
        // Without a cursor this was the first page of a listing.
        if self.cursor.is_none() { self.walk = rtdb_blob::ListingWalk::begin(); }
        let Err(error) = self.walk.advance(next.map(|next| next.continuation.clone()), None) else { return true };
        tracing::warn!(code = %rtdb_value::error::Anomaly::from(error).code.name, shard = self.family.shard.as_str(), "A due queue continuation repeated");
        false
    }

    /// Names each key that this build cannot read once in a tenure.
    fn name_strays(&mut self, strays: Vec<StrayKey>) {
        for StrayKey { key, unknown_kind } in strays {
            if self.strays.contains(&key) { continue; }
            tracing::error!(target: "rtdb::incident", key, unknown_kind, shard = self.family.shard.as_str(),
                "This build cannot read a due. It stays in the store, and only a node that knows it can fire it");
            self.strays.insert(key);
        }
    }

    /// Remembers whether one of the dues that a page found stands too far ahead.
    fn note_ahead(&mut self, found: &[DueWork]) {
        let now = self.now();
        let ahead = found.iter().any(|work| self.runner.stands_ahead(work, now));
        self.ahead = ranges_step::stays_ahead(self.ahead, ahead);
    }

    /// The next page is the first one of a new listing.
    fn leave_listing(&mut self) {
        self.cursor = None;
        self.walk = rtdb_blob::ListingWalk::begin();
        self.listed.clear();
    }
}

#[test]
fn pressure_extends_only_an_interrupted_first_scan() {
    use ranges_step::{after_acquisition, review_intervals};

    assert_eq!(review_intervals(0), 1);
    assert_eq!(after_acquisition(2, false, false), 2);
    assert_eq!(after_acquisition(2, false, true), 3);
    assert_eq!(after_acquisition(2, true, true), 0);
    assert_eq!(after_acquisition(u32::MAX, false, true), u32::MAX);
    assert_eq!(review_intervals(u32::MAX), u32::MAX);
}
