//! The keeper advance reads a node shares among the pool-feed subscribers on it.
//!
//! Every caught-up subscriber of a range waits at the same cursor of the same owner, and every subscriber reading the
//! same advance reads the same database head. [`AdvanceReads`] holds one read in flight for each: one held tail read per
//! `(owner, stream, cursor)` and one head-register read per advance, and every subscriber asking while it is in flight
//! joins it and is woken by its answer. A read is polled by the subscribers waiting on it, never by a task of its own,
//! and dropping the last of them drops the read, which cancels a held read at its keeper.
//!
//! This is sharing below the port `rtdb_cell::pool_feed::KeeperAdvanceSource`, and no broker: it subscribes to nothing, keeps no
//! answer after its read lands, and wakes nobody except by the keepers' answer. Who decides what:
//!
//! - `logkeeper_contract::GroupFeed::await_advance` holds one read at the owner and view that it is told. It never looks routes up,
//!   so an owner that moved and one at its cap both answer `Busy`.
//! - [`held_wait`] tells those two apart by the routes, and holds again only where they changed. It never waits before it asks.
//! - `rtdb_cell::pool_feed::FeedSubscription` alone backs off, and alone reads the pages.

#![allow(clippy::disallowed_types, reason = "Flights are joined and removed by exact cursor or head, never iterated.")]

#[path = "advance_reads_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod advance_reads_step;

use std::{collections::HashMap, hash::Hash, sync::{Arc, Weak}, time::Duration};

use futures::future::{BoxFuture, FutureExt, Shared, WeakShared};
use logkeeper_contract::{
    AdvanceRouting, AdvanceStream, FeedKeyRange, GroupFeed, HeldAdvance, KeeperId, Lsn, MAX_ADVANCE_HOLD_MS, OwnerCursor, ReadResult,
    Refusal, SegmentId,
};
use parking_lot::Mutex;
use rtdb_domain::placement::DbRef;
use rtdb_log::scoped_head::HeadObservation;
use rtdb_cell::pool_feed::{AdvanceWait, ReadRangeError};

use advance_reads_step::{AfterHold, Routed, after_hold, lands, next_flight, routed};

/// What one shared held tail read answers every subscriber waiting at its cursor.
pub(super) type HeldWait = Result<AdvanceWait, ReadRangeError>;

/// An advance as its head reads are shared: the database, and the segment and position of the batch it sealed.
pub(super) type AdvanceHead = (DbRef, SegmentId, Lsn);

/// How long one shared held read holds at its owner: one keeper hold. A subscriber with a longer bound joins the next.
const HOLD: Duration = Duration::from_millis(MAX_ADVANCE_HOLD_MS as u64);

/// The node's in-flight keeper advance reads, which callers join and wait on (a Monitor Object).
pub(super) struct AdvanceReads {
    waits: Flights<OwnerCursor, HeldWait>,
    heads: Flights<AdvanceHead, ReadResult<Arc<HeadObservation>>>,
}

impl AdvanceReads {
    pub(super) fn new() -> Self {
        Self { waits: Flights::new(), heads: Flights::new() }
    }

    /// The held tail read at `cursor` over `tails`, joined if one is in flight: it answers once the owner's tail passes
    /// `cursor`, or once its one keeper hold elapses.
    pub(super) fn wait<T: OwnerTails + ?Sized + 'static>(
        &self, tails: Arc<T>, range: FeedKeyRange, cursor: OwnerCursor,
    ) -> Shared<BoxFuture<'static, HeldWait>> {
        self.waits.join(cursor.clone(), move || held_wait(tails, range, cursor).boxed())
    }

    /// The head read of `advance`, joined if one is in flight; `read` reads it otherwise.
    pub(super) fn head(
        &self, advance: AdvanceHead, read: impl FnOnce() -> BoxFuture<'static, ReadResult<Arc<HeadObservation>>>,
    ) -> Shared<BoxFuture<'static, ReadResult<Arc<HeadObservation>>>> {
        self.heads.join(advance, read)
    }
}

/// The two keeper reads a held tail wait makes: its stream's current routes, and the owner's held tail read.
pub(super) trait OwnerTails: Send + Sync {
    /// The routes of `range`, keeping `stream` while it is still held.
    fn routes<'a>(&'a self, range: &'a FeedKeyRange, stream: &'a AdvanceStream) -> BoxFuture<'a, ReadResult<AdvanceRouting>>;

    /// One held read at `cursor.owner` under group view `view`, for at most `bound`.
    fn hold<'a>(&'a self, view: u64, cursor: &'a OwnerCursor, bound: Duration) -> BoxFuture<'a, ReadResult<HeldAdvance>>;
}

impl OwnerTails for logkeeper::Log {
    fn routes<'a>(&'a self, range: &'a FeedKeyRange, stream: &'a AdvanceStream) -> BoxFuture<'a, ReadResult<AdvanceRouting>> {
        GroupFeed::advance_routes(self, range, std::slice::from_ref(stream))
    }

    fn hold<'a>(&'a self, view: u64, cursor: &'a OwnerCursor, bound: Duration) -> BoxFuture<'a, ReadResult<HeldAdvance>> {
        GroupFeed::await_advance(self, view, cursor, bound)
    }
}

/// One held tail read at `cursor`, routed afresh: a stream that left the view, or an owner that left the stream, is
/// handed off or repaired by the next page read, so it answers [`AdvanceWait::Advanced`] at once.
///
/// The owner answers `Busy` when it moved, no longer serves the view, or holds as many reads as it may. Busy is not a
/// backoff here: the routes are looked up again and, if they changed, the read is held again at once. Routes that did
/// not change mean the owner itself refused (its cap): that `Busy` goes to the subscriber, whose bounded backoff reads
/// and waits again.
pub(super) async fn held_wait<T: OwnerTails + ?Sized>(tails: Arc<T>, range: FeedKeyRange, cursor: OwnerCursor) -> HeldWait {
    let mut refused_on = None;
    loop {
        let route = current_route(tails.as_ref(), &range, &cursor.stream).await?;
        let owned = route.as_ref().is_some_and(|(_, owners)| owners.contains(&cursor.owner));
        let again = route == refused_on;
        let held_on = match routed(route, owned, again) {
            Routed::Left => return Ok(AdvanceWait::Advanced),
            Routed::Refused => return Err(ReadRangeError::KeeperRefused(Refusal::Busy)),
            Routed::Hold(route) => route,
        };
        if let Some(wait) = told(tails.hold(held_on.0, &cursor, HOLD).await) {
            return wait;
        }
        refused_on = Some(held_on);
    }
}

/// The current view and the owners that hold `stream` in it, or nothing where the stream left the view.
async fn current_route<T: OwnerTails + ?Sized>(
    tails: &T, range: &FeedKeyRange, stream: &AdvanceStream,
) -> Result<Option<(u64, Vec<KeeperId>)>, ReadRangeError> {
    let AdvanceRouting { view, routes } = tails.routes(range, stream).await.map_err(ReadRangeError::KeeperRefused)?;
    Ok(routes.into_iter().find(|route| route.stream == *stream).map(|route| (view, route.owners)))
}

/// What the answer of the owner tells the subscribers, or nothing where the owner was busy.
fn told(answer: ReadResult<HeldAdvance>) -> Option<HeldWait> {
    let busy = matches!(answer, Err(Refusal::Busy));
    let advanced = answer.map(|held| match held {
        HeldAdvance::Advanced { .. } => true,
        HeldAdvance::Elapsed => false,
    });
    match after_hold(advanced, busy) {
        AfterHold::Advanced => Some(Ok(AdvanceWait::Advanced)),
        AfterHold::Elapsed => Some(Ok(AdvanceWait::Elapsed)),
        AfterHold::RouteAgain => None,
        AfterHold::Refused(refusal) => Some(Err(ReadRangeError::KeeperRefused(refusal))),
    }
}

/// In-flight reads keyed by what they read. Joining a key with a read in flight shares that read; otherwise `start`
/// begins one. A read leaves the map when it completes or when its last caller drops it.
pub(super) struct Flights<K, V> {
    open: Arc<Mutex<Open<K, V>>>,
}

struct Open<K, V> {
    flights: HashMap<K, Flight<V>>,
    started: u64,
}

struct Flight<V> {
    id: u64,
    read: WeakShared<BoxFuture<'static, V>>,
}

impl<K, V> Flights<K, V>
where
    K: Hash + Eq + Clone + Send + 'static,
    V: Clone + Send + Sync + 'static,
{
    pub(super) fn new() -> Self {
        Self { open: Arc::new(Mutex::new(Open { flights: HashMap::new(), started: 0 })) }
    }

    pub(super) fn join(&self, key: K, start: impl FnOnce() -> BoxFuture<'static, V>) -> Shared<BoxFuture<'static, V>> {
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
    pub(super) fn in_flight(&self) -> usize {
        self.open.lock().flights.len()
    }
}

/// Takes its read out of the map once the read completes or its last caller drops it, unless a later read of the same
/// key already took its place.
struct Landing<K: Hash + Eq, V> {
    open: Weak<Mutex<Open<K, V>>>,
    key: Option<K>,
    id: u64,
}

impl<K: Hash + Eq, V> Drop for Landing<K, V> {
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
