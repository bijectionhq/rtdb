//! One stream of changes for all that a process follows of one database.
//!
//! Many readers follow few selections. An [`InterestHub`] registers each selection once, and a [`Follower`] or a [`Subscription`]
//! reads what the stream tells of it. No task drives the stream: one of the followers that wait does, for all of them.
use std::{sync::Arc, time::Duration};

use bijection_effects::Tick;
use parking_lot::Mutex;
use prost::Message;
use rtdb_adapter_api::typed;
use rtdb_client_api::{CursorEnd, InterestSource, InterestStream, Notice};
use rtdb_changes::interest::Selection;
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::Anomaly;
use tokio::sync::{Mutex as Turn, Notify};

use crate::{Effects, retry::Sends, window::STANDING};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interests_step;
mod rows;
pub use rows::{MultiFollower, RowUpdate, RowWatch};
mod state;
mod subscription;
mod views;
pub use views::{HeadWatch, Perishable, ViewSubscription};

use state::{Commit, Look, Order, Place, State};
pub use subscription::{Subscription, Touched, Wake};

/// What follows the cursor of a [`Follower`].
#[derive(Clone, Debug, PartialEq)]
pub enum Followed {
    Page(FollowedPage),
    /// After a restore the follower goes on from its `at` by itself. After an expiry it needs [`Follower::resume`], and says the
    /// same until then.
    Ended(CursorEnd),
}

#[derive(Clone, Debug, PartialEq)]
pub struct FollowedPage {
    /// The page covers every version after the cursor up to this one.
    pub through: rtdb_client_api::Cut,
    /// At least one commit, each with at least one change of the selection.
    pub commits: Vec<Commit>,
}

/// All that a process follows of one database under one authority. Its clones are one hub.
#[derive(Clone)]
pub struct InterestHub(Arc<Hub>);

struct Hub {
    source: Arc<dyn InterestSource>,
    effects: Effects,
    state: Mutex<State>,
    head: Turn<Option<(Tick, rtdb_client_api::Cut)>>,
    /// The stream belongs to the follower that drives it. The others wait for news or for the turn.
    stream: Turn<Stream>,
    /// A follower came or went, so the stream has an order to send.
    ordered: Notify,
}

#[derive(Default)]
struct Stream {
    /// The stream and the run it belongs to.
    open: Option<(u64, Box<dyn InterestStream>)>,
    /// The sends since a stream last stood long enough.
    sends: Option<Sends>,
    stands_since: Option<Tick>,
    /// When the next one may be opened, after one broke.
    pause_until: Option<Tick>,
}

impl InterestHub {
    /// Bind live delivery and replay to the very same database and authority.
    pub fn new(source: Arc<dyn InterestSource>, effects: Effects) -> Self {
        Self(Arc::new(Hub {
            source, effects, state: Mutex::default(), head: Turn::default(), stream: Turn::default(), ordered: Notify::new(),
        }))
    }

    pub fn database_id(&self) -> rtdb_client_api::DatabaseId { self.0.source.id() }

    /// Follows one selection. Every commit up to `after` is known to the caller.
    pub fn follow(&self, selection: Selection, after: Version) -> Follower {
        let key = typed::selection_to_wire(&selection).encode_to_vec();
        let (place, news) = self.0.state.lock().join(key, selection, after);
        self.0.ordered.notify_one();
        Follower { hub: Arc::clone(&self.0), place, news }
    }

    /// Waits for changes of any of the selections. The caller has read them at `basis`.
    pub fn subscribe(&self, selections: impl IntoIterator<Item = Selection>, basis: Version) -> Subscription {
        let legs = selections.into_iter().map(|selection| self.follow(selection, basis)).collect();
        Subscription::new(legs, Arc::clone(&self.0.effects.clock))
    }
}

/// One reader of one selection. Dropping it ends its interest, and the last one of a hub ends the stream.
///
/// A wait that is dropped loses nothing. One that is kept but not polled can hold up the other followers of the hub, because it may
/// be the one that drives the stream.
pub struct Follower {
    hub: Arc<Hub>,
    place: Place,
    news: Arc<Notify>,
}

impl Drop for Follower {
    fn drop(&mut self) {
        let last = self.hub.state.lock().leave(self.place);
        self.hub.ordered.notify_one();
        // Nobody waits, so the turn is free. Were it not, the next turn would find a stream of an earlier run and drop it.
        if last && let Ok(mut stream) = self.hub.stream.try_lock() { *stream = Stream::default(); }
    }
}

impl Follower {
    /// Waits for the next commits that change the selection, or for the end of the cursor.
    ///
    /// An error leaves the cursor where it is, and the call can be repeated.
    pub async fn next(&mut self) -> Result<Followed, Anomaly> {
        loop {
            if let Some(told) = self.advance(None).await? { return Ok(told); }
        }
    }

    /// Waits until every change up to `version` is known. `None` says that there was none.
    pub async fn through(&mut self, version: Version) -> Result<Option<Followed>, Anomaly> { self.advance(Some(version)).await }

    /// The version up to which every change is known to the caller.
    pub fn covered_through(&self) -> Version {
        let covered = self.hub.state.lock().covered_through(self.place);
        Version(interests_step::known_through(covered.map(|at| at.0)))
    }

    /// Goes on from another version, at which the caller has read again.
    pub fn resume(&mut self, at: Version) { self.hub.state.lock().resume(self.place, at); }

    /// The commits that are already here.
    fn ready(&mut self) -> Option<FollowedPage> { self.hub.state.lock().page(self.place) }

    async fn advance(&mut self, until: Option<Version>) -> Result<Option<Followed>, Anomaly> {
        let hub = Arc::clone(&self.hub);
        let mut turn: Option<tokio::sync::MutexGuard<'_, Stream>> = None;
        hub.state.lock().attend(self.place);
        loop {
            let news = self.news.notified();
            tokio::pin!(news);
            // What is told after this look wakes the wait below.
            news.as_mut().enable();
            let look = hub.state.lock().look(self.place, until);
            match look {
                Look::Told(told) => return Ok(Some(told)),
                Look::Reached => return Ok(None),
                Look::Broken(anomaly) => return Err(anomaly),
                Look::Apart(follow, era) => {
                    turn = None;
                    let feed = hub.source.changes(&follow).await?;
                    if let rtdb_client_api::Feed::Page(page) = &feed && !page.follows(hub.source.id(), &follow) {
                        return Err(crate::answers::malformed());
                    }
                    let told = hub.state.lock().answered(self.place, era, feed);
                    if told.is_some() { return Ok(told); }
                }
                Look::Wait => match &mut turn {
                    Some(stream) => hub.drive(&mut *stream, self.place).await,
                    None => tokio::select! {
                        biased;
                        () = news => {}
                        // The look is repeated with the turn, for what the last driver told before it gave the turn up.
                        stream = hub.stream.lock() => turn = Some(stream),
                    },
                },
            }
        }
    }
}

impl Hub {
    /// Moves the stream by one notice or one order.
    async fn drive(&self, stream: &mut Stream, place: Place) {
        if let Some(until) = stream.pause_until {
            self.effects.clock.sleep_until(until).await;
            stream.pause_until = None;
        }
        self.order(stream, place);
        let Some((_, open)) = &mut stream.open else { return };
        let notice = tokio::select! {
            biased;
            () = self.ordered.notified() => return,
            notice = open.next() => notice,
        };
        self.hear(stream, notice);
    }

    /// Opens a stream where there is none for this run, and sends what was asked, as far as its credit goes. The rest follows as
    /// the answers come.
    fn order(&self, stream: &mut Stream, place: Place) {
        let mut state = self.state.lock();
        if !self.open_run(stream, &mut state, place) { return; }
        let Some((_, open)) = &mut stream.open else { return };
        for order in state.orders() {
            match order {
                Order::Register(id, selection) => open.register(id, &selection),
                Order::Unregister(id) => open.unregister(id),
            }
        }
    }

    /// Opens a stream where there is none for this run. False if the follower has no cursor to open it at.
    fn open_run(&self, stream: &mut Stream, state: &mut State, place: Place) -> bool {
        if interests_step::is_current(stream.open.as_ref().map(|(era, _)| *era), state.era()) { return true; }
        let Some(after) = state.open(place) else { return false };
        stream.stands_since = None;
        stream.open = Some((state.era(), Arc::clone(&self.source).open(after)));
        true
    }

    fn hear(&self, stream: &mut Stream, notice: Notice) {
        let mut state = self.state.lock();
        match notice {
            Notice::Page(page) => state.told(page),
            Notice::Ended(end) => lose(stream, &mut state, Some(end)),
            // Each follower asks the database itself, which says what is wrong with its own cursor and selection.
            Notice::Failed(_) => lose(stream, &mut state, None),
            Notice::Broken(anomaly) => self.recover(stream, &mut state, anomaly),
            interest => self.hear_interest(stream, &mut state, interest),
        }
    }

    /// Takes what the stream says of one interest. [`Self::hear`] takes every notice about the stream itself.
    fn hear_interest(&self, stream: &mut Stream, state: &mut State, notice: Notice) {
        match notice {
            Notice::Registered { id, after } => self.registered(stream, state, id, after),
            Notice::Refused { id, .. } => state.refused(id),
            Notice::Unregistered { .. } => state.answered_order(),
            Notice::Dropped { id, .. } => state.dropped(id),
            Notice::Page(_) | Notice::Ended(_) | Notice::Failed(_) | Notice::Broken(_) => lose(stream, state, None),
        }
    }

    /// A stream stands from its first registration on.
    fn registered(&self, stream: &mut Stream, state: &mut State, id: u64, after: Version) {
        stream.stands_since.get_or_insert_with(|| self.effects.clock.now());
        state.registered(id, after);
    }

    /// Says when another stream may be opened at the same cursor, or tells the followers that none will be for now.
    fn recover(&self, stream: &mut Stream, state: &mut State, anomaly: Anomaly) {
        stream.open = None;
        match self.pause(stream, &anomaly) {
            Some(pause) => stream.pause_until = Some(self.effects.clock.now() + pause),
            None => {
                stream.sends = None;
                state.gave_up(anomaly);
            }
        }
    }

    /// How long to wait after a stream broke. None once it was tried often enough.
    fn pause(&self, stream: &mut Stream, anomaly: &Anomaly) -> Option<Duration> {
        self.source.learn(anomaly);
        let stood = stream.stands_since.take().map(|since| self.effects.clock.now().saturating_duration_since(since));
        if interests_step::is_new_outage(stood.map(|stood| stood.as_nanos()), STANDING.as_nanos()) { stream.sends = None; }
        stream.sends.get_or_insert_with(Sends::new).pause(anomaly, None, &*self.effects.entropy)
    }
}

/// The cursor of the stream goes no further, so the stream ends with all that was known of it.
fn lose(stream: &mut Stream, state: &mut State, end: Option<CursorEnd>) {
    *stream = Stream::default();
    state.lost(end);
}

#[cfg(test)]
mod tests;
