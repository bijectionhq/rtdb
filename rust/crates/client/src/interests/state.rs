//! What the followers of one hub share: which selections are on the stream, and the commits that not all of them have read.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod state_step;

use std::{collections::{BTreeMap, BTreeSet, VecDeque}, sync::Arc};

use rtdb_client_api::{COMMANDS_IN_FLIGHT, ChangeEvent, CursorEnd, Feed, Follow, InterestEvent, InterestPage, Rebuild};
use rtdb_changes::{changes::{series_event_bytes, ChangeAction, ChangeGroup}, interest::Selection};
use rtdb_schema::model::Row;
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::{Anomaly, IncorrectKind, Kind};
use tokio::sync::Notify;

use super::{Followed, FollowedPage};
use state_step::{self as step, Stance};

/// The commits that are kept for a follower which does not read. One that is further behind reads the history itself.
const KEPT_COMMITS: usize = 256;

/// What all kept commits of a hub may hold. Over it, the selection that holds the most lets go of its oldest ones first.
pub(super) const KEPT_BYTES: usize = 32 << 20;

pub(super) type Commit = Arc<ChangeGroup<ChangeEvent>>;

/// The seat of one follower at its selection.
#[derive(Clone, Copy, Debug)]
pub(super) struct Place { interest: u64, seat: u64 }

/// Whether the pages of the stream tell of a selection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Cover {
    /// Its registration has no answer yet.
    Asked,
    /// The kept commits are all that it selects after this version, up to the position of the stream.
    From(Version),
    /// The stream does not carry it, so each follower reads the changes on its own.
    Alone,
}

impl Cover {
    /// The version after which the kept commits are all that is selected.
    fn since(self) -> Option<u64> {
        match self {
            Self::From(from) => Some(from.0),
            Self::Asked | Self::Alone => None,
        }
    }
}

struct Seat {
    /// Every commit up to this one was told, or selects nothing.
    cursor: Version,
    /// The run of the stream under which the cursor is known to be good.
    era: u64,
    /// The outages that its follower knows of.
    outages: u64,
    /// Set until the follower says where it goes on.
    expired: Option<Rebuild>,
    /// The version that its follower waits for, whether or not something changes before.
    awaits: Option<Version>,
}

/// A commit that some follower has not read, and what it holds.
struct Kept { commit: Commit, bytes: usize }

struct Interest {
    key: Vec<u8>,
    selection: Selection,
    cover: Cover,
    commits: VecDeque<Kept>,
    /// What the commits hold together.
    bytes: usize,
    seats: BTreeMap<u64, Seat>,
    news: Arc<Notify>,
}

/// What one follower finds.
pub(super) enum Look {
    Told(Followed),
    /// Everything up to the version it asked for was told.
    Reached,
    /// The stream cannot tell what follows the cursor, so the database is asked. The number goes back with the answer.
    Apart(Follow, u64),
    Broken(Anomaly),
    Wait,
}

pub(super) enum Order {
    Register(u64, Selection),
    Unregister(u64),
}

/// Why the last run of the stream ended, for the cursors that stood where it did.
struct Verdict { at: Version, end: CursorEnd }

#[derive(Default)]
pub(super) struct State {
    interests: BTreeMap<u64, Interest>,
    keys: BTreeMap<Vec<u8>, u64>,
    numbers: u64,
    /// A run goes on over a stream that breaks, and ends with its cursor.
    era: u64,
    verdict: Option<Verdict>,
    /// Where the stream stands, also while it is broken. None before the first one of a run.
    position: Option<Version>,
    /// The cut of the last page of this run.
    cut: Option<rtdb_client_api::Cut>,
    /// The interests whose registration the open stream has not answered.
    unanswered: BTreeSet<u64>,
    /// What was asked and not sent yet.
    orders: VecDeque<Order>,
    /// The orders that the open stream has not answered. It takes no more than [`COMMANDS_IN_FLIGHT`].
    in_flight: usize,
    /// The seats, each with its interest, that wait for a version without a change.
    awaited: BTreeSet<(Version, u64, u64)>,
    outages: u64,
    outage: Option<Anomaly>,
}

impl Interest {
    fn later(&self, cursor: Version) -> impl Iterator<Item = &Commit> {
        self.commits.iter().map(|kept| &kept.commit).filter(move |commit| step::is_unread(commit.at.0, cursor.0))
    }

    /// Whether everything after the cursor, up to the position of the stream, is nothing.
    fn quiet_after(&self, cursor: Version) -> bool {
        step::is_carried(self.cover.since(), cursor.0) && self.later(cursor).next().is_none()
    }

    /// Moves every cursor that has nothing left to read to the position of the stream.
    fn catch_up(&mut self, era: u64, position: Version) {
        let quiet: Vec<u64> = self.seats.iter()
            .filter(|(_, seat)| step::stands(seat.era, era, false, self.quiet_after(seat.cursor))).map(|(&id, _)| id).collect();
        for id in quiet {
            if let Some(seat) = self.seats.get_mut(&id) { seat.cursor = Version(step::advanced(seat.cursor.0, position.0)); }
        }
    }

    /// Lets go of the commits that no follower still has to read, and of the oldest where there are too many.
    fn trim(&mut self) {
        while let Some(oldest) = self.commits.front().map(|kept| kept.commit.at) {
            let unread = self.seats.values().any(|seat| step::is_unread(oldest.0, seat.cursor.0));
            if !step::may_forget(self.commits.len(), KEPT_COMMITS, unread) { return; }
            self.forget_oldest();
        }
    }

    fn keep(&mut self, commit: ChangeGroup<ChangeEvent>) {
        let bytes = commit.events.iter().map(held_bytes).sum();
        self.bytes += bytes;
        self.commits.push_back(Kept { commit: Arc::new(commit), bytes });
    }

    /// Lets go of the oldest commit, and says what it held. A follower that has not read it reads the history itself.
    fn forget_oldest(&mut self) -> Option<usize> {
        let Kept { commit, bytes } = self.commits.pop_front()?;
        self.bytes -= bytes;
        if let Cover::From(from) = &mut self.cover { *from = Version(step::advanced(from.0, commit.at.0)); }
        Some(bytes)
    }

    fn uncover(&mut self) {
        self.cover = Cover::Asked;
        self.commits.clear();
        self.bytes = 0;
    }
}

/// What an event holds in memory.
fn held_bytes(event: &ChangeEvent) -> usize {
    size_of::<ChangeEvent>() + match event {
        ChangeEvent::Row { change, .. } => change.place.len() + change.id.len() + change.before.iter().map(Row::held_bytes).sum::<usize>()
            + action_bytes(&change.action),
        ChangeEvent::ErasedRange { place, id, end, .. } => place.len() + id.len() + end.as_ref().map_or(0, Vec::len),
        ChangeEvent::Unnamed { .. } => 0,
    }
}

/// What the image or the edit of a change holds in memory.
fn action_bytes(action: &ChangeAction) -> usize {
    match action {
        ChangeAction::Put(image) => image.held_bytes(),
        ChangeAction::InstantSeries(edit) => series_event_bytes(edit),
        ChangeAction::Touched | ChangeAction::Delete | ChangeAction::Erased | ChangeAction::ErasedAddress | ChangeAction::Schema => 0,
    }
}

impl State {
    pub(super) fn era(&self) -> u64 { self.era }

    fn number(&mut self) -> u64 {
        self.numbers += 1;
        self.numbers
    }

    /// Takes a seat at a selection. `key` names it, so that equal selections are registered once.
    pub(super) fn join(&mut self, key: Vec<u8>, selection: Selection, after: Version) -> (Place, Arc<Notify>) {
        let seat = self.number();
        let taken = Seat { cursor: after, era: self.era, outages: self.outages, expired: None, awaits: None };
        let known = self.keys.get(&key).copied();
        if let Some(id) = known && let Some(interest) = self.interests.get_mut(&id) {
            interest.seats.insert(seat, taken);
            return (Place { interest: id, seat }, Arc::clone(&interest.news));
        }
        let id = self.number();
        let cover = Cover::Asked;
        self.unanswered.insert(id);
        self.orders.push_back(Order::Register(id, selection.clone()));
        let news = Arc::new(Notify::new());
        self.keys.insert(key.clone(), id);
        self.interests.insert(id, Interest {
            key, selection, cover, commits: VecDeque::new(), bytes: 0, seats: BTreeMap::from([(seat, taken)]), news: Arc::clone(&news),
        });
        (Place { interest: id, seat }, news)
    }

    /// Gives up a seat. True if it was the last one of the hub, whose stream then ends.
    pub(super) fn leave(&mut self, place: Place) -> bool {
        let Some(interest) = self.interests.get_mut(&place.interest) else { return self.interests.is_empty() };
        if let Some(until) = interest.seats.remove(&place.seat).and_then(|seat| seat.awaits) {
            self.awaited.remove(&(until, place.interest, place.seat));
        }
        if !interest.seats.is_empty() {
            interest.trim();
            return false;
        }
        self.retire(place.interest)
    }

    /// Ends an interest that nobody follows any more. True if it was the last one.
    fn retire(&mut self, id: u64) -> bool {
        let Some(gone) = self.interests.remove(&id) else { return false };
        self.keys.remove(&gone.key);
        self.unanswered.remove(&id);
        self.withdraw(id, gone.cover == Cover::Alone);
        if !self.interests.is_empty() { return false; }
        self.begin_era(None);
        true
    }

    /// Takes back a registration that is not sent yet, and orders the end of one that was.
    fn withdraw(&mut self, id: u64, alone: bool) {
        let queued = self.orders.len();
        self.orders.retain(|order| !matches!(order, Order::Register(held, _) if *held == id));
        if step::owes_end(alone, queued, self.orders.len()) { self.orders.push_back(Order::Unregister(id)); }
    }

    fn taken(&self, place: Place) -> Option<(&Interest, &Seat)> {
        let interest = self.interests.get(&place.interest)?;
        Some((interest, interest.seats.get(&place.seat)?))
    }

    /// Changes a seat, and lets go of what it was the last to read.
    fn seat(&mut self, place: Place, change: impl FnOnce(&mut Seat)) {
        let Some(interest) = self.interests.get_mut(&place.interest) else { return };
        if let Some(seat) = interest.seats.get_mut(&place.seat) { change(seat); }
        interest.trim();
    }

    /// A wait begins. An outage that is already over is not its own.
    pub(super) fn attend(&mut self, place: Place) {
        let outages = self.outages;
        self.seat(place, |seat| seat.outages = outages);
    }

    /// What there is for a follower. A page that it is given counts as read.
    pub(super) fn look(&mut self, place: Place, until: Option<Version>) -> Look {
        let Some((interest, seat)) = self.taken(place) else { return Look::Broken(vacant()) };
        match self.stance(interest, seat, until) {
            Stance::Ended(end) => self.tell_end(place, end),
            Stance::Reached => Look::Reached,
            Stance::Apart => self.apart(interest, seat.cursor),
            Stance::Follows => self.look_on(place, until),
        }
    }

    /// Where a follower stands to the stream, before any page of it is read.
    fn stance(&self, interest: &Interest, seat: &Seat, until: Option<Version>) -> Stance<CursorEnd> {
        step::stance(
            seat.expired.map(CursorEnd::Expired),
            until.is_some_and(|until| step::is_reached(until.0, self.covered(interest, seat).0)),
            seat.era == self.era,
            self.known_end(seat),
            step::asks_apart(interest.cover == Cover::Alone, interest.cover.since(), seat.cursor.0),
        )
    }

    /// Tells a follower why its cursor goes no further. An expired one hears it again until it resumes.
    fn tell_end(&mut self, place: Place, end: CursorEnd) -> Look {
        self.end(place, self.era, end);
        Look::Told(Followed::Ended(end))
    }

    /// What the stream has for a follower that stands on it.
    fn look_on(&mut self, place: Place, until: Option<Version>) -> Look {
        if let Some(page) = self.page(place) { return Look::Told(Followed::Page(page)); }
        if let Some(outage) = self.unheard_outage(place) { return Look::Broken(outage); }
        if let Some(until) = until { self.await_version(place, until); }
        Look::Wait
    }

    fn apart(&self, interest: &Interest, after: Version) -> Look {
        Look::Apart(Follow { selection: interest.selection.clone(), after, limit_commits: 0 }, self.era)
    }

    /// Why the last run of the stream ended, if the seat stood where that run did.
    fn known_end(&self, seat: &Seat) -> Option<CursorEnd> {
        let verdict = self.verdict.as_ref()?;
        step::hears_end(seat.era, self.era, verdict.at.0, seat.cursor.0).then_some(verdict.end)
    }

    /// An outage that the follower does not know of. It is told once.
    fn unheard_outage(&mut self, place: Place) -> Option<Anomaly> {
        if self.taken(place)?.1.outages == self.outages { return None; }
        self.attend(place);
        Some(self.outage.clone().unwrap_or_else(vacant))
    }

    /// A seat waits for one version at a time, so a wait that was dropped leaves nothing behind.
    fn await_version(&mut self, place: Place, until: Version) {
        let Some(seat) = self.interests.get_mut(&place.interest).and_then(|interest| interest.seats.get_mut(&place.seat)) else { return };
        if let Some(earlier) = seat.awaits.replace(until) { self.awaited.remove(&(earlier, place.interest, place.seat)); }
        self.awaited.insert((until, place.interest, place.seat));
    }

    /// The kept commits after a cursor. They count as read.
    pub(super) fn page(&mut self, place: Place) -> Option<FollowedPage> {
        let (interest, seat) = self.taken(place)?;
        if seat.era != self.era || seat.expired.is_some() { return None; }
        if !step::is_carried(interest.cover.since(), seat.cursor.0) { return None; }
        let commits: Vec<Commit> = interest.later(seat.cursor).cloned().collect();
        let through = self.cut.filter(|_| !commits.is_empty())?;
        self.seat(place, |seat| seat.cursor = Version(step::advanced(seat.cursor.0, through.basis.version().0)));
        Some(FollowedPage { through, commits })
    }

    fn covered(&self, interest: &Interest, seat: &Seat) -> Version {
        let stands = step::stands(seat.era, self.era, seat.expired.is_some(), interest.quiet_after(seat.cursor));
        Version(step::covered(seat.cursor.0, self.position.map(|position| position.0), stands))
    }

    /// The version up to which the follower knows of every change.
    pub(super) fn covered_through(&self, place: Place) -> Option<Version> {
        self.taken(place).map(|(interest, seat)| self.covered(interest, seat))
    }

    /// Says where a follower goes on after a read of its own.
    pub(super) fn resume(&mut self, place: Place, at: Version) {
        let (era, outages) = (self.era, self.outages);
        self.seat(place, |seat| *seat = Seat { cursor: at, era, outages, expired: None, awaits: seat.awaits });
    }

    fn end(&mut self, place: Place, era: u64, end: CursorEnd) {
        self.seat(place, |seat| match end {
            CursorEnd::Restored(restore) => (seat.cursor, seat.era) = (restore.at, era),
            CursorEnd::Expired(rebuild) => seat.expired = Some(rebuild),
        });
    }

    /// Takes the answer of the database to a follower that asked apart from the stream, in the run `era`. None if nothing that it
    /// follows has changed.
    pub(super) fn answered(&mut self, place: Place, era: u64, feed: Feed) -> Option<Followed> {
        let end = match feed {
            Feed::Page(page) => {
                self.seat(place, |seat| (seat.cursor, seat.era) = (page.through.basis.version(), era));
                if page.commits.is_empty() { return None; }
                return Some(Followed::Page(FollowedPage { through: page.through, commits: page.commits.into_iter().map(Arc::new).collect() }));
            }
            Feed::Restored(restore) => CursorEnd::Restored(restore),
            Feed::Expired(rebuild) => CursorEnd::Expired(rebuild),
        };
        self.end(place, era, end);
        Some(Followed::Ended(end))
    }

    /// A stream is opened, and every interest is registered anew. The answer is where it starts. It goes on where the last one of
    /// this run broke, and otherwise starts at the cursor of the follower that waits.
    pub(super) fn open(&mut self, place: Place) -> Option<Version> {
        let cursor = self.taken(place)?.1.cursor;
        self.in_flight = 0;
        self.unanswered = self.interests.keys().copied().collect();
        for interest in self.interests.values_mut().filter(|interest| interest.cover == Cover::Alone) { interest.cover = Cover::Asked; }
        self.orders = self.interests.iter().map(|(&id, interest)| Order::Register(id, interest.selection.clone())).collect();
        Some(*self.position.get_or_insert(cursor))
    }

    /// The orders that the stream has credit for, the oldest first.
    pub(super) fn orders(&mut self) -> Vec<Order> {
        let sent = step::credit(self.orders.len(), COMMANDS_IN_FLIGHT, self.in_flight);
        self.in_flight += sent;
        self.orders.drain(..sent).collect()
    }

    /// The stream answered an order, which gives its credit back.
    pub(super) fn answered_order(&mut self) { self.in_flight = step::less(self.in_flight, 1); }

    pub(super) fn registered(&mut self, id: u64, after: Version) {
        self.answered_order();
        self.unanswered.remove(&id);
        let Some(interest) = self.interests.get_mut(&id) else { return };
        if interest.cover == Cover::Asked { interest.cover = Cover::From(after); }
        interest.news.notify_waiters();
    }

    /// The stream does not take the interest, so each of its followers asks the database, which either serves it or says why not.
    pub(super) fn refused(&mut self, id: u64) {
        self.answered_order();
        self.unanswered.remove(&id);
        self.set_apart(id);
    }

    /// The stream carried the interest up to where it stands.
    pub(super) fn dropped(&mut self, id: u64) {
        if let Some((position, interest)) = self.position.zip(self.interests.get_mut(&id)) { interest.catch_up(self.era, position); }
        self.set_apart(id);
    }

    fn set_apart(&mut self, id: u64) {
        let Some(interest) = self.interests.get_mut(&id) else { return };
        interest.uncover();
        interest.cover = Cover::Alone;
        interest.news.notify_waiters();
    }

    pub(super) fn told(&mut self, page: InterestPage) {
        self.close_unanswered();
        let touched = self.keep_page(page.commits);
        (self.position, self.cut) = (Some(page.through.basis.version()), Some(page.through));
        self.wake_reached(page.through.basis.version());
        self.trim_each(&touched);
        self.make_room();
        self.wake_each(&touched);
    }

    fn trim_each(&mut self, touched: &BTreeSet<u64>) {
        for id in touched {
            if let Some(interest) = self.interests.get_mut(id) { interest.trim(); }
        }
    }

    fn wake_each(&self, touched: &BTreeSet<u64>) {
        for id in touched {
            if let Some(interest) = self.interests.get(id) { interest.news.notify_waiters(); }
        }
    }

    /// Ends the kept commits of each interest that is being registered anew.
    fn close_unanswered(&mut self) {
        // A registration that is still on its way takes effect after this page, so the kept commits end before it.
        for id in &self.unanswered {
            let Some(interest) = self.interests.get_mut(id).filter(|interest| interest.cover != Cover::Asked) else { continue };
            if let Some(position) = self.position { interest.catch_up(self.era, position); }
            interest.uncover();
            interest.news.notify_waiters();
        }
    }

    /// Keeps the commits of a page, and names the interests that they change.
    fn keep_page(&mut self, commits: Vec<ChangeGroup<InterestEvent>>) -> BTreeSet<u64> {
        let mut touched = BTreeSet::new();
        for ChangeGroup { at, events } in commits {
            for (id, events) in by_interest(events) {
                if self.keep_part(id, ChangeGroup { at, events }) { touched.insert(id); }
            }
        }
        touched
    }

    /// Keeps what a commit changes of one interest. False where the stream does not carry it.
    fn keep_part(&mut self, id: u64, commit: ChangeGroup<ChangeEvent>) -> bool {
        let Some(interest) = self.interests.get_mut(&id).filter(|interest| interest.cover.since().is_some()) else { return false };
        interest.keep(commit);
        true
    }

    /// Wakes each follower that waits for no later version than `position`.
    fn wake_reached(&mut self, position: Version) {
        while let Some((_, id, seat)) = self.awaited.first().copied().filter(|(until, ..)| step::is_reached(until.0, position.0)) {
            self.awaited.pop_first();
            let Some(interest) = self.interests.get_mut(&id) else { continue };
            if let Some(seat) = interest.seats.get_mut(&seat) { seat.awaits = None; }
            interest.news.notify_waiters();
        }
    }

    /// Lets go of commits until the rest fits [`KEPT_BYTES`]. Those who lose one read the history at their own pace.
    fn make_room(&mut self) {
        let held: usize = self.interests.values().map(|interest| interest.bytes).sum();
        let mut over = step::less(held, KEPT_BYTES);
        while over > 0 {
            let Some(largest) = self.interests.values_mut().max_by_key(|interest| interest.bytes) else { return };
            let Some(freed) = largest.forget_oldest() else { return };
            over = step::less(over, freed);
        }
    }

    /// The cursor of the stream goes no further. The followers that stood at it hear why, and every other one asks the database
    /// about its own cursor. Without a reason all of them ask.
    pub(super) fn lost(&mut self, end: Option<CursorEnd>) {
        let position = self.position;
        for interest in self.interests.values_mut() {
            if let Some(position) = position { interest.catch_up(self.era, position); }
            interest.uncover();
        }
        self.begin_era(position.zip(end).map(|(at, end)| Verdict { at, end }));
    }

    fn begin_era(&mut self, verdict: Option<Verdict>) {
        self.era += 1;
        (self.verdict, self.position, self.cut) = (verdict, None, None);
        self.unanswered.clear();
        self.orders.clear();
        self.awaited.clear();
        self.wake_all();
    }

    /// No stream opened for as long as one is tried. Every follower that waits hears of it, and the next wait tries again.
    pub(super) fn gave_up(&mut self, anomaly: Anomaly) {
        self.outages += 1;
        self.outage = Some(anomaly);
        self.wake_all();
    }

    fn wake_all(&self) {
        for interest in self.interests.values() { interest.news.notify_waiters(); }
    }
}

/// The events of each interest, in the order of the commit.
fn by_interest(events: Vec<InterestEvent>) -> BTreeMap<u64, Vec<ChangeEvent>> {
    let mut parts: BTreeMap<u64, Vec<ChangeEvent>> = BTreeMap::new();
    for event in events { parts.entry(event.interest).or_default().push(event.event); }
    parts
}

/// A follower holds its seat for as long as it lives, so none is asked for without one.
fn vacant() -> Anomaly { Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "The follower has no seat") }
