//! Database-local retained-cut holds and collection.

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex, Weak}};

use rtdb_history::history_pin::{
    CursorPinWindow, DEFAULT_PIN_LIMITS, FeedPinRequest, HistoryPinState, PinClass, PinOccupancy, PinRegister, PinTerms, check_arm, feed_pin_name, settling_key,
};
use rtdb_history::pin_leases::{PinKey, PinLeases};
use rtdb_index::read_token::{DerivedReadToken, TokenPayload};
use rtdb_value::{
    coord::{DatabaseId, TimedCut, Version},
    error::{Anomaly, IncorrectKind, Kind, NotFoundKind, Overload},
    hash::Digest,
    timestamp::Timestamp,
    unit_digest::UnitDigest,
};

use rtdb_typed::{
    changes::{ChangeCursor, ChangeLimits, Changes, CursorPinLapsing, FeedWindow, KeyedSelection, PinnedChanges, feed_window, lanes::Lane},
    filter::ValidSelect,
    interest::{IndexedSelection, RegistryHistory, RegistryPin, RegistrySnapshot, Selection, indexed_change_window},
};
use rtdb_value::labels::ReaderScope;

use super::{MemoryDatabase, Result};

#[derive(Debug)]
pub enum IndexedSealedChanges {
    Page { changes: Changes, registry_frontier: RegistryPin },
    RegistryChanged { prefix: Changes, registry_frontier: RegistryPin, registry_pin: RegistryPin },
    Restored { cap: Version, at: Version, cap_time: Option<Timestamp> },
}

struct EmbeddedRegistryHistory<'a> {
    database: &'a MemoryDatabase,
    scope: &'a ReaderScope,
    interest: (u64, &'a IndexedSelection),
    erased: &'a BTreeSet<UnitDigest>,
    budget: super::source::Budget,
}

impl RegistryHistory for EmbeddedRegistryHistory<'_> {
    async fn capture(&mut self, position: u64) -> Result<RegistrySnapshot> {
        let state = self.database.retained(position)?;
        let cut = self.database.timed_cut(position, state);
        let definitions = state.definitions.as_ref();
        let source = super::source::MemorySections::new(self.database, cut, self.scope, state, &state.carries, self.erased);
        let (id, selection) = self.interest;
        let observed = selection.registry_at(&source, definitions, cut, self.scope, &mut self.budget).await?;
        Ok(RegistrySnapshot::new(cut, BTreeMap::from([(id, observed)])))
    }
}

/// One embedded cursor enrollment under its authenticated principal and caller-chosen id.
pub struct CursorPin {
    database: DatabaseId,
    name: String,
    opened_at: u64,
    cursor: ChangeCursor,
    window: CursorPinWindow,
}

impl CursorPin {
    pub fn warning_at(&self) -> Timestamp { self.window.warn_at }
}

#[derive(Default)]
pub(super) struct Retention {
    pub(super) floor: u64,
    pins: PinLeases,
    witnessed_lo: Option<Timestamp>,
    forks: Mutex<Vec<(u64, Weak<()>)>>,
    parent_link: Option<Arc<()>>,
}

impl Retention {
    pub(super) fn live_pin(&self, name: &str) -> Option<HistoryPinState> {
        self.pins.held().get(name).copied().filter(|pin| pin.holds(self.witnessed_lo))
    }

    pub(super) fn at(floor: u64) -> Self {
        Self { floor, ..Self::default() }
    }

    pub(super) fn fork(&self, at: u64, child: &mut Self) {
        let linked = Arc::new(());
        self.forks.lock().expect("memory fork pins").push((at, Arc::downgrade(&linked)));
        child.parent_link = Some(linked);
        // The witnessed bound never falls, so a key the parent refuses as expired stays refused in the child.
        child.witnessed_lo = self.witnessed_lo;
    }

    /// Folds the witnessed lower bound into the register as the durable fold does: unarmed pins past their expiry end,
    /// and every armed request past its fence settles as refused (`PinFenceSettlement`).
    fn expire(&mut self) {
        self.pins.expire(self.witnessed_lo);
    }

    pub(super) fn witnessed_time(&self) -> Timestamp {
        self.witnessed_lo.unwrap_or(Timestamp::MIN)
    }

    pub(super) fn witnessed_lower(&self) -> Option<Timestamp> { self.witnessed_lo }

    pub(super) fn pins_before(&self, at: Timestamp) -> u64 {
        self.pins.held().values().filter(|pin| pin.time < at).count() as u64
    }

    fn oldest(&mut self) -> Option<u64> {
        let forks = self.forks.get_mut().expect("memory fork pins");
        forks.retain(|(_, child)| child.strong_count() > 0);
        self.pins.held().values().filter_map(|hold| hold.after).chain(forks.iter().map(|(at, _)| *at)).min()
    }
}

impl MemoryDatabase {
    /// Read a complete page of an indexed window over a terminally sealed memory database.
    pub async fn sealed_indexed_changes(
        &self, after: u64, through: Option<u64>, limits: ChangeLimits, interest: (u64, &IndexedSelection),
        scope: &ReaderScope, budget: usize, expected: Option<Digest>,
    ) -> Result<IndexedSealedChanges> {
        self.require_live()?;
        let id = DatabaseId(self.id);
        let erased = {
            let family = self.erasures.lock().expect("memory erase ledger");
            if family.open(id) {
                return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "The memory database is not sealed"));
            }
            family.closed_units(id)
        };
        let through = through.unwrap_or(self.head);
        if after > through || through > self.head {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid sealed change page bound"));
        }
        if after < self.retention.floor {
            self.retained(after)?;
        }
        let through = match feed_window(after, through, self.restores.iter().rev(), |&&(cap, at)| (cap, at)) {
            FeedWindow::Restored(&(cap, at)) => {
                let cap_time = self.history.get(&cap).and_then(|entry| entry.state.time);
                return Ok(IndexedSealedChanges::Restored { cap: Version(cap), at: Version(at), cap_time });
            }
            FeedWindow::Through(through) => through,
        };
        let mut history = EmbeddedRegistryHistory { database: self, scope, interest, erased: &erased, budget: super::source::Budget::new(budget) };
        let window = indexed_change_window(after, through, expected, &mut history).await?;
        let page = self.change_page(ChangeCursor::Commit(Version(after)), Some(window.through.basis.position()),
            limits, window.opening.rows(interest.0), ValidSelect::All, scope)?;
        let Changes::Page { mut through, cursor, mut groups, range_completeness } = page else {
            return Err(DerivedReadToken::invalid());
        };
        if cursor.ordinal().is_some() {
            let partial = through.basis.version();
            groups.retain(|group| group.at < partial);
            let complete = partial.0 - 1;
            if complete <= after {
                return Err(Anomaly::overloaded(Overload::ChangeFeedBytes, "A sealed change commit exceeds the page limit"));
            }
            through = self.timed_cut(complete, self.retained(complete)?);
        }
        let family = self.erasures.lock().expect("memory erase ledger");
        if family.closed_units(id) != erased {
            return Err(DerivedReadToken::invalid());
        }
        let (registry_frontier, changed) = window.frontier(through).ok_or_else(DerivedReadToken::invalid)?;
        let changes = Changes::Page { through, cursor: ChangeCursor::Commit(through.basis.version()), groups, range_completeness };
        Ok(match changed {
            Some(registry_pin) => IndexedSealedChanges::RegistryChanged { prefix: changes, registry_frontier, registry_pin },
            None => IndexedSealedChanges::Page { changes, registry_frontier },
        })
    }

    /// Folds the caller's keeper-time lower bound. Commit timestamps cannot expire holds.
    pub fn witness_time(&mut self, witnessed_lo: Timestamp) {
        self.retention.witnessed_lo = self.retention.witnessed_lo.max(Some(witnessed_lo));
        self.retention.expire();
    }

    /// This database's pin register as an operator reads it (`ReadPinRegister`): each class's budget and its live members
    /// at its folded witness, the same value the durable fold answers with.
    pub fn pin_register(&self) -> PinRegister {
        PinRegister { limits: DEFAULT_PIN_LIMITS, occupancy: PinOccupancy::of(self.retention.pins.held().values(), self.retention.witnessed_lo) }
    }

    /// Acquires a bounded pin in the read class of the same register as ordinary feed holds (R45, R62).
    pub fn enroll_cursor(
        &mut self, cursor: ChangeCursor, client_id: u64, principal: &[u8], time: Timestamp,
    ) -> Result<CursorPin> {
        let name = format!("cursor:{}", feed_pin_name(principal, client_id));
        let cut_time = self.cursor_pin_cut(cursor)?;
        let started = time.max(self.retention.witnessed_time());
        let window = CursorPinWindow::starting(started, cut_time)?;
        let opened_at = self.next_cut(time)?;
        let held = HistoryPinState {
            time: cut_time.unwrap_or(Timestamp::MIN), expires: window.expires, at: Some(opened_at),
            after: Some(cursor.version().0), cursor_started: Some(started), class: PinClass::Read, admit_before: started, settling: None, account: None,
        };
        self.retention.pins.take_cursor(name.clone(), held, DEFAULT_PIN_LIMITS, opened_at, self.retention.witnessed_lo)?;
        self.publish_control(opened_at, time);
        Ok(CursorPin { database: DatabaseId(self.id), name, opened_at, cursor, window })
    }

    /// Move the retained floor forward only when the consumer acknowledges progress.
    pub fn advance_cursor_pin(&mut self, pin: &mut CursorPin, cursor: ChangeCursor, time: Timestamp) -> Result<()> {
        let held = self.require_cursor_pin(pin)?;
        if !cursor.covers(pin.cursor) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A cursor acknowledgement must cover the enrolled cursor"));
        }
        if cursor == pin.cursor { return Ok(()); }
        let cut_time = self.cursor_pin_cut(cursor)?.unwrap_or(Timestamp::MIN);
        let next = HistoryPinState { time: cut_time, after: Some(cursor.version().0), ..held };
        if next == held {
            // Progress inside the pinned commit moves no floor.
            pin.cursor = cursor;
            return Ok(());
        }
        let at = self.next_cut(time)?;
        self.retention.pins.take_cursor(pin.name.clone(), next, DEFAULT_PIN_LIMITS, at, self.retention.witnessed_lo)?;
        pin.cursor = cursor;
        self.publish_control(at, time);
        Ok(())
    }

    pub fn changes_held(
        &self, pin: &CursorPin, after: ChangeCursor, through: Option<u64>, limits: ChangeLimits,
        selection: &Selection, scope: &ReaderScope,
    ) -> Result<PinnedChanges> {
        self.held_changes(pin, after, || self.changes(after, through, limits, selection, scope))
    }

    /// Reads a keyed lane under the same retained cursor contract as an ordinary feed.
    pub fn keyed_lane_changes_held(
        &self, pin: &CursorPin, lane: &Lane<ChangeCursor>, through: Option<u64>, limits: ChangeLimits,
        selection: &KeyedSelection, scope: &ReaderScope,
    ) -> Result<PinnedChanges> {
        self.held_changes(pin, lane.retained_after(), || self.keyed_lane_changes(lane, through, limits, selection, scope))
    }

    fn held_changes(
        &self, pin: &CursorPin, after: ChangeCursor, read: impl FnOnce() -> Result<Changes>,
    ) -> Result<PinnedChanges> {
        self.require_cursor_pin(pin)?;
        if !after.covers(pin.cursor) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "The read cursor precedes this feed's pin"));
        }
        let changes = read()?;
        let pin_lapsing = (self.retention.witnessed_time() >= pin.window.warn_at)
            .then_some(CursorPinLapsing { cursor: pin.cursor, expires: pin.window.expires });
        Ok(PinnedChanges { changes, pin_lapsing })
    }

    fn cursor_pin_cut(&self, cursor: ChangeCursor) -> Result<Option<Timestamp>> {
        let version = cursor.version().0;
        let cut_time = self.retained(version)?.time;
        if cursor.ordinal().is_some_and(|ordinal| ordinal.get() > self.history[&version].feed.len() as u64) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "The cursor names no event in its commit"));
        }
        Ok(cut_time)
    }

    fn require_cursor_pin(&self, pin: &CursorPin) -> Result<HistoryPinState> {
        self.require_live()?;
        if pin.database != DatabaseId(self.id) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "The cursor pin names another database"));
        }
        self.retention.pins.held().get(&pin.name).copied()
            .filter(|held| held.at == Some(pin.opened_at) && held.holds(self.retention.witnessed_lo))
            .ok_or_else(|| Anomaly::from_code(Kind::NotFound(NotFoundKind::CutRetired).code(), "The cursor pin has lapsed"))
    }

    /// Releases the pin when the consumer closes the feed. An enrollment that lapsed or was superseded holds nothing.
    pub fn release_cursor_pin(&mut self, pin: CursorPin, time: Timestamp) -> Result<()> {
        match self.require_cursor_pin(&pin) {
            Ok(held) => self.swap_pins(&[PinKey { name: pin.name, admit_before: held.admit_before }], Vec::new(), time),
            Err(error) if error.kind == Kind::NotFound(NotFoundKind::CutRetired) => Ok(()),
            Err(error) => Err(error),
        }
    }

    fn swap_pins(&mut self, ends: &[PinKey], takes: Vec<(String, HistoryPinState)>, time: Timestamp) -> Result<()> {
        let mut pins = self.retention.pins.clone();
        if pins.swap(ends, takes, DEFAULT_PIN_LIMITS, self.retention.witnessed_lo)? {
            let at = self.next_cut(time)?;
            self.retention.pins = pins;
            self.publish_control(at, time);
        }
        Ok(())
    }

    /// Records a named hold under the caller's stable principal identity.
    /// A repeat returns the original hold's cut, as does a renewal, which a later `admit_before` asks for.
    /// `terms` arm the submission whose answer settles the hold and name the quota account it is charged to, as the
    /// hosted register takes them. A renewal that names none keeps the ones the hold carries, and one that names another
    /// request than the hold's unsettled one, or another account, conflicts.
    pub fn pin_feed(
        &mut self, request: FeedPinRequest, principal: &[u8], terms: PinTerms, time: Timestamp,
    ) -> Result<TimedCut> {
        self.require_live()?;
        if request.database != DatabaseId(self.id) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "The hold names another database"));
        }
        let name = feed_pin_name(principal, request.client_id);
        let after = request.after.0;
        let basis_time = match self.retention.pins.held().get(&name) {
            Some(held) => held.time,
            None => {
                let state = self.retained(after).map_err(|error| {
                    if after > self.head {
                        Anomaly::from_code(Kind::NotFound(NotFoundKind::CutRetired).code(), "The hold cursor is past the applied head")
                    } else {
                        error
                    }
                })?;
                self.timed_cut(after, state).system_time
            }
        };
        check_arm(terms.settling, self.retention.witnessed_lo)?;
        let pin = HistoryPinState {
            time: basis_time, expires: request.until, at: Some(self.head + 1), after: Some(after), cursor_started: None,
            class: request.class, admit_before: request.admit_before,
            settling: terms.settling, account: terms.account,
        };
        self.swap_pins(&[], vec![(name.clone(), pin)], time)?;
        let original = self.retention.pins.held().get(&name).and_then(|held| held.at).expect("a logged hold has a position");
        Ok(self.timed_cut(original, &self.history[&original].state))
    }

    /// The settling digest of a submission's pins: its receipt key, scoped to the principal as the adapter scopes it.
    fn settling_request(principal: &Digest, retry_key: &rtdb_value::retry_identity::RetryIdentity) -> [u8; 32] {
        settling_key(rtdb_typed::submit::receipt_key(principal, retry_key).as_bytes())
    }

    /// Settles the pins armed on the submission from its receipt.
    pub(super) fn settle_pins(&mut self, principal: &Digest, retry_key: &rtdb_value::retry_identity::RetryIdentity, committed: bool) {
        let witnessed = self.retention.witnessed_lo;
        self.retention.pins.settle(&Self::settling_request(principal, retry_key), committed, witnessed);
    }

    /// A definite refusal of the submission with no receipt settles its pins and fences its key (`HistoryPinRequestRefused`).
    pub(super) fn refuse_pin_request(&mut self, principal: &Digest, retry_key: &rtdb_value::retry_identity::RetryIdentity) {
        let witnessed = self.retention.witnessed_lo;
        self.retention.pins.refuse(&Self::settling_request(principal, retry_key), witnessed);
    }

    /// Whether a fresh attempt of the submission ends its window by the fence of every pin armed on it
    /// (`PinFenceSettlement`): otherwise it could be granted after the register settled it.
    pub(super) fn within_arm_fence(
        &self, principal: &Digest, retry_key: &rtdb_value::retry_identity::RetryIdentity, before: Option<Timestamp>,
    ) -> bool {
        self.retention.pins.arm_fence(&Self::settling_request(principal, retry_key))
            .is_none_or(|armed| rtdb_history::history_pin::within_arm_fence(before, armed))
    }

    /// Whether a definite refusal fenced the submission's key and the fence still holds.
    pub(super) fn pin_request_refused(&self, principal: &Digest, retry_key: &rtdb_value::retry_identity::RetryIdentity) -> bool {
        self.retention.pins.request_refused(&Self::settling_request(principal, retry_key), self.retention.witnessed_lo)
    }

    /// Ends the key and every earlier key of the named hold. A key that no hold has yet is recorded too, so its request
    /// is refused when it arrives.
    pub fn release_feed_pin(&mut self, client_id: u64, principal: &[u8], admit_before: Timestamp, time: Timestamp) -> Result<()> {
        self.require_live()?;
        self.swap_pins(&[PinKey { name: feed_pin_name(principal, client_id), admit_before }], Vec::new(), time)
    }

    /// Raise the retained floor and synchronously discard snapshots and change groups below it.
    /// A live feed hold, keyed lane or linked child clamps the floor to its own cut.
    pub fn reclaim(&mut self, requested: Version) -> Result<TimedCut> {
        self.require_live()?;
        if requested.0 > self.head {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A history floor is raised to a batch at or below the head"));
        }
        let family = Arc::clone(&self.erasures);
        let _family = family.lock().expect("memory erase ledger");
        let raised_to = self.retention.oldest().into_iter()
            .chain(self.state.reaction_history_after().map(|after| after.0))
            .fold(requested.0, u64::min);
        self.retention.floor = self.retention.floor.max(raised_to);
        let floor = Version(self.retention.floor);
        self.named_global_history.retain(|_, history| {
            *history = history.split_off(&floor);
            !history.is_empty()
        });
        let retained = self.history.split_off(&self.retention.floor);
        for (version, entry) in std::mem::replace(&mut self.history, retained) {
            self.keyed_history.forget(version, &entry.feed, &self.row_iids);
        }
        let retained_floor = self.retention.floor;
        self.table_change_cuts.retain(|_, cuts| {
            let first = cuts.partition_point(|&version| version < retained_floor);
            cuts.drain(..first);
            !cuts.is_empty()
        });
        if let Some(member) = &self.member {
            member.forget_before(self.retention.floor);
        }
        self.answers.get_mut().expect("memory answer holds").retain(|handle, _| handle.position >= self.retention.floor);
        let floor = self.retention.floor;
        Ok(self.timed_cut(floor, &self.history[&floor].state))
    }
}
