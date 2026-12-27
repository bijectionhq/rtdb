//! Database-local retained-cut holds and collection.

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex, Weak}};

use rtdb_history::history_pin::{
    CursorPinWindow, DEFAULT_PIN_LIMITS, FeedPinRequest, FloorClamp, FloorHolder, HistoryPinState, RaisedFloor, PinAccount, PinAccountAsked, PinClass,
    PinRegister, PinSettling, PinTerms, check_window, ClosedPins,
    closed_refusal, feed_pin_name, feed_renewal, fold_pin, past_fence,
    settle_pin, settling_key,
};
use rtdb_history::restored_claims::pin_stays;
use rtdb_index::read_token::{AnswerHandle, DerivedReadToken, TokenPayload};
use rtdb_value::{
    coord::{DatabaseId, TimedCut, Version},
    error::{Anomaly, IncorrectKind, Kind, NotFoundKind, Overload},
    hash::Digest,
    lapse::{WitnessedLower, WitnessedUpper},
    timestamp::Timestamp,
    unit_digest::UnitDigest,
};

use rtdb_typed::{
    changes::{ChangeCursor, ChangeLimits, Changes, CursorPinLapsing, ExpiredFeed, FeedWindow, HeldFeed, KeyedSelection, PinnedChanges, WhyEnded, feed_hold_step::{Held, held}, feed_window, lanes::Lane},
    filter::ValidSelect,
    interest::{IndexedSelection, RegistryHistory, RegistryPin, RegistrySnapshot, Selection, indexed_change_window},
};
use rtdb_value::labels::ReaderScope;

use super::{MemoryDatabase, Result, Shared, StampRefusal, ended_rows::EndedRows, retention_step};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retention_w29_step;
use retention_w29_step::CutWalk;

/// The host selects a window and a work schedule. The database supplies both
/// the retained cuts and the physical lower bound used to interpret it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetentionPolicy {
    Keep,
    Window { micros: u64, pace: CollectionPace },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CollectionPace {
    /// Advance by at most one surviving cut, useful for incremental maintenance.
    First,
    /// Request the full eligible prefix. Native holds still clamp the request.
    Through,
}

/// Obligations for auxiliary evidence keyed by database position.
/// Sample after installation, under the same writer turn as the projection.
/// The installed floor includes holds, linked forks and reaction frontiers.
/// Restore and undo readings live in the native history of restore links.
#[derive(Clone, Copy, Debug)]
pub struct EvidenceRetention {
    floor: Version,
    head: Version,
    birth: super::BirthLine,
    inherits: bool,
    witness: Option<Timestamp>,
}

impl MemoryDatabase {
    pub(crate) fn retained_positions(&self) -> impl Iterator<Item = u64> {
        self.birth.positions(self.retention.floor, self.head)
    }

    /// Number of physical entries held by this database, including any pinned undo history.
    pub fn retained_count(&self) -> usize { self.history.len() }

    pub fn evidence_retention(&self) -> EvidenceRetention {
        EvidenceRetention {
            floor: self.retained_floor(), head: Version(self.head), birth: self.birth,
            inherits: self.inherited_restores.is_some(), witness: self.storage_witness(),
        }
    }
}

impl EvidenceRetention {
    /// The inclusive floor keeps the birth cut and the first local frame while
    /// birth is readable, and always includes the current or sealed head.
    pub fn frames_from(self) -> Version { self.floor }

    /// Every retained position except genesis has a decision or a birth
    /// basis. A positional evidence directory must have no gaps or extras.
    pub fn frame_positions(self) -> impl Iterator<Item = Version> {
        self.birth.positions(retention_w29_step::first_frame(self.floor.0), self.head.0).map(Version)
    }

    /// Keep a cumulative annotation's last update strictly before the floor,
    /// plus every update at or above it. A missing predecessor stays absent.
    pub fn sparse_from(self, predecessor: Option<Version>) -> Version {
        Version(super::family_step::evidence_baseline(self.floor.0, predecessor.map(|at| at.0)))
    }

    pub fn witness(self) -> Option<Timestamp> { self.witness }

    /// Apply to existing headers only. A receipt can predate the floor.
    pub fn keeps_receipt(self, at: Version, horizon: Option<Timestamp>) -> bool {
        let lower = self.witness.map(WitnessedLower::from_persisted_widened);
        let expired = horizon.is_some_and(|deadline| rtdb_value::lapse::lapsed(deadline, lower));
        let owed = super::family_step::receipt_evidence(self.inherits, self.birth.cut, self.head.0, at.0, expired);
        retention_w29_step::receipt_stays(self.birth.excludes(at.0), owed)
    }
}

/// Authority for time on a single writer. A clock-driven database accepts an
/// external lower bound. Only a logical fixture advances its clock by ordering.
/// Observation may see the ordered head without granting expiry authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LocalClock {
    External(WitnessedLower),
    Logical,
}

impl LocalClock {
    /// The caller supplies an already safe lower bound, never a proposed stamp.
    pub fn external(lower: Timestamp) -> Self {
        Self::External(WitnessedLower::from_persisted_widened(lower))
    }

    fn external_bound(self) -> Option<i64> {
        match self {
            Self::External(lower) => Some(lower.as_micros()),
            Self::Logical => None,
        }
    }

    pub fn witness(self, ordered: Option<Timestamp>) -> Option<WitnessedLower> {
        retention_step::clock_witness(self.external_bound(), ordered.map(|at| at.0))
            .map(|at| WitnessedLower::from_persisted_widened(Timestamp(at)))
    }

    /// A frozen database cannot advance its own logical time. Logical
    /// terminal holds follow the entire directory, including retired members.
    /// Assigned order can never move an external clock forward.
    pub fn terminal_time(self, directory_time: impl FnOnce() -> Timestamp) -> Timestamp {
        match self {
            Self::External(lower) => lower.as_timestamp(),
            Self::Logical => directory_time(),
        }
    }

    pub fn observation(self, ordered: Option<Timestamp>) -> Timestamp {
        Timestamp(retention_step::observed_time(self.external_bound(), ordered.map(|at| at.0)))
    }

    /// A sibling constrains ordering only. An external clock cannot be moved
    /// into a future window. Logical fixtures can use its start as their time.
    /// A retained receipt needs no fresh stamp, even at the end of time.
    pub fn fresh_stamp(
        self, ordered: Option<Timestamp>, family: Option<Timestamp>, opens: Option<Timestamp>,
    ) -> Result<Timestamp, StampRefusal> {
        retention_step::fresh_time(
            self.external_bound(), ordered.map(|at| at.0), family.map(|at| at.0), opens.map(|at| at.0),
        ).map(Timestamp)
    }

    /// The first available stamp. Advancing the stamp never advances the witness.
    pub fn next_stamp(self, ordered: Option<Timestamp>) -> Option<Timestamp> {
        retention_step::next_time(self.external_bound(), ordered.map(|at| at.0)).map(Timestamp)
    }
}

#[cfg(test)]
#[test]
fn observed_and_assigned_time_never_authorize_physical_expiry() {
    let before_epoch = LocalClock::external(Timestamp(-12));
    assert_eq!(before_epoch.observation(None), Timestamp(-12));
    assert_eq!(before_epoch.next_stamp(Some(Timestamp(-20))), Some(Timestamp(-12)));
    assert_eq!(before_epoch.next_stamp(Some(Timestamp(-12))), Some(Timestamp(-11)));
    assert_eq!(LocalClock::Logical.witness(None), None);
    assert_eq!(LocalClock::Logical.next_stamp(None), Some(Timestamp(0)));
    assert_eq!(LocalClock::Logical.next_stamp(Some(Timestamp(i64::MIN))), Some(Timestamp(i64::MIN + 1)));
    let physical = LocalClock::external(Timestamp(99));
    let head = Some(Timestamp(120));
    assert_eq!(physical.observation(head), Timestamp(120));
    assert_eq!(physical.next_stamp(head), Some(Timestamp(121)));
    assert!(!rtdb_value::lapse::lapsed(Timestamp(100), physical.witness(head)));
    assert!(rtdb_value::lapse::lapsed(Timestamp(100), LocalClock::Logical.witness(head)));
    assert_eq!(physical.next_stamp(Some(Timestamp(i64::MAX))), None);
    assert_eq!(physical.fresh_stamp(head, None, Some(Timestamp(122))), Err(StampRefusal::WindowPending));
    assert_eq!(physical.fresh_stamp(head, None, Some(Timestamp(121))), Ok(Timestamp(121)));
    assert_eq!(physical.fresh_stamp(None, Some(Timestamp(110)), Some(Timestamp(111))), Err(StampRefusal::WindowPending));
    assert_eq!(physical.fresh_stamp(None, Some(Timestamp(110)), Some(Timestamp(110))), Ok(Timestamp(110)));
    let assigned = physical.fresh_stamp(head, Some(Timestamp(125)), Some(Timestamp(122))).unwrap();
    assert_eq!(assigned, Timestamp(125));
    assert_eq!(physical.witness(Some(assigned)).unwrap().as_micros(), 99);
    assert_eq!(LocalClock::Logical.fresh_stamp(head, None, Some(Timestamp(122))), Ok(Timestamp(122)));
    assert_eq!(LocalClock::Logical.fresh_stamp(None, Some(Timestamp(125)), Some(Timestamp(-5))), Ok(Timestamp(-5)));
    assert_eq!(LocalClock::Logical.fresh_stamp(head, Some(Timestamp(125)), Some(Timestamp(-5))), Ok(Timestamp(121)));
    assert_eq!(LocalClock::Logical.fresh_stamp(Some(Timestamp(i64::MAX)), None, None), Err(StampRefusal::ClockExhausted));
    assert_eq!(physical.fresh_stamp(Some(Timestamp(i64::MAX)), None, None), Err(StampRefusal::ClockExhausted));
}

#[derive(Debug)]
pub enum IndexedSealedChanges {
    Page { changes: Changes, registry_frontier: RegistryPin },
    RegistryChanged { prefix: Changes, registry_frontier: RegistryPin, registry_pin: RegistryPin },
    Restored { cap: Version, at: Version, cap_time: Option<Timestamp> },
    Expired(ExpiredFeed),
}

struct EmbeddedRegistryHistory<'a> {
    database: &'a MemoryDatabase,
    scope: &'a ReaderScope,
    interest: (u64, &'a IndexedSelection),
    erased: &'a BTreeSet<UnitDigest>,
    budget: super::source::Budget,
}

impl MemoryDatabase {
    /// Origin for counting registry comparisons after an admitted cursor.
    /// The reserved parent root is a counting origin only, never a new cursor.
    pub fn comparison_base(&self, after: u64) -> u64 {
        if after == self.birth.cut { self.birth.root } else { after }
    }
}

impl RegistryHistory for EmbeddedRegistryHistory<'_> {
    fn comparison_base(&self, after: u64) -> u64 {
        self.database.comparison_base(after)
    }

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
    /// An acknowledgement changes the caller's handle only after the writer
    /// has durably published the matching retention state.
    pub fn stage_advance(&self) -> Self {
        Self {
            database: self.database,
            name: self.name.clone(),
            opened_at: self.opened_at,
            cursor: self.cursor,
            window: self.window,
        }
    }

    pub fn enrollment(&self) -> Version { Version(self.opened_at) }
    pub fn warning_at(&self) -> Timestamp { self.window.warn_at }
}

#[derive(Default)]
pub(super) struct Retention {
    pub(super) floor: u64,
    holds: Shared<BTreeMap<String, HistoryPinState>>,
    /// Which cursor pins have consumed their commit. A checkpoint and every register decision preserve this
    /// independently of the grant, since the last event can be acknowledged without advancing the head.
    done: Shared<BTreeSet<String>>,
    /// Names of the holds armed on each submission, in register order.
    armed: Shared<BTreeMap<[u8; 32], BTreeSet<String>>>,
    witnessed_lo: Option<Timestamp>,
    /// Requests a definite refusal fenced, by settling digest, until the latest expiry among the placements it freed.
    refused: Shared<BTreeMap<[u8; 32], Timestamp>>,
    /// Pins released before their acquire arrived (out-of-order `[close, acquire]`), bounded by
    /// [`rtdb_history::history_pin::MAX_CLOSED_PINS`] and pruned once their witnessed expiry lapses.
    closed: ClosedPins,
    forks: Mutex<Vec<(u64, Weak<()>)>>,
    parent_link: Option<Arc<()>>,
}

impl Retention {
    pub(super) fn has_settlements(&self) -> bool { !self.armed.is_empty() || !self.refused.is_empty() }

    pub(super) fn live_pin(&self, name: &str) -> Option<HistoryPinState> {
        self.holds.get(name).copied().filter(|pin| pin.holds(self.lapse_bound()))
    }

    pub(super) fn is_closed(&self, name: &str) -> bool {
        self.closed.holds(name, self.lapse_bound())
    }

    pub(super) fn is_request_refused(&self, request: &[u8; 32]) -> bool {
        self.refused.get(request).is_some_and(|until| !rtdb_value::lapse::lapsed(*until, self.lapse_bound()))
    }

    fn extend_refused(&mut self, request: [u8; 32], until: Timestamp) {
        let fence = self.refused.entry(request).or_insert(until);
        *fence = (*fence).max(until);
    }

    pub(super) fn at(floor: u64) -> Self {
        Self { floor, ..Self::default() }
    }

    pub(super) fn fork(&self, at: u64, child: &mut Self) {
        self.link_birth(at, child);
        // The witnessed bound never falls, so a key the parent refuses as expired stays refused in the child.
        child.witnessed_lo = self.witnessed_lo;
    }

    /// Reopen a live fork hold without replacing the child's later witness.
    pub(super) fn link_birth(&self, at: u64, child: &mut Self) {
        let linked = Arc::new(());
        self.forks.lock().expect("memory fork pins").push((at, Arc::downgrade(&linked)));
        child.parent_link = Some(linked);
    }

    pub(super) fn detach_snapshot(&self) -> Self {
        Self {
            floor: self.floor,
            holds: self.holds.clone(),
            done: self.done.clone(),
            armed: self.armed.clone(),
            witnessed_lo: self.witnessed_lo,
            refused: self.refused.clone(),
            closed: self.closed.clone(),
            forks: Mutex::default(),
            parent_link: None,
        }
    }

    /// Notes where in its commit the holder of the cursor pin `name` stands.
    fn stand(&mut self, name: &str, cursor: ChangeCursor) {
        match retention_step::cursor_stand_transition(cursor.ordinal().is_none(), self.done.contains(name)) {
            retention_step::StandTransition::NoOp => {}
            retention_step::StandTransition::MarkDone => { self.done.insert(name.to_owned()); }
            retention_step::StandTransition::ClearDone => { self.done.remove(name); }
        }
    }

    fn remove(&mut self, name: &str) {
        if self.done.contains(name) { self.done.remove(name); }
        if let Some(arming) = self.holds.remove(name).and_then(|pin| pin.settling) {
            let names = self.armed.get_mut(&arming.request).expect("an arming is indexed");
            names.remove(name);
            if names.is_empty() { self.armed.remove(&arming.request); }
        }
    }

    fn install(&mut self, name: String, pin: HistoryPinState) {
        self.remove(&name);
        if let Some(arming) = pin.settling {
            self.armed.entry(arming.request).or_default().insert(name.clone());
        }
        self.holds.insert(name, pin);
    }

    /// Expire holds before settling the still-live requests past their fence.
    fn expire(&mut self) {
        let mut expired = Vec::new();
        let mut past = BTreeSet::new();
        for (name, pin) in self.holds.iter() {
            if !pin.holds(self.lapse_bound()) {
                expired.push(name.clone());
            } else if let Some(arming) = pin.settling && past_fence(arming, self.lapse_bound()) {
                past.insert(arming.request);
            }
        }
        for name in expired { self.remove(&name); }
        let bound = self.lapse_bound();
        self.closed.prune(bound);
        // Keep the shared root when the witness moves without crossing a fence.
        if self.refused.values().any(|until| rtdb_value::lapse::lapsed(*until, bound)) {
            self.refused.retain(|_, until| !rtdb_value::lapse::lapsed(*until, bound));
        }
        for request in past { self.settle_refused(&request); }
    }

    /// Ends the pins that stand above `cap`, whose system time is `cap_time`, as the hosted register does
    /// (`end_undone_claims`): the restore is their durable end. An ended name is free, so its holder enrolls it again below
    /// its old cursor.
    pub(super) fn end_undone(&mut self, cap: u64, cap_time: Timestamp) {
        let undone: Vec<_> = self.holds.iter()
            .filter(|(_, pin)| !pin_stays(pin.after, pin.time, cap, cap_time))
            .map(|(name, _)| name.clone()).collect();
        for name in undone { self.remove(&name); }
    }

    /// Settle only this request's pins, returning the latest live placement it freed.
    fn settle_request(&mut self, request: &[u8; 32], committed: bool) -> Option<Timestamp> {
        let names = self.armed.remove(request)?;
        let bound = self.lapse_bound();
        let mut freed = None;
        for name in names {
            let pin = self.holds.get_mut(&name).expect("an indexed arming has a hold");
            if let Some(next) = settle_pin(*pin, request, committed) {
                *pin = next;
            } else {
                if pin.holds(bound) && pin.settling.is_some_and(|arming| arming.places_for(request)) {
                    freed = freed.max(Some(pin.expires));
                }
                self.holds.remove(&name);
            }
        }
        freed
    }

    fn settle_refused(&mut self, request: &[u8; 32]) {
        if let Some(until) = self.settle_request(request, false) { self.extend_refused(*request, until); }
    }

    fn arm_fence(&self, request: &[u8; 32]) -> Option<PinSettling> {
        self.armed.get(request)?.iter().filter_map(|name| self.holds[name].settling).min_by_key(|arming| arming.fence)
    }

    pub(super) fn witnessed_time(&self) -> Timestamp {
        self.witnessed_lo.unwrap_or(Timestamp::MIN)
    }

    pub(super) fn witnessed_lower(&self) -> Option<Timestamp> { self.witnessed_lo }

    pub(super) fn witness(&mut self, time: Timestamp) {
        self.witnessed_lo = Some(Timestamp(retention_step::later_time(self.witnessed_lo.map(|at| at.0), time.0)));
        self.expire();
    }

    pub(super) fn same_register(&self, next: &Self) -> bool {
        retention_step::shared_pin_maps(
            Arc::ptr_eq(&self.holds.0, &next.holds.0),
            Arc::ptr_eq(&self.done.0, &next.done.0),
            Arc::ptr_eq(&self.refused.0, &next.refused.0),
        ) && self.closed == next.closed
    }

    pub(super) fn install_witness(&mut self, time: Timestamp) {
        self.witnessed_lo = Some(time);
    }

    /// [`Self::witnessed_lower`] as the bound that ends a claim.
    fn lapse_bound(&self) -> Option<WitnessedLower> { self.witnessed_lo.map(WitnessedLower::from_persisted_widened) }

    pub(super) fn pins_before(&self, at: Timestamp) -> u64 {
        self.holds.values().filter(|pin| pin.time < at).count() as u64
    }

    pub(super) fn tells_no_more(&self, floor: u64, reaction: Option<ChangeCursor>) -> bool {
        tells_no_more(floor, &self.holds, &self.done, reaction)
    }

    pub(super) fn collection_floor(&mut self, requested: u64, reaction: Option<Version>) -> RaisedFloor<u64> {
        let forks = self.forks.get_mut().expect("memory fork pins");
        forks.retain(|(_, child)| child.strong_count() > 0);
        retained_floor(self.floor, requested, self.holds.values().filter_map(|pin| pin.after),
            forks.iter().map(|(at, _)| *at), reaction)
    }
}

/// Whether nobody still has to read the rest of the commit at `floor`. A feed hold that is no cursor pin reads from the end of
/// its commit.
fn tells_no_more(
    floor: u64, holds: &BTreeMap<String, HistoryPinState>, done: &BTreeSet<String>, reaction: Option<ChangeCursor>,
) -> bool {
    let no_cursor_inside = !holds.iter().any(|(name, pin)| pin.cursor_started.is_some() && pin.after == Some(floor) && !done.contains(name));
    let reaction_ok = retention_step::tells_no_more_reaction(
        reaction.map(|after| after.version().0),
        reaction.is_some_and(|after| after.ordinal().is_some()),
        floor,
    );
    no_cursor_inside && reaction_ok
}

/// Both collectors use the captured positions without taking a new expiry witness.
/// Only the live family contributes linked children.
fn retained_floor(
    old: u64, requested: u64, holds: impl Iterator<Item = u64>, forks: impl Iterator<Item = u64>,
    reaction: Option<Version>,
) -> RaisedFloor<u64> {
    let hold = holds.min().unwrap_or(u64::MAX);
    let fork = forks.min().unwrap_or(u64::MAX);
    let lane = reaction.map(|after| after.0);
    let floor = retention_step::retained_floor_step(old, requested, hold.min(fork), lane);
    // As in the writer, a lane or pin wins a tie with a fork. Both facts
    // come from the same observation, even if the child is dropped now.
    let clamp = (floor < requested).then(|| FloorClamp {
        at: floor,
        holder: if fork < hold.min(lane.unwrap_or(u64::MAX)) { FloorHolder::ForkBirth } else { FloorHolder::Hold },
    });
    RaisedFloor { floor, clamp }
}

enum FeedPlacement {
    Repeat(TimedCut),
    Record { time: Timestamp, expires: Timestamp },
}

impl MemoryDatabase {
    fn sealed_closed_units(&self) -> Result<BTreeSet<UnitDigest>> {
        let id = DatabaseId(self.id);
        let family = self.erasures.lock().expect("memory erase ledger");
        if family.open(id) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "The memory database is not sealed"));
        }
        Ok(family.closed_units(id))
    }

    fn resolve_sealed_through(&self, after: u64, through: u64, scope: &ReaderScope) -> std::result::Result<u64, IndexedSealedChanges> {
        if self.is_feed_expired(after) {
            return Err(IndexedSealedChanges::Expired(self.expired_feed(
                ChangeCursor::Commit(Version(after)), scope, WhyEnded::Unread { readable: self.retention.floor },
            )));
        }
        match feed_window(after, through, self.restores.iter().rev(), |link| (link.cap.0, link.marker.0)) {
            FeedWindow::Restored(&restore) => Err(self.sealed_restore_response(after, restore, scope)),
            FeedWindow::Through(through) => Ok(through),
        }
    }

    fn sealed_restore_response(&self, after: u64, restore: rtdb_history::basis::RestoreLink, scope: &ReaderScope) -> IndexedSealedChanges {
        let Some(past) = self.past_restore(after, (restore.cap.0, restore.marker.0), after == 0, None, None, scope) else {
            return IndexedSealedChanges::Expired(self.expired_feed(ChangeCursor::Commit(Version(after)), scope, WhyEnded::Erased));
        };
        let cap_time = if past.cap() == restore.cap.0 { restore.cap_time } else { self.history.get(&past.cap()).and_then(|entry| entry.state.time) };
        IndexedSealedChanges::Restored { cap: Version(past.cap()), at: Version(past.at()), cap_time }
    }

    fn trim_sealed_partial_page(
        &self, after: u64, through: TimedCut, cursor: ChangeCursor, groups: &mut Vec<rtdb_typed::changes::ChangeGroup<rtdb_typed::changes::ReceiptedChange>>,
    ) -> Result<TimedCut> {
        if cursor.ordinal().is_none() {
            return Ok(through);
        }
        let partial = through.basis.version();
        groups.retain(|group| group.at < partial);
        let complete = retention_step::sealed_complete_cut(partial.0, after)
            .ok_or_else(|| Anomaly::overloaded(Overload::ChangeFeedBytes, "A sealed change commit exceeds the page limit"))?;
        Ok(self.timed_cut(complete, self.retained(complete)?))
    }

    fn finalize_sealed_page(
        &self, erased: &BTreeSet<UnitDigest>, window: rtdb_typed::interest::IndexedChangeWindow,
        through: TimedCut, groups: Vec<rtdb_typed::changes::ChangeGroup<rtdb_typed::changes::ReceiptedChange>>,
        range_completeness: Vec<rtdb_typed::changes::RangeCompleteness>,
    ) -> Result<IndexedSealedChanges> {
        let family = self.erasures.lock().expect("memory erase ledger");
        if family.closed_units(DatabaseId(self.id)) != *erased {
            return Err(DerivedReadToken::invalid());
        }
        let (registry_frontier, changed) = window.frontier(through).ok_or_else(DerivedReadToken::invalid)?;
        let changes = Changes::Page { through, cursor: ChangeCursor::Commit(through.basis.version()), groups, range_completeness };
        Ok(match changed {
            Some(registry_pin) => IndexedSealedChanges::RegistryChanged { prefix: changes, registry_frontier, registry_pin },
            None => IndexedSealedChanges::Page { changes, registry_frontier },
        })
    }

    fn resolve_sealed_bounds(&self, after: u64, through: Option<u64>) -> Result<u64> {
        let ceiling = self.terminal_cut().map_or(self.head, |cut| cut.basis.position());
        let through = through.unwrap_or(ceiling);
        if self.birth.excludes(after) || self.birth.excludes(through) || !retention_step::sealed_bounds_valid(after, through, ceiling) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid sealed change page bound"));
        }
        Ok(through)
    }

    /// Read a complete page of an indexed window over a terminally sealed memory database.
    pub async fn sealed_indexed_changes(
        &self, after: u64, through: Option<u64>, limits: ChangeLimits, interest: (u64, &IndexedSelection),
        scope: &ReaderScope, budget: usize, expected: Option<Digest>, now: Timestamp,
    ) -> Result<IndexedSealedChanges> {
        self.require_live()?;
        if self.observe_terminal(now).is_none_or(|seal| !seal.readable()) {
            return Err(Anomaly::gone("No retained terminal image"));
        }
        let erased = self.sealed_closed_units()?;
        let through = self.resolve_sealed_bounds(after, through)?;
        let through = match self.resolve_sealed_through(after, through, scope) {
            Ok(through) => through,
            Err(early) => return Ok(early),
        };
        let mut history = EmbeddedRegistryHistory { database: self, scope, interest, erased: &erased, budget: super::source::Budget::new(budget) };
        let window = indexed_change_window(after, through, expected, &mut history).await?;
        let page = self.read_change_page(
            super::FeedOpening::Sealed(now), ChangeCursor::Commit(Version(after)), Some(window.through.basis.position()),
            limits, window.opening.rows(interest.0).map(super::FeedSelection::Derived), ValidSelect::All, scope,
        )?;
        let (through, cursor, mut groups, range_completeness) = match page {
            Changes::Page { through, cursor, groups, range_completeness } => (through, cursor, groups, range_completeness),
            Changes::Expired(ended) => return Ok(IndexedSealedChanges::Expired(ended)),
            Changes::Restored { .. } => return Err(DerivedReadToken::invalid()),
        };
        let through = self.trim_sealed_partial_page(after, through, cursor, &mut groups)?;
        self.finalize_sealed_page(&erased, window, through, groups, range_completeness)
    }

    /// Folds the caller's keeper-time lower bound. Commit timestamps cannot expire holds.
    pub fn witness_time(&mut self, witnessed_lo: Timestamp) {
        self.retention.witness(witnessed_lo);
    }

    /// The same live register that settles submissions owns feed read admission.
    pub fn live_feed_pin(&self, principal: &[u8], client_id: u64) -> Option<HistoryPinState> {
        self.retention.live_pin(&feed_pin_name(principal, client_id))
    }

    /// This database's pin register as an operator reads it (`ReadPinRegister`): each class's budget and its live members,
    /// and each asked quota account's, at its folded witness, the same value the durable fold answers with
    /// ([`PinRegister::read`]).
    pub fn pin_register(&self, asked: &[PinAccountAsked]) -> PinRegister {
        PinRegister::read(DEFAULT_PIN_LIMITS, self.retention.holds.iter(), asked, self.retention.lapse_bound())
    }

    fn try_replay_cursor_pin(
        &mut self, name: &str, cursor: ChangeCursor, started: Timestamp, account: Option<PinAccount>,
    ) -> Result<std::result::Result<CursorPin, Option<PinAccount>>> {
        let Some(live) = self.retention.live_pin(name) else { return Ok(Err(account)); };
        rtdb_history::history_pin::require_same_account(name, live, account)?;
        if let Some(grant) = rtdb_history::history_pin::CursorPinGrant::replay(&live, cursor.version(), WitnessedUpper::from_decided(started)) {
            self.cursor_pin_cut(cursor)?;
            self.retention.stand(name, cursor);
            return Ok(Ok(CursorPin {
                database: DatabaseId(self.id), name: name.to_owned(), opened_at: grant.enrollment.0, cursor, window: grant.window,
            }));
        }
        Ok(Err(live.account))
    }

    fn install_cursor_pin(
        &mut self, name: String, cursor: ChangeCursor, started: Timestamp, time: Timestamp,
        cut_time: Option<Timestamp>, account: Option<PinAccount>,
    ) -> Result<CursorPin> {
        let window = CursorPinWindow::starting(started, cut_time)?;
        let opened_at = self.next_cut(time)?;
        let held = HistoryPinState {
            time: cut_time.unwrap_or(Timestamp::MIN), expires: window.expires, at: Some(opened_at),
            after: Some(cursor.version().0), cursor_started: Some(started), class: PinClass::Read,
            settling: None, account,
        };
        let held = rtdb_history::history_pin::fold_cursor_pin(
            &name, held, self.retention.holds.iter(), DEFAULT_PIN_LIMITS, opened_at, self.retention.lapse_bound(),
        )?;
        self.retention.install(name.clone(), held);
        self.retention.stand(&name, cursor);
        self.publish_control(opened_at, time);
        Ok(CursorPin { database: DatabaseId(self.id), name, opened_at, cursor, window })
    }

    fn require_open_register(&self) -> Result<()> {
        self.publication.require_control()?;
        self.require_live()?;
        if self.is_terminal() { return Err(Anomaly::gone("A terminal image has a frozen pin register")); }
        Ok(())
    }

    /// Acquires a bounded pin in the read class of the same register as ordinary feed holds (R45, R62), charged to
    /// `account` when the holder names one: a reader composes its enrollments inside the read class as a quota account,
    /// refused by its own quota before the class (`Budget.quotas_compose`).
    pub fn enroll_cursor(
        &mut self, cursor: ChangeCursor, client_id: u64, principal: &[u8], time: Timestamp, account: Option<PinAccount>,
    ) -> Result<CursorPin> {
        self.require_open_register()?;
        if rtdb_effects::buggify!("typed_memory.retention.eager_expire_pins", 150_000) {
            self.retention.expire();
        }
        let name = format!("cursor:{}", feed_pin_name(principal, client_id));
        if self.retention.is_closed(&name) {
            return Err(closed_refusal(&name));
        }
        let started = time.max(self.retention.witnessed_time());
        let account = match self.try_replay_cursor_pin(&name, cursor, started, account)? {
            Ok(pin) => return Ok(pin),
            Err(account) => account,
        };
        let cut_time = self.cursor_pin_cut(cursor)?;
        if rtdb_effects::buggify!("typed_memory.retention.recheck_cursor_cut", 150_000) {
            let recheck = self.cursor_pin_cut(cursor)?;
            debug_assert_eq!(cut_time, recheck);
        }
        self.install_cursor_pin(name, cursor, started, time, cut_time, account)
    }

    /// Move the retained floor forward only when the consumer acknowledges progress.
    pub fn advance_cursor_pin(&mut self, pin: &mut CursorPin, cursor: ChangeCursor, time: Timestamp) -> Result<()> {
        self.require_open_register()?;
        let held = self.require_cursor_pin(pin)?;
        if !cursor.covers(pin.cursor) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A cursor acknowledgement must cover the enrolled cursor"));
        }
        if held.covers_acknowledgement(cursor.version()) {
            // A sibling handle can already have moved past a retired commit.
            // Within the retained commit still validate a new event ordinal.
            if held.after == Some(cursor.version().0) && cursor != pin.cursor {
                self.cursor_pin_cut(cursor)?;
                self.retention.stand(&pin.name, cursor);
                pin.cursor = cursor;
            }
            return Ok(());
        }
        let cut_time = self.cursor_pin_cut(cursor)?.unwrap_or(Timestamp::MIN);
        let next = HistoryPinState { time: cut_time, after: Some(cursor.version().0), ..held };
        let at = self.next_cut(time)?;
        let next = rtdb_history::history_pin::fold_cursor_pin(
            &pin.name, next, self.retention.holds.iter(), DEFAULT_PIN_LIMITS, at, self.retention.lapse_bound(),
        )?;
        self.retention.holds.insert(pin.name.clone(), next);
        self.retention.stand(&pin.name, cursor);
        pin.cursor = cursor;
        self.publish_control(at, time);
        Ok(())
    }

    pub fn changes_held(
        &self, pin: &CursorPin, after: ChangeCursor, through: Option<u64>, limits: ChangeLimits,
        selection: &Selection, scope: &ReaderScope,
    ) -> Result<HeldFeed> {
        self.held_changes(pin, after, || self.changes(after, through, limits, selection, scope))
    }

    /// Reads a keyed lane under the same retained cursor contract as an ordinary feed.
    pub fn keyed_lane_changes_held(
        &self, pin: &CursorPin, lane: &Lane<ChangeCursor>, through: Option<u64>, limits: ChangeLimits,
        selection: &KeyedSelection, scope: &ReaderScope,
    ) -> Result<HeldFeed> {
        self.held_changes(pin, lane.retained_after(), || self.keyed_lane_changes(lane, through, limits, selection, scope))
    }

    fn held_changes(
        &self, pin: &CursorPin, after: ChangeCursor, read: impl FnOnce() -> Result<Changes>,
    ) -> Result<HeldFeed> {
        self.require_ordinary_history()?;
        self.require_pinned_database(pin)?;
        let standing = self.retention.live_pin(&pin.name);
        let same = standing.is_some_and(|standing| standing.at == Some(pin.opened_at));
        match held(after.version().0, self.retention.floor, standing.and_then(|standing| standing.after), same) {
            Held::Live if after.covers(pin.cursor) => {}
            Held::Live => return Ok(HeldFeed::Before { floor: pin.cursor.version() }),
            Held::Before { floor } => return Ok(HeldFeed::Before { floor: Version(floor) }),
            Held::Lapsed => return Ok(HeldFeed::Lapsed),
        }
        let changes = read()?;
        let pin_lapsing = (self.retention.witnessed_time() >= pin.window.warn_at)
            .then_some(CursorPinLapsing { cursor: pin.cursor, expires: pin.window.expires });
        Ok(HeldFeed::Read(PinnedChanges { changes, pin_lapsing }))
    }

    fn cursor_pin_cut(&self, cursor: ChangeCursor) -> Result<Option<Timestamp>> {
        let version = cursor.version().0;
        let cut_time = self.retained(version)?.time;
        if self.is_told_no_more(cursor) {
            return Err(Anomaly::from_code(Kind::NotFound(NotFoundKind::CutRetired).code(), "The commit of the cursor is told no more"));
        }
        if !retention_step::cursor_pin_ordinal_valid(cursor.ordinal().map(std::num::NonZeroU64::get), self.history[&version].feed.len()) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "The cursor names no event in its commit"));
        }
        Ok(cut_time)
    }

    fn require_pinned_database(&self, pin: &CursorPin) -> Result<()> {
        self.require_live()?;
        if pin.database != DatabaseId(self.id) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "The cursor pin names another database"));
        }
        Ok(())
    }

    fn require_cursor_pin(&self, pin: &CursorPin) -> Result<HistoryPinState> {
        self.require_pinned_database(pin)?;
        self.retention.holds.get(&pin.name).copied()
            .filter(|held| held.at == Some(pin.opened_at) && held.holds(self.retention.lapse_bound()))
            .ok_or_else(|| Anomaly::from_code(Kind::NotFound(NotFoundKind::CutRetired).code(), "The cursor pin has lapsed"))
    }

    /// Releases the live pin if the consumer closes the feed before expiry.
    pub fn release_cursor_pin(&mut self, pin: CursorPin, time: Timestamp) -> Result<()> {
        self.require_open_register()?;
        self.require_cursor_pin(&pin)?;
        let at = self.next_cut(time)?;
        self.retention.remove(&pin.name);
        self.publish_control(at, time);
        Ok(())
    }

    fn check_pin_feed_request(&mut self, request: &FeedPinRequest, name: &str, terms: PinTerms) -> Result<()> {
        if request.database != DatabaseId(self.id) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "The hold names another database"));
        }
        let lo = self.retention.lapse_bound();
        if let Some(rejection) = self.retention.closed.rejection(
            name, request.until, terms.settling, lo, |key| self.retention.refused.get(key).copied(),
        )? {
            if let Some(record) = rejection.record {
                let retention = &mut self.retention;
                let refused = &mut retention.refused;
                if !record.apply(&mut retention.closed, lo, move |key| refused.get_mut(key)) {
                    return Err(super::snapshot::invalid());
                }
            }
            return Err(rejection.answer);
        }
        Ok(())
    }

    fn resolve_pin_feed_basis(
        &self, name: &str, held: Option<HistoryPinState>, request: &FeedPinRequest, terms: PinTerms,
    ) -> Result<FeedPlacement> {
        let after = request.after.0;
        match held {
            Some(held) => {
                let Some(expires) = feed_renewal(name, held, after, request.until, request.class, terms, self.retention.lapse_bound())? else {
                    let at = held.at.expect("a logged hold has a position");
                    return Ok(FeedPlacement::Repeat(self.timed_cut(at, &self.history[&at].state)));
                };
                Ok(FeedPlacement::Record { time: held.time, expires })
            }
            None => {
                let state = self.retained(after).map_err(|error| {
                    if after > self.head {
                        Anomaly::from_code(Kind::NotFound(NotFoundKind::CutRetired).code(), "The hold cursor is past the applied head")
                    } else {
                        error
                    }
                })?;
                let time = state.time.ok_or_else(|| Anomaly::from_code(
                    Kind::NotFound(NotFoundKind::CutRetired).code(), "A feed hold needs a recorded batch time",
                ))?;
                Ok(FeedPlacement::Record { time, expires: request.until })
            }
        }
    }

    /// Records a named hold under the caller's stable principal identity.
    /// A repeat returns the original hold's cut, including when it extends the expiry.
    /// `terms` arm the submission whose answer settles the hold and name the quota account it is charged to, as the
    /// hosted register takes them. A renewal keeps the account and the first outstanding arming.
    pub fn pin_feed(
        &mut self, request: FeedPinRequest, principal: &[u8], terms: PinTerms, time: Timestamp,
    ) -> Result<TimedCut> {
        self.require_open_register()?;
        let name = feed_pin_name(principal, request.client_id);
        self.check_pin_feed_request(&request, &name, terms)?;
        let held = self.live_feed_pin(principal, request.client_id);
        rtdb_history::history_pin::require_feed_owner(&name, held, terms)?;
        let (basis_time, expires) = match self.resolve_pin_feed_basis(&name, held, &request, terms)? {
            FeedPlacement::Record { time, expires } => (time, expires),
            FeedPlacement::Repeat(existing) => return Ok(existing),
        };
        let at = self.next_cut(time)?;
        let pin = HistoryPinState {
            time: basis_time, expires, at: Some(at), after: Some(request.after.0), cursor_started: None,
            class: request.class, settling: terms.settling, account: terms.account,
        };
        check_window(pin, self.retention.lapse_bound())?;
        let pin = fold_pin(&name, pin, self.retention.holds.iter(), DEFAULT_PIN_LIMITS, self.retention.lapse_bound())?;
        self.retention.install(name, pin);
        self.publish_control(at, time);
        let original = pin.at.expect("a logged hold has a position");
        Ok(self.timed_cut(original, &self.history[&original].state))
    }

    /// The settling digest of a submission's pins: its receipt key, scoped to the principal as the adapter scopes it.
    fn settling_request(principal: &Digest, retry_key: &rtdb_value::retry_identity::RetryIdentity) -> [u8; 32] {
        settling_key(rtdb_typed::submit::receipt_key(principal, retry_key).as_bytes())
    }

    /// Called only when a detached ordering attempt returned no decided submission.
    /// If it settled armed pins in place, the owner journals this record before installing that settlement.
    pub(crate) fn journal_refused_pins(
        &self, proposal: &Self, principal: &Digest, retry_key: &rtdb_value::retry_identity::RetryIdentity,
    ) -> Result<Option<Vec<u8>>> {
        if self.retention.armed.is_empty() { return Ok(None); }
        let request = Self::settling_request(principal, retry_key);
        match retention_step::refused_pin_record(
            self.retention.armed.contains_key(&request), proposal.retention.armed.contains_key(&request),
            self.id == proposal.id, self.head, proposal.head, self.state.ancestry == proposal.state.ancestry,
        ) {
            retention_step::RefusedPins::Unchanged => Ok(None),
            retention_step::RefusedPins::Invalid => Err(super::snapshot::invalid()),
            // A different in-place edit may share the same head and ancestry.
            retention_step::RefusedPins::Capture => proposal.journal_register(self.register_basis()?),
        }
    }

    /// Settles the pins armed on the submission from its receipt (`rtdb_history::history_pin::settle_pin`).
    pub(super) fn settle_pins(&mut self, principal: &Digest, retry_key: &rtdb_value::retry_identity::RetryIdentity, committed: bool) {
        self.retention.settle_request(&Self::settling_request(principal, retry_key), committed);
    }

    /// A definite refusal of the submission with no receipt: its pins settle as its refusal settles them, and the key is
    /// fenced until the latest expiry among the live placements this frees (`HistoryPinRequestRefused`).
    pub(super) fn refuse_pin_request(&mut self, principal: &Digest, retry_key: &rtdb_value::retry_identity::RetryIdentity) {
        self.retention.settle_refused(&Self::settling_request(principal, retry_key));
    }

    /// Whether a fresh attempt of the submission ends its window by the fence of every pin armed on it
    /// (`PinFenceSettlement`): otherwise it could be granted after the register settled it.
    pub(super) fn within_arm_fence(
        &self, principal: &Digest, retry_key: &rtdb_value::retry_identity::RetryIdentity, before: Option<Timestamp>,
    ) -> bool {
        self.retention.arm_fence(&Self::settling_request(principal, retry_key))
            .is_none_or(|armed| rtdb_history::history_pin::within_arm_fence(before, armed))
    }

    /// Whether a definite refusal fenced the submission's key and the fence still holds.
    pub(super) fn pin_request_refused(&self, principal: &Digest, retry_key: &rtdb_value::retry_identity::RetryIdentity) -> bool {
        self.retention.is_request_refused(&Self::settling_request(principal, retry_key))
    }

    /// Releases the named hold. Releasing an absent hold records a bounded closed tombstone so a late
    /// out-of-order acquire for that token is refused and never held (`[close, acquire]`).
    pub fn release_feed_pin(&mut self, client_id: u64, principal: &[u8], time: Timestamp) -> Result<()> {
        self.require_open_register()?;
        let name = feed_pin_name(principal, client_id);
        let action = retention_step::release_pin_action(
            self.retention.live_pin(&name).is_some(),
            self.retention.is_closed(&name),
        );
        if action == retention_step::ReleasePinAction::NoOp { return Ok(()); }
        let at = self.next_cut(time)?;
        self.retention.remove(&name);
        if action == retention_step::ReleasePinAction::CloseTombstone {
            self.retention.closed.close(&name, self.retention.lapse_bound());
        }
        self.publish_control(at, time);
        Ok(())
    }

    /// Compute the request before applying holds. The first unclocked or fresh
    /// cut closes the prefix. A rewind can leave physically retained cuts that
    /// no longer belong to the surviving history. Never pick one as a basis.
    pub fn retention_target(&self, policy: RetentionPolicy) -> Version {
        let floor = self.retained_floor();
        let RetentionPolicy::Window { micros, pace } = policy else { return floor };
        let Some(lower) = self.storage_witness() else { return floor };
        let Some(start) = retention_w29_step::above_floor(floor.0) else { return floor };
        let passed = |stamp: Timestamp| retention_step::window_elapsed(stamp.0, lower.0, micros);
        let mut target = floor;
        for (&at, entry) in self.history.range(start..) {
            match retention_w29_step::walk_cut(self.undone_by(at).is_some(), entry.state.time.map(passed)) {
                CutWalk::Skips => continue,
                CutWalk::Stops => break,
                CutWalk::Takes => target = Version(at),
            }
            if pace == CollectionPace::First { break; }
        }
        target
    }

    /// Raise the retained floor and synchronously discard snapshots and change groups below it.
    /// A live feed hold, a keyed lane with a pending wake or a linked child clamps the floor to its own cut.
    ///
    /// The commit at the floor is still told to a cursor inside it, unless it erased rows: then its changes go too, such a
    /// cursor has expired, and the keys of the rows go with them. A cursor pin or a reaction lane that stands inside the
    /// commit keeps them until it moves on or ends. So after an erase the caller needs no further commit, only this call and the
    /// checkpoint that [`Self::erase_status`] asks for.
    pub fn reclaim(&mut self, requested: Version) -> Result<RaisedFloor<TimedCut>> {
        self.require_collection(requested)?;
        let decision = self.retention.collection_floor(requested.0, self.state.reaction_history_after());
        Ok(self.apply_collection(decision))
    }

    pub(super) fn require_collection(&mut self, requested: Version) -> Result<()> {
        self.require_live()?;
        if retention_w29_step::raises_frozen_floor(self.is_terminal(), requested.0, self.retention.floor) {
            return Err(Anomaly::gone("A terminal image has a frozen floor"));
        }
        if rtdb_effects::buggify!("typed_memory.retention.eager_receipt_reclaim", 150_000) {
            let _ = self.reclaim_expired_receipts();
        }
        if self.birth.excludes(requested.0) || !retention_step::reclaim_requested_valid(requested.0, self.head) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A history floor is raised to a batch at or below the head"));
        }
        Ok(())
    }

    pub(super) fn apply_collection(&mut self, decision: RaisedFloor<u64>) -> RaisedFloor<TimedCut> {
        let RaisedFloor { floor: next_floor, clamp } = decision;
        let family = Arc::clone(&self.erasures);
        let mut family = family.lock().expect("memory erase ledger");
        let mut ended = EndedRows::default();
        if next_floor != self.retention.floor { self.raise_floor(next_floor, &mut ended); }
        self.drop_erased_keys(&mut family, ended);
        RaisedFloor { floor: self.timed_cut(next_floor, &self.history[&next_floor].state), clamp }
    }

    /// Discards the cuts below `next_floor` and notes in `ended` the rows that they erased or deleted.
    fn raise_floor(&mut self, next_floor: u64, ended: &mut EndedRows) {
        self.retention.floor = next_floor;
        let floor = Version(next_floor);
        self.named_global_history.retain(|_, history| {
            *history = history.split_off(&floor);
            !history.is_empty()
        });
        let expired: Vec<_> = self.history.range(..next_floor).map(|(&at, _)| at).collect();
        for version in expired {
            let entry = self.history.remove(&version).expect("a collected cut exists");
            ended.note(&entry);
            self.keyed_history.forget(version, &entry.feed, &self.row_iids);
        }
        if let Some(member) = &self.member {
            member.forget_before(next_floor);
        }
        let answers = self.answers.get_mut().expect("memory answer holds");
        // Check before mutable dereference so a frozen checkpoint keeps sharing an unchanged map.
        if answers.first_key_value().is_some_and(|(handle, _)| handle.position < next_floor) {
            // AnswerHandle orders by position, then digest. Keep every digest at the floor.
            let first = AnswerHandle { position: next_floor, digest: [0; 32] };
            **answers = answers.split_off(&first);
        }
    }
}

/// The armed index is derived from the holds. Fork leases belong to the live family.
#[derive(Clone)]
pub(super) struct FrozenPins {
    floor: u64,
    holds: Shared<BTreeMap<String, HistoryPinState>>,
    done: Shared<BTreeSet<String>>,
    witnessed_lo: Option<Timestamp>,
    refused: Shared<BTreeMap<Digest, Timestamp>>,
    closed: ClosedPins,
}

impl Retention {
    /// Only the pin register belongs to a journal decision. Family leases stay with the live writer.
    pub(super) fn replace_register(&mut self, next: Self) {
        self.holds = next.holds;
        self.done = next.done;
        self.armed = next.armed;
        self.refused = next.refused;
        self.closed = next.closed;
    }

    pub(super) fn freeze(&self) -> FrozenPins {
        FrozenPins {
            floor: self.floor, holds: self.holds.clone(), done: self.done.clone(), witnessed_lo: self.witnessed_lo,
            refused: self.refused.clone(), closed: self.closed.clone(),
        }
    }

    pub(super) fn decode_snapshot(input: &mut &[u8], birth: super::BirthLine, floor: u64, head: u64) -> Result<Self> {
        let (holds, witnessed_lo, refused, closed, done): (BTreeMap<String, HistoryPinState>, _, _, _, BTreeSet<String>) =
            snapshot_read!(input);
        if done.iter().any(|name| holds.get(name).is_none_or(|pin| pin.cursor_started.is_none())) {
            return Err(super::snapshot::invalid());
        }
        let mut pins = Self {
            floor, witnessed_lo, refused: Shared(Arc::new(refused)),
            closed: ClosedPins::restore(closed).ok_or_else(super::snapshot::invalid)?,
            ..Self::default()
        };
        for (name, pin) in holds {
            if !restores_pin(&pin, birth, floor, head) { return Err(super::snapshot::invalid()); }
            pins.install(name, pin);
        }
        pins.done = Shared(Arc::new(done));
        Ok(pins)
    }
}

fn restores_pin(pin: &HistoryPinState, birth: super::BirthLine, floor: u64, head: u64) -> bool {
    retention_w29_step::pin_restores(
        pin.after.is_some_and(|at| birth.excludes(at)), pin.at.is_some_and(|at| birth.excludes(at)),
        retention_step::snapshot_pin_in_bounds(pin.after, pin.at, floor, head),
    )
}

impl FrozenPins {
    pub(super) fn floor(&self, head: u64, state: &super::State) -> u64 {
        retained_floor(self.floor, head, self.holds.values().filter_map(|pin| pin.after),
            std::iter::empty(), state.reaction_history_after()).floor
    }

    pub(super) fn tells_no_more(&self, floor: u64, state: &super::State) -> bool {
        tells_no_more(floor, &self.holds, &self.done, state.reaction_frontier())
    }

    pub(super) fn witnessed_lower(&self) -> Option<Timestamp> { self.witnessed_lo }

    pub(super) fn encode(&self, out: &mut impl std::io::Write) -> Result<()> {
        let closed: BTreeMap<_, _> = self.closed.entries().collect();
        snapshot_write!(out, (&*self.holds, self.witnessed_lo, &*self.refused, closed, &*self.done));
        Ok(())
    }
}

#[cfg(test)]
mod retention_tests {
    use super::{FloorClamp, FloorHolder, RaisedFloor, Version, retained_floor};

    #[test]
    fn collection_reports_the_earliest_blocker_without_reopening_retired_cuts() {
        let collect = |requested, child: Option<u64>| {
            retained_floor(40, requested, [46, 47].into_iter(), child.into_iter(), Some(Version(45)))
        };
        let held = |at, holder| RaisedFloor { floor: at, clamp: Some(FloorClamp { at, holder }) };
        assert_eq!(collect(47, Some(43)), held(43, FloorHolder::ForkBirth));
        assert_eq!(collect(47, None), held(45, FloorHolder::Hold));
        assert_eq!(collect(47, Some(45)), held(45, FloorHolder::Hold));
        assert_eq!(collect(42, Some(42)), RaisedFloor { floor: 42, clamp: None });
        assert_eq!(collect(39, None), RaisedFloor { floor: 40, clamp: None });
        assert_eq!(retained_floor(40, 47, [42].into_iter(), [42].into_iter(), None), held(42, FloorHolder::Hold));
        assert_eq!(retained_floor(40, 47, std::iter::empty(), std::iter::empty(), None),
            RaisedFloor { floor: 47, clamp: None });
    }
}
