//! Passive decisions over pin identity, lifetime, settlement and cursor order.

#![allow(unexpected_cfgs)]

use super::{history_pin_follow_step, history_pin_order_step, history_pin_w29_step};
use crate::pin_charge;
use rtdb_storage_encoding::coord::Version;
use rtdb_value::{error::LimitKind, timestamp::Timestamp};
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The register class a pin is counted in (R45). The holder declares it on the request and the register records it with
/// the pin, so a renewal, acknowledgement or replay counts the key in the class that admitted it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum PinClass {
    /// A hold owned by a live reader: a read's history hold, renewed while an owner lives, and every cursor enrollment.
    /// The whole class is the read headroom: no durable holder can take one of its slots.
    Read,
    /// A hold that outlives its requester's process until its own expiry: a version pin or a workflow-retained hold.
    Durable,
    /// A hold the database's host takes for its own machinery (a deployment, a fork reservation, a copy), outliving its requester's process until its own expiry. Its class is the host's reserve: no
    /// application pin occupies it, and no system hold takes an application pin's slot.
    System,
}

#[cfg(verus_keep_ghost)]
verus! {

impl PinClass {
    /// The number that the wire and every record give the class.
    pub open spec fn numbered(self) -> i32 {
        match self { PinClass::Read => 1, PinClass::Durable => 2, PinClass::System => 3 }
    }

    /// The limit that a full class refuses with.
    pub open spec fn limited(self) -> LimitKind {
        match self {
            PinClass::Read => LimitKind::PinRead,
            PinClass::Durable => LimitKind::PinDurable,
            PinClass::System => LimitKind::PinSystem,
        }
    }
}

impl SettlesOn {
    /// The number that the wire and every record give the receipt.
    pub open spec fn numbered(self) -> i32 {
        match self { SettlesOn::Refusal => 1, SettlesOn::Commit => 2 }
    }
}

impl HistoryPinState {
    /// Its holder armed it on the request with this digest.
    pub open spec fn armed_on(self, request: Seq<u8>) -> bool {
        self.settling matches Some(arm) && arm.request@ == request
    }
}

/// A record that renews a feed hold, or releases it, comes from the request that the hold is armed on. A release needs a hold.
pub open spec fn owned(held: Option<HistoryPinState>, asked: Option<PinSettling>) -> bool {
    asked matches Some(asked) ==> match held {
        None => asked.on is Refusal,
        Some(held) => held.settling is None || held.settling == Some(asked),
    }
}

/// Both name one hold: the same cut in the same class, and neither is an enrollment of a cursor.
pub open spec fn one_hold(held: HistoryPinState, pin: HistoryPinState) -> bool {
    &&& held.time == pin.time
    &&& held.after == pin.after
    &&& held.class == pin.class
    &&& held.cursor_started is None
    &&& pin.cursor_started is None
}

/// The cursor of `pin` did not go back behind that of `held`. So the history that the new hold needs starts no earlier, and a floor
/// that the old hold let rise is no loss to it.
pub open spec fn goes_on(held: HistoryPinState, pin: HistoryPinState) -> bool {
    &&& held.after matches Some(from) && pin.after matches Some(to) && from <= to
    &&& held.time.0 <= pin.time.0
}

/// The request that places the new pin releases the held one as it commits. Whichever answer it gets, one of the two is left.
pub open spec fn handed_over(held: Option<PinSettling>, asking: Option<PinSettling>) -> bool {
    &&& asking matches Some(ask) && ask.on is Refusal
    &&& held matches Some(arm) && arm.on is Commit && arm.request@ == asking->Some_0.request@
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PinClass {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.limited()))]
    pub const fn limit(self) -> LimitKind {
        match self {
            Self::Read => LimitKind::PinRead,
            Self::Durable => LimitKind::PinDurable,
            Self::System => LimitKind::PinSystem,
        }
    }

    /// The class that refuses with `limit`, and none for a limit of anything else.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(class) => class.limited() == limit,
        None => forall|class: Self| #[trigger] class.limited() != limit,
    }))]
    pub const fn from_limit(limit: LimitKind) -> Option<Self> {
        match limit {
            LimitKind::PinRead => Some(Self::Read),
            LimitKind::PinDurable => Some(Self::Durable),
            LimitKind::PinSystem => Some(Self::System),
            _ => None,
        }
    }

    /// The class's wire and storage number. Zero is no class and is refused.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.numbered(), out != 0))]
    pub const fn number(self) -> i32 {
        match self {
            Self::Read => 1,
            Self::Durable => 2,
            Self::System => 3,
        }
    }

    /// The class with this number, and none for a number that no class has.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(class) => class.numbered() == number,
        None => forall|class: Self| #[trigger] class.numbered() != number,
    }))]
    pub(super) const fn of_number(number: i32) -> Option<Self> {
        match number {
            1 => Some(Self::Read),
            2 => Some(Self::Durable),
            3 => Some(Self::System),
            _ => None,
        }
    }
}

/// The slots of each class of one database's pin register.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PinLimits {
    pub read: usize,
    pub durable: usize,
    pub system: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

impl PinLimits {
    pub open spec fn granted(self, class: PinClass) -> usize {
        match class {
            PinClass::Read => self.read,
            PinClass::Durable => self.durable,
            PinClass::System => self.system,
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PinLimits {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.granted(class)))]
    pub const fn of(self, class: PinClass) -> usize {
        match class {
            PinClass::Read => self.read,
            PinClass::Durable => self.durable,
            PinClass::System => self.system,
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// A pin at `one` keeps history at least as old as one at `other`.
pub open spec fn holds_no_less(one: (u64, Timestamp), other: (u64, Timestamp)) -> bool {
    one.0 < other.0 || (one.0 == other.0 && one.1.0 <= other.1.0)
}

}

/// Which of the pins keeps the oldest history: the lowest version, and at one version the earliest time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> places@.len() == 0,
    out matches Some(first) ==> first < places@.len()
        && forall|i: int| 0 <= i < places@.len() ==> holds_no_less(places@[first as int], #[trigger] places@[i]),
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn first_to_hold(places: &[(u64, Timestamp)]) -> Option<usize> {
    if places.is_empty() { return None; }
    let mut first = 0;
    let mut next = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            first < next <= places@.len(),
            forall|i: int| 0 <= i < next ==> holds_no_less(places@[first as int], #[trigger] places@[i]),
        decreases places@.len() - next,
    ))]
    while next < places.len() {
        let (held, one) = (places[first], places[next]);
        if one.0 < held.0 || (one.0 == held.0 && one.1.0 < held.1.0) { first = next; }
        next += 1;
    }
    Some(first)
}

/// A folded pin: it holds history from `time` while the folded keeper-witnessed lower bound is below `expires`.
/// `at` is the position of the record that first set it, which a repeat of the same pin answers with, and `after` the
/// feed cursor a feed hold was taken from, which a repeat must name exactly.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Serialize, Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct HistoryPinState {
    pub time: Timestamp,
    pub expires: Timestamp,
    pub at: Option<u64>,
    pub after: Option<u64>,
    pub cursor_started: Option<Timestamp>,
    pub class: PinClass,
    /// The request whose receipt settles the pin, when its holder armed one ([`settle_pin`]).
    pub settling: Option<PinSettling>,
    /// The quota account the pin is charged to, when its holder names one ([`PinAccount`]).
    pub account: Option<PinAccount>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HistoryPinState {
    /// After generation and liveness admission, only crossing a commit can
    /// move the register. Event progress belongs to the consumer's handle.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.after matches Some(current) && requested.0 <= current)))]
    pub fn covers_acknowledgement(&self, requested: Version) -> bool {
        match self.after { Some(current) => requested.0 <= current, None => false }
    }
}

/// Which receipt of its settling request frees a pin. A placement taken for the append that records it frees when that
/// append is refused; a recorded pin a later append releases frees when that append applies.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash, Serialize, Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum SettlesOn {
    Refusal,
    Commit,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SettlesOn {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.numbered(), out != 0))]
    pub const fn number(self) -> i32 {
        match self {
            Self::Refusal => 1,
            Self::Commit => 2,
        }
    }

    /// The receipt with this number, and none for a number that no receipt has.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(on) => on.numbered() == number,
        None => forall|on: Self| #[trigger] on.numbered() != number,
    }))]
    pub(super) const fn of_number(number: i32) -> Option<Self> {
        match number {
            1 => Some(Self::Refusal),
            2 => Some(Self::Commit),
            _ => None,
        }
    }
}

/// The request a pin is settled by: the digest of its transaction key ([`super::settling_key`]), the receipt that frees the
/// pin, and the fence by which that request is ordered or never. The register settles the pin from that receipt itself,
/// so a holder's lost release (a failed call, a dropped cleanup, a process exit) never leaves the pin to lapse
/// (RTDB.Core.PinSettlement `refuse_frees`, `freed_placement_never_recorded`). A request that is never answered at all
/// settles by its fence:
/// once the folded keeper-witnessed lower bound reaches it, no grant can order the request (`TimeWindowFilledAtGrant`,
/// with the writer refusing an armed request whose window outlasts the fence), so the register settles it as a definite
/// refusal ([`super::past_fence`], `spec/history.allium` `PinFenceSettlement`). An armed pin is a waiting record, never a lapse.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash, Serialize, Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct PinSettling {
    pub request: [u8; 32],
    pub on: SettlesOn,
    /// The instant by which the request is ordered or never: its window's `before` is at or below it.
    pub fence: Timestamp,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PinSettling {
    /// Whether this arming frees its pin on the refusal of `request`: a placement that request would record.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.request@ == request@ && self.on is Refusal)))]
    pub fn places_for(self, request: &[u8; 32]) -> bool {
        self.names(request) && matches!(self.on, SettlesOn::Refusal)
    }

    /// Whether this arming names `request`, on either receipt.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.request@ == request@)))]
    pub fn names(self, request: &[u8; 32]) -> bool {
        let same = self.request == *request;
        #[cfg(verus_keep_ghost)]
        proof! { assert(same == (self.request@ =~= request@)); }
        same
    }
}

/// Whether two armings are one: the same request, the same answer and the same fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left == right)))]
fn same_arming(left: PinSettling, right: PinSettling) -> bool {
    let named = left.names(&right.request);
    #[cfg(verus_keep_ghost)]
    proof! { if named { assert(left.request =~= right.request); } }
    named && left.on.number() == right.on.number() && left.fence.0 == right.fence.0
}

/// Whether a fresh attempt of a request may be ordered against the fence of an arming on it: its window must end at or
/// before the fence, so its grant is bounded by it (`require_within_arm_fence`). A request with no `before` is unbounded
/// and refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (before matches Some(end) && end.0 <= settling.fence.0)))]
pub fn within_arm_fence(before: Option<Timestamp>, settling: PinSettling) -> bool {
    match before { Some(before) => before.0 <= settling.fence.0, None => false }
}

/// The quota account a pin is charged to: its holder's account and the
/// quota installed for it. The register refuses a new pin that would take the account past its quota, naming the
/// account, before it judges the class ([`take_slot`]). Quotas that together fit the class leave it room for every pin within
/// its quota (RTDB.Core.PinCharge `installed_admits_within_quota`). The account's charge is a
/// projection of the live pins (RTDB.Core.PinCharge `scan_counts`): no separate counter, and nothing that can drift from the
/// register.
/// A pin armed to be released by the very request the new pin is armed on is not charged against it: a replacement
/// within one request takes the account's slot over rather than a second one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash, Serialize, Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct PinAccount {
    pub id: [u8; 32],
    pub quota: u32,
}

/// What a pin becomes when the receipt of `request` is folded, `committed` when the request applied its effects
/// (RTDB.Core.PinSettlement `settlePin`):
/// `None` frees it; otherwise the pin, disarmed once its own request settled. A pin settled by another request, or by
/// none, is unchanged. A refusal-armed pin whose request applied is recorded: it holds until a later settlement or its
/// expiry. A commit-armed pin whose request was refused keeps holding, disarmed.
/// In either case the surviving pin still occupies its account's slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    // Another request's receipt changes nothing.
    !pin.armed_on(request@) ==> out == Some(pin),
    // Its own frees it on exactly one of the two answers.
    pin.armed_on(request@) ==> (out is None <==> (pin.settling->Some_0.on is Commit) == committed),
    // A pin that stays is disarmed, and nothing else of it changes: its end, its cut and its account's slot stand.
    pin.armed_on(request@) && out is Some ==> out == Some(HistoryPinState { settling: None, ..pin }),
))]
pub fn settle_pin(pin: HistoryPinState, request: &[u8; 32], committed: bool) -> Option<HistoryPinState> {
    let Some(settling) = pin.settling else { return Some(pin) };
    let own = settling.request == *request;
    #[cfg(verus_keep_ghost)]
    proof! { assert(own == (settling.request@ =~= request@)); }
    if !own { return Some(pin); }
    match (settling.on, committed) {
        (SettlesOn::Refusal, false) | (SettlesOn::Commit, true) => None,
        (SettlesOn::Refusal, true) | (SettlesOn::Commit, false) => Some(HistoryPinState { settling: None, ..pin }),
    }
}

/// The earlier of two ends. An end that the range of instants does not hold ends nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> lifetime is None && history is None,
    lifetime matches Some(end) ==> out is Some && out->Some_0.0 <= end.0,
    history matches Some(end) ==> out is Some && out->Some_0.0 <= end.0,
    out == lifetime || out == history,
))]
pub(super) fn first_end(lifetime: Option<Timestamp>, history: Option<Timestamp>) -> Option<Timestamp> {
    match (lifetime, history) {
        (Some(left), Some(right)) => Some(if left.0 < right.0 { left } else { right }),
        (Some(left), None) => Some(left),
        (None, right) => right,
    }
}

/// Whether a renewal that names the account `asked` leaves the pin charged as it is. One that names none does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (asked is None || asked == held)))]
pub(super) fn keeps_account(held: Option<PinAccount>, asked: Option<PinAccount>) -> bool {
    let Some(asked) = asked else { return true };
    let Some(held) = held else { return false };
    let named = held.id == asked.id;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(named == (held.id@ =~= asked.id@));
        if named { assert(held.id =~= asked.id); }
    }
    named && held.quota == asked.quota
}

/// Whether a request armed as `asked` owns the live hold `held` of the name that it asks for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == owned(held, asked)))]
pub fn owns_hold(held: Option<HistoryPinState>, asked: Option<PinSettling>) -> bool {
    let Some(asked) = asked else { return true };
    match held {
        None => matches!(asked.on, SettlesOn::Refusal),
        Some(held) => match held.settling {
            None => true,
            Some(first) => same_arming(first, asked),
        },
    }
}

/// Whether `held` is a feed hold of `class` that was taken from the cursor `after`. An enrollment of a cursor is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (held.cursor_started is None && held.after == Some(after) && held.class == class),
))]
pub(super) fn is_feed_hold(held: HistoryPinState, after: u64, class: PinClass) -> bool {
    held.cursor_started.is_none() && same_version(held.after, Some(after)) && held.class.number() == class.number()
}

/// The end that a renewal records, or `None` where the hold already has all that is asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(end) ==> held.expires.0 <= end.0 && until.0 <= end.0 && (end == until || end == held.expires),
    out is None ==> until.0 <= held.expires.0,
    // The release that a request asks for is recorded, also where the end stays.
    held.settling is None && asked is Some && asked->Some_0.on is Commit ==> out is Some,
))]
pub(super) fn longer(held: HistoryPinState, until: Timestamp, asked: Option<PinSettling>) -> Option<Timestamp> {
    if until.0 > held.expires.0 { return Some(until); }
    let arms = renewed_arming(held.settling, asked).is_some();
    if history_pin_order_step::records_release(held.settling.is_some(), arms) { Some(held.expires) } else { None }
}

/// Whether a pin of the cut at `time` may last until `expires`: some time, and at most `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (time < expires && expires - time <= most)))]
pub(super) fn fits_window(time: i64, expires: i64, most: i64) -> bool {
    time < expires && match expires.checked_sub(time) { Some(length) => length <= most, None => false }
}

/// The arming a renewal of a held pin folds to. A held pin keeps its first arming until its own request settles it, so
/// no second request re-arms it (RTDB.Core.PinSettlement `place_keeps_first_arming`). A held pin that its request already settled
/// (disarmed) may be armed afresh only on a commit, the release a later request asks for, never on a refusal: a delayed
/// duplicate of its placement must not re-arm a pin its request's receipt already recorded, or that request's fence would
/// free a pin its committed record names (`PinFenceSettlement`; RTDB.Core.PinSettlement `place_never_rearms_a_placement`).
/// This is the renewal of the lease armed at the fence (`Logkeeper.Lease.renew_keeps_first`; RTDB.Core.PinSettlement
/// `placed_is_lease_renewal`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    held is Some ==> out == held,
    held is None && out is Some ==> out == asked && out->Some_0.on is Commit,
    held is None && out is None ==> (asked matches Some(arm) ==> arm.on is Refusal),
))]
pub fn renewed_arming(held: Option<PinSettling>, asked: Option<PinSettling>) -> Option<PinSettling> {
    match (held, asked) {
        (Some(_), _) => held,
        (None, Some(arm)) if matches!(arm.on, SettlesOn::Commit) => asked,
        (None, _) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left == right)))]
fn same_version(left: Option<u64>, right: Option<u64>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => left == right,
        (None, None) => true,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left == right)))]
fn same_instant(left: Option<Timestamp>, right: Option<Timestamp>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => left.0 == right.0,
        (None, None) => true,
        _ => false,
    }
}

/// What the live pin `held` becomes under a record of `pin` with its name, or `None` where the record names another hold.
/// **A renewal takes nothing away.** The hold keeps its cut, its class, its account and its first record. It ends no sooner, and
/// the request that it is armed on stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> one_hold(held, pin),
    out matches Some(new) ==> {
        &&& new == HistoryPinState { expires: new.expires, at: new.at, settling: new.settling, ..held }
        &&& held.expires.0 <= new.expires.0 && pin.expires.0 <= new.expires.0
        &&& new.expires == held.expires || new.expires == pin.expires
        &&& held.at is Some ==> new.at == held.at
        &&& held.settling is Some ==> new.settling == held.settling
        // Only a later release arms it again, never a late placement.
        &&& held.settling is None && new.settling is Some ==> new.settling == pin.settling && new.settling->Some_0.on is Commit
    },
))]
fn renewed(held: HistoryPinState, pin: HistoryPinState) -> Option<HistoryPinState> {
    let one = held.time.0 == pin.time.0 && same_version(held.after, pin.after) && held.class.number() == pin.class.number()
        && held.cursor_started.is_none() && pin.cursor_started.is_none();
    if !one { return None; }
    Some(HistoryPinState {
        expires: if held.expires.0 < pin.expires.0 { pin.expires } else { held.expires },
        at: history_pin_order_step::first_record(held.at, pin.at),
        settling: renewed_arming(held.settling, pin.settling),
        ..held
    })
}

/// Merges a closed-pin tombstone's existing expiry with a newly observed expiry (from a rejected late acquire or repeat close).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    // It lasts to the later of the ends that are known, and to no other one.
    existing matches Some(end) ==> out is Some && end.0 <= out->Some_0.0,
    observed matches Some(end) ==> out is Some && end.0 <= out->Some_0.0,
    out == existing || out == observed,
))]
pub(super) fn merge_closed_until(existing: Option<Timestamp>, observed: Option<Timestamp>) -> Option<Timestamp> {
    match (existing, observed) {
        (Some(a), Some(b)) => Some(if a.0 < b.0 { b } else { a }),
        (Some(a), None) => Some(a),
        (None, b) => b,
    }
}

/// Whether the enrollment `pin` may take the place of the live enrollment `held` under one name: a later enrollment, from a cursor
/// that did not move down, ending no sooner (R62).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> goes_on(held, pin) && held.expires.0 <= pin.expires.0,
    out ==> held.cursor_started is Some && pin.at is Some && (held.at matches Some(old) ==> old < pin.at->Some_0),
    // A consumer that reads on is never refused a new enrollment.
    held.cursor_started is Some && goes_on(held, pin) && held.expires.0 <= pin.expires.0 && pin.at is Some
        && (held.at matches Some(old) ==> old < pin.at->Some_0) ==> out,
))]
fn supersedes(held: HistoryPinState, pin: HistoryPinState) -> bool {
    let later = history_pin_order_step::enrolled_later(held.at, pin.at);
    held.cursor_started.is_some() && later && reads_on(held, pin) && held.expires.0 <= pin.expires.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == goes_on(held, pin)))]
fn reads_on(held: HistoryPinState, pin: HistoryPinState) -> bool {
    let on = match (held.after, pin.after) { (Some(from), Some(to)) => from <= to, _ => false };
    history_pin_follow_step::starts_no_earlier(on, held.time.0, pin.time.0)
}

/// Whether `pin` moves the cursor of the enrollment `held` to a later commit. It stays that enrollment, with its class, its start
/// and its end: an acknowledgement never makes a consumer's hold longer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> goes_on(held, pin) && held.after != pin.after,
    out ==> pin == (HistoryPinState { time: pin.time, after: pin.after, settling: pin.settling, account: pin.account, ..held }),
    goes_on(held, pin) && held.after != pin.after
        && pin == (HistoryPinState { time: pin.time, after: pin.after, settling: pin.settling, account: pin.account, ..held }) ==> out,
))]
fn acknowledges(held: HistoryPinState, pin: HistoryPinState) -> bool {
    same_version(held.at, pin.at) && same_instant(held.cursor_started, pin.cursor_started)
        && held.class.number() == pin.class.number() && held.expires.0 == pin.expires.0
        && reads_on(held, pin) && !same_version(held.after, pin.after)
}

/// Why a register does not take a pin.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refused {
    /// The name has a live pin that is another hold.
    OtherHold,
    OtherAccount,
    AccountFull(PinAccount),
    /// The witness has passed the end of the pin.
    Ended,
    ClassFull,
}

/// Whose slots are counted.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Payer {
    Class(PinClass),
    Account([u8; 32]),
}

#[cfg(verus_keep_ghost)]
verus! {

/// `pin` is counted among the slots of `payer`.
pub(super) open spec fn pays(pin: HistoryPinState, payer: Payer) -> bool {
    match payer {
        Payer::Class(class) => pin.class == class,
        Payer::Account(id) => pin.account matches Some(account) && account.id@ == id@,
    }
}

/// `pin` takes a slot from a new pin that is armed with `asking`.
pub(super) open spec fn takes_slot(pin: HistoryPinState, asking: Option<PinSettling>, witnessed: Option<i64>) -> bool {
    history_pin_w29_step::ends_later(witnessed, pin.expires.0) && !handed_over(pin.settling, asking)
}

/// How many of `pins` take a slot of `payer`.
#[verifier::opaque]
pub(super) open spec fn slots(pins: Seq<HistoryPinState>, payer: Payer, asking: Option<PinSettling>, witnessed: Option<i64>) -> nat
    decreases pins.len(),
{
    if pins.len() == 0 { 0 } else {
        slots(pins.drop_last(), payer, asking, witnessed)
            + if pays(pins.last(), payer) && takes_slot(pins.last(), asking, witnessed) { 1nat } else { 0nat }
    }
}

/// The account of `pin`, if it names one, has a slot for it beside `pins`.
pub(super) open spec fn account_fits(pin: HistoryPinState, pins: Seq<HistoryPinState>, witnessed: Option<i64>) -> bool {
    pin.account matches Some(account)
        ==> slots(pins, Payer::Account(account.id), pin.settling, witnessed) + 1 <= account.quota
}

/// The class of `pin` has a slot for it beside `pins`.
pub(super) open spec fn class_fits(pin: HistoryPinState, pins: Seq<HistoryPinState>, limits: PinLimits, witnessed: Option<i64>) -> bool {
    slots(pins, Payer::Class(pin.class), pin.settling, witnessed) + 1 <= limits.granted(pin.class)
}

} // verus!

/// How many of `pins` are [`charged`] to `payer` against a new pin armed with `asking`. With `asking` `None` it is the
/// occupancy that an operator's register read answers with.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == slots(pins@, payer, asking, witnessed), out <= pins@.len()))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn charges(pins: &[HistoryPinState], payer: Payer, asking: Option<PinSettling>, witnessed: Option<i64>) -> usize {
    let mut count = 0;
    let mut next = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(slots(pins@.take(0), payer, asking, witnessed) == 0) by { reveal(slots); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            count <= next <= pins@.len(),
            count == slots(pins@.take(next as int), payer, asking, witnessed),
        decreases pins@.len() - next,
    ))]
    while next < pins.len() {
        let pin = &pins[next];
        #[cfg(verus_keep_ghost)]
        proof! {
            let seen = pins@.take(next + 1);
            assert(seen.drop_last() =~= pins@.take(next as int));
            assert(seen.last() == pins@[next as int]);
            assert(slots(seen, payer, asking, witnessed) == count as nat
                + if pays(*pin, payer) && takes_slot(*pin, asking, witnessed) { 1nat } else { 0nat }) by {
                reveal(slots);
            }
        }
        count = pin_charge::count_step(count, is_paid_by(pin, payer), charged(pin, asking, witnessed));
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(pins@.take(pins@.len() as int) =~= pins@); }
    count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == pays(*pin, payer)))]
fn is_paid_by(pin: &HistoryPinState, payer: Payer) -> bool {
    match payer {
        Payer::Class(class) => pin.class.number() == class.number(),
        Payer::Account(id) => {
            let Some(held) = pin.account else { return false };
            let named = held.id == id;
            #[cfg(verus_keep_ghost)]
            proof! { assert(named == (held.id@ =~= id@)); }
            named
        }
    }
}

/// Admits a pin that is new to the register: first against its quota account, if it names one, so that a pin past its account's
/// quota is refused with the account's name, then at its end, then against its class (`Budget.classes_admit_one`,
/// `Budget.slots quota`). It is the one admission of a feed pin ([`super::fold_pin`]) and of a cursor enrollment ([`super::fold_cursor_pin`]).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> account_fits(*pin, pins@, witnessed) && history_pin_w29_step::ends_later(witnessed, pin.expires.0) && class_fits(*pin, pins@, limits, witnessed),
    match out {
        Ok(()) => true,
        Err(Refused::AccountFull(account)) => pin.account == Some(account) && !account_fits(*pin, pins@, witnessed),
        Err(Refused::Ended) => !history_pin_w29_step::ends_later(witnessed, pin.expires.0),
        Err(Refused::ClassFull) => !class_fits(*pin, pins@, limits, witnessed),
        Err(_) => false,
    },
))]
fn take_slot(
    pin: &HistoryPinState, pins: &[HistoryPinState], limits: PinLimits, witnessed: Option<i64>,
) -> std::result::Result<(), Refused> {
    if let Some(account) = pin.account {
        let held = charges(pins, Payer::Account(account.id), pin.settling, witnessed);
        if !pin_charge::admits(held, account.quota as usize) { return Err(Refused::AccountFull(account)); }
    }
    if !history_pin_w29_step::outlasts(witnessed, pin.expires.0) { return Err(Refused::Ended); }
    let held = charges(pins, Payer::Class(pin.class), pin.settling, witnessed);
    if !pin_charge::admits(held, limits.of(pin.class)) { return Err(Refused::ClassFull); }
    Ok(())
}

/// What the register holds under the name of `pin` once `pin` is recorded. `held` is the live pin of that name, and `pins` are all
/// that the register holds. A renewal needs no slot, since the hold has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    held is None ==> match out {
        Ok(new) => new == pin && account_fits(pin, pins@, witnessed) && class_fits(pin, pins@, limits, witnessed)
            && history_pin_w29_step::ends_later(witnessed, pin.expires.0),
        Err(refused) => !(refused is OtherHold) && !(refused is OtherAccount)
            && !(account_fits(pin, pins@, witnessed) && class_fits(pin, pins@, limits, witnessed) && history_pin_w29_step::ends_later(witnessed, pin.expires.0)),
    },
    held matches Some(held) ==> match out {
        // The hold keeps its cut, its class and its account, and ends no sooner.
        Ok(new) => one_hold(held, pin) && new.time == held.time && new.class == held.class && new.account == held.account
            && held.expires.0 <= new.expires.0 && pin.expires.0 <= new.expires.0,
        Err(Refused::OtherHold) => !one_hold(held, pin),
        Err(Refused::OtherAccount) => pin.account is Some && pin.account != held.account,
        Err(_) => false,
    },
))]
pub(super) fn place(
    held: Option<HistoryPinState>, pin: HistoryPinState, pins: &[HistoryPinState], limits: PinLimits, witnessed: Option<i64>,
) -> std::result::Result<HistoryPinState, Refused> {
    let Some(held) = held else {
        return match take_slot(&pin, pins, limits, witnessed) { Ok(()) => Ok(pin), Err(refused) => Err(refused) };
    };
    let Some(new) = renewed(held, pin) else { return Err(Refused::OtherHold) };
    if keeps_account(held.account, pin.account) { Ok(new) } else { Err(Refused::OtherAccount) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == takes_slot(*pin, asking, witnessed),
))]
pub(super) fn charged(pin: &HistoryPinState, asking: Option<PinSettling>, witnessed: Option<i64>) -> bool {
    let placement = match asking { Some(arm) => matches!(arm.on, SettlesOn::Refusal), None => false };
    let releases = match (pin.settling, asking) {
        (Some(held), Some(ask)) => held.names(&ask.request) && matches!(held.on, SettlesOn::Commit),
        _ => false,
    };
    pin_charge::charged(history_pin_w29_step::outlasts(witnessed, pin.expires.0), placement, releases)
}

/// What a record of a cursor pin asks of the register.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CursorAsk {
    /// A new enrollment, first of its name or in the place of the live one.
    Enrolls,
    /// The live enrollment goes on to a later commit.
    Moves,
}

/// What the record `pin` at `position` asks, with the live pin `held` of its name, or `None` where a cursor pin can ask no such
/// thing. A cursor enrollment is owned by its live consumer and lapses within ten minutes, so it is always a read hold, and no
/// request settles it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some ==> {
        &&& pin.cursor_started is Some && pin.settling is None && pin.class is Read && history_pin_w29_step::ends_later(witnessed, pin.expires.0)
        &&& pin.after matches Some(after) && after < position
        &&& held matches Some(held) ==> held.account == pin.account
    },
    out matches Some(CursorAsk::Enrolls) ==> pin.at == Some(position),
    out matches Some(CursorAsk::Moves) ==> pin.at matches Some(enrolled) && enrolled < position
        // It stays the enrollment that it was, with its end, and never goes back.
        && (held matches Some(held) && goes_on(held, pin) && held.at == pin.at && held.expires == pin.expires),
))]
pub(super) fn cursor_asks(
    held: Option<HistoryPinState>, pin: HistoryPinState, position: u64, witnessed: Option<i64>,
) -> Option<CursorAsk> {
    let (Some(after), Some(enrolled)) = (pin.after, pin.at) else { return None };
    let read = matches!(pin.class, PinClass::Read);
    if !history_pin_order_step::is_enrollment(pin.cursor_started.is_some(), pin.settling.is_some(), read, after, position)
        || enrolled > position || !history_pin_w29_step::outlasts(witnessed, pin.expires.0)
    {
        return None;
    }
    let same_account = match held {
        Some(held) => held.account.is_some() == pin.account.is_some() && keeps_account(held.account, pin.account),
        None => true,
    };
    if !same_account { return None; }
    if history_pin_follow_step::is_first_record(enrolled, position) { return Some(CursorAsk::Enrolls); }
    match held { Some(held) if acknowledges(held, pin) => Some(CursorAsk::Moves), _ => None }
}

/// Whether the enrollment `pin` is taken: in the slot of the live enrollment that it supersedes, or in a slot of its own.
///
/// SHARD-v2 R62: a consumer near its pin's lapse enrolls a fresh hold at its current cursor. The new hold starts above the old
/// one's cut, so the floor never moves down and no gap opens, and it has its own fixed window: the old hold's deadline is dropped
/// with it, never extended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    held is None ==> (out is Ok <==> account_fits(*pin, pins@, witnessed) && history_pin_w29_step::ends_later(witnessed, pin.expires.0)
        && class_fits(*pin, pins@, limits, witnessed)),
    held matches Some(held) ==> (out is Ok ==> goes_on(held, *pin) && held.expires.0 <= pin.expires.0),
    held matches Some(held) ==> (out matches Err(refused) ==> refused is OtherHold),
))]
pub(super) fn enroll(
    held: Option<HistoryPinState>, pin: &HistoryPinState, pins: &[HistoryPinState], limits: PinLimits, witnessed: Option<i64>,
) -> std::result::Result<(), Refused> {
    match held {
        None => take_slot(pin, pins, limits, witnessed),
        Some(held) => if supersedes(held, *pin) { Ok(()) } else { Err(Refused::OtherHold) },
    }
}

/// Whether a closed-pin tombstone with optional witnessed expiry `until` still holds at `witnessed_lo`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (until matches Some(end) ==> history_pin_w29_step::ends_later(witnessed_lo, end.0))))]
pub(super) fn closed_pin_holds(until: Option<Timestamp>, witnessed_lo: Option<i64>) -> bool {
    match until { Some(until) => history_pin_w29_step::outlasts(witnessed_lo, until.0), None => true }
}
