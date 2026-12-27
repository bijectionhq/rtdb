//! Passive history pin policy shared by the durable fold and the embedded data plane.

#![allow(unexpected_cfgs)]

use std::time::Duration;

use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::{history_pin_step, pin_charge};
#[path = "history_pin_bound_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod history_pin_bound_step;
#[path = "history_pin_order_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod history_pin_order_step;
#[path = "history_pin_slot_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod history_pin_slot_step;
#[path = "history_pin_rule_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod history_pin_rule_step;
#[path = "history_pin_follow_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod history_pin_follow_step;
#[path = "history_pin_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod history_pin_w29_step;
use history_pin_rule_step::Window;
use rtdb_value::budget::count_admits_one;
use {rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, Code, IncorrectKind, Kind, LimitKind, Remedy, Result, PIN_CONFLICT, PIN_OUT_OF_WINDOW}, timestamp::Timestamp}, rtdb_domain::lapse::{WitnessedLower, WitnessedUpper}};

/// The greatest supported history window and distance from a pin's cut to its expiry.
///
/// With the Cold Parquet archive tier, databases may retain century-scale bitemporal history
/// (up to 100 years / 36,525 days) while hot/warm Arrow tries stay bounded.
pub const MAX_HISTORY_WINDOW: Duration = Duration::from_secs(36_525 * 24 * 60 * 60);
/// The capacity budget of a database's pin register (R45): each class has its own slots, so a holder of one class
/// never occupies, and is never refused for, a slot of another. `read` is the read headroom: concurrent live
/// readers. `durable` holds the application's own version pins, which a holder admits by its own quotas before it
/// asks. `system` is the reserve for the holds a database's host takes for its machinery, so they never take an
/// application pin's slot.
///
/// Each class has its own installed total (`Budget.classes_scan_one`).
/// When accounts cover the class, their quotas fit and no handover is pending,
/// an acquisition within quota fits the class (`Budget.quotas_compose`).
/// Unaccounted holds and unrelated live arms still consume class capacity.
/// The read class covers every program and every census traversal.
pub const DEFAULT_PIN_LIMITS: PinLimits = PinLimits {
    read: pin_charge::default_slots(false),
    durable: pin_charge::default_slots(true),
    system: pin_charge::default_slots(false),
};
pub const CURSOR_PIN_MAX_LIFETIME: Duration = Duration::from_secs(10 * 60);
pub const CURSOR_PIN_NOTICE: Duration = Duration::from_secs(60);
/// The maximum number of early-close tombstones retained per database pin register to prevent out-of-order
/// `[close, acquire]` races from growing unboundedly.
pub const MAX_CLOSED_PINS: usize = 4096;

const CONFLICT: Code = Code::new(PIN_CONFLICT, Kind::Incorrect(IncorrectKind::PinConflict));
const OUT_OF_WINDOW: Code = Code::new(PIN_OUT_OF_WINDOW, Kind::Incorrect(IncorrectKind::OutOfWindow));
pub const PIN_EXPIRY: Code = Code::new("rtdb/pin-expiry", Kind::Incorrect(IncorrectKind::Invalid));

/// The register class a pin is counted in (R45). The holder declares it on the request and the register records it with
/// the pin, so a renewal, acknowledgement or replay counts the key in the class that admitted it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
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
    const fn of_number(number: i32) -> Option<Self> {
        match number {
            1 => Some(Self::Read),
            2 => Some(Self::Durable),
            3 => Some(Self::System),
            _ => None,
        }
    }
}

impl PinClass {
    /// The class's stable name, which a capacity refusal reports.
    pub const fn name(self) -> &'static str {
        match history_pin_step::pin_class_name_ordinal(matches!(self, Self::Read), matches!(self, Self::Durable)) {
            0 => "read",
            1 => "durable",
            _ => "system",
        }
    }

    /// Decodes a recorded or requested class. An absent or unknown class is invalid: every pin names its class.
    pub fn from_number(number: i32) -> Result<Self> {
        let decoded = Self::of_number(number);
        if history_pin_step::pin_class_from_number_valid(decoded.is_some()) && let Some(class) = decoded {
            Ok(class)
        } else {
            Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "A history pin names its register class")
                .with_context("pin-class", i64::from(number).into()))
        }
    }
}

/// The slots of each class of one database's pin register.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// The live occupancy of one database's pin register, per class, at a keeper-witnessed lower bound.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PinOccupancy {
    pub read: usize,
    pub durable: usize,
    pub system: usize,
}

impl PinOccupancy {
    /// Counts the pins [`charged`] at `witnessed` with no new pin asking, each in the class that admitted it: every pin
    /// that still holds. The register's admission ([`fold_pin`]) counts by the same rule.
    pub fn of<'a>(pins: impl IntoIterator<Item = &'a HistoryPinState>, witnessed: Option<WitnessedLower>) -> Self {
        let pins: Vec<_> = pins.into_iter().copied().collect();
        let live = |class| charges(&pins, Payer::Class(class), None, witnessed);
        Self { read: live(PinClass::Read), durable: live(PinClass::Durable), system: live(PinClass::System) }
    }

    fn class_mut(&mut self, class: PinClass) -> &mut usize {
        match class {
            PinClass::Read => &mut self.read,
            PinClass::Durable => &mut self.durable,
            PinClass::System => &mut self.system,
        }
    }

    /// Maximum occupancy after settlement, per class. Pair only opposite arms in the same class and request.
    /// The operator still sees both holds until the receipt or cancellation fence arrives.
    pub fn after_settlement<'a>(pins: impl IntoIterator<Item = &'a HistoryPinState>) -> Self {
        let mut occupancy = Self::default();
        let mut requests = std::collections::BTreeMap::new();
        for pin in pins {
            match pin.settling {
                None => *occupancy.class_mut(pin.class) += 1,
                Some(arm) => {
                    let (placements, releases) = requests.entry((pin.class, arm.request)).or_insert((0, 0));
                    match arm.on {
                        SettlesOn::Refusal => *placements += 1,
                        SettlesOn::Commit => *releases += 1,
                    }
                }
            }
        }
        for ((class, _), (placements, releases)) in requests {
            *occupancy.class_mut(class) += pin_charge::surviving(placements, releases);
        }
        occupancy
    }

    pub const fn of_class(self, class: PinClass) -> usize {
        history_pin_slot_step::class_slots(class.number(), self.read, self.durable, self.system)
    }
}

/// One database's pin register as an operator reads it (R45 `ReadPinRegister`): each class's budget and its live members
/// at a keeper-witnessed lower bound, and each quota account the reader asked about. The durable fold and the embedded
/// data plane answer with this one value, built by [`PinRegister::read`].
///
/// It is a Budget reading (Logkeeper `Budget.classes` over the classes, `Budget.slots quota` for each account): a budget
/// and what is held against it, counted by [`charged`] with no new pin asking.
/// Both arms count during handover. The live class count is at most twice
/// its checked settlement reserve (`PinCharge.live_bound`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PinRegister {
    pub limits: PinLimits,
    pub occupancy: PinOccupancy,
    /// One reading per account asked, in the order asked.
    pub accounts: Vec<PinAccountOccupancy>,
    /// The live pins, `None` where there is none. An operator finds a forgotten one here. The name belongs to its holder, so
    /// whoever answers a caller leaves this out unless the caller may read the whole database.
    pub holding: Option<HoldingPins>,
}

/// The most promotable descendants one answer covers.
pub const MAX_RESTORE_TARGETS: usize = 1024;
/// The most writer incarnations one answer lists.
pub const MAX_INCARNATIONS: usize = 1024;

/// What kept a raise below the cut it asked for: the floor never passes a cut something still reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FloorHolder {
    /// A live history pin or durable keyed lane, holding from its feed cursor or batch.
    Hold,
    /// A live scoped hold, holding from its floor's batch.
    ScopedHold,
    /// A read pinned at a cut of this database.
    PinnedCut,
    /// A fork child's birth cut, its own or a pending fork's, which a restore may promote in its place.
    ForkBirth,
    /// The end of a complete time group or the cut below an undone interval.
    TieGroup,
}

/// The lowest cut a holder keeps readable, which a raise clamps to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FloorClamp {
    pub holder: FloorHolder,
    pub at: u64,
}

/// The retained cut and its binding cause from one collection decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RaisedFloor<Cut> {
    pub floor: Cut,
    pub clamp: Option<FloorClamp>,
}

/// The pins that keep history: how many, and which of them keeps the oldest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HoldingPins {
    /// The register's name of the pin ([`feed_pin_name`] for a client's).
    pub name: String,
    pub time: Timestamp,
    pub expires: Timestamp,
    pub pins: usize,
}

impl HoldingPins {
    /// Reads `pins`, each with the version that it keeps readable. Where that is not known it is the same for all, and the
    /// time decides.
    pub fn of<'a>(pins: impl IntoIterator<Item = (u64, &'a String, HistoryPinState)>) -> Option<Self> {
        let pins: Vec<_> = pins.into_iter().collect();
        if !history_pin_step::holding_pins_has_entries(pins.len()) { return None; }
        let places: Vec<_> = pins.iter().map(|(at, _, pin)| (*at, pin.time)).collect();
        let (_, name, pin) = pins.get(first_to_hold(&places)?)?;
        Some(Self { name: (*name).clone(), time: pin.time, expires: pin.expires, pins: pins.len() })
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
fn first_to_hold(places: &[(u64, Timestamp)]) -> Option<usize> {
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

/// A quota account an operator's register read asks about: the holder's own name for it (as its pins name it, before
/// any scoping) and the account its pins are charged to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PinAccountAsked {
    pub holder: Vec<u8>,
    pub account: PinAccount,
}

/// One quota account as the register reads it: the holder's name for it, the quota asked, and its live pins, the
/// [`charges`] with no new pin asking (the charge a new pin of the account is judged against when no request hands one
/// over).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PinAccountOccupancy {
    pub holder: Vec<u8>,
    pub quota: u32,
    pub live: usize,
}

impl PinRegister {
    /// The register over `pins` at `witnessed`: every class by [`PinOccupancy::of`] and each asked account by
    /// [`charges`], both with no new pin asking. The one read of a register.
    pub fn read<'a, P>(limits: PinLimits, pins: P, asked: &[PinAccountAsked], witnessed: Option<WitnessedLower>) -> Self
    where
        P: IntoIterator<Item = (&'a String, &'a HistoryPinState)> + Clone,
    {
        let occupancy = PinOccupancy::of(pins.clone().into_iter().map(|(_, pin)| pin), witnessed);
        let states: Vec<_> = pins.clone().into_iter().map(|(_, pin)| *pin).collect();
        let accounts = asked.iter().map(|asked| PinAccountOccupancy {
            holder: asked.holder.clone(),
            quota: asked.account.quota,
            live: charges(&states, Payer::Account(asked.account.id), None, witnessed),
        }).collect();
        let holding = HoldingPins::of(pins.into_iter().filter(|(_, pin)| pin.holds(witnessed)).map(|(name, pin)| (0, name, *pin)));
        Self { limits, occupancy, accounts, holding }
    }

    /// The slots of `class` a new key can still take.
    pub const fn free(&self, class: PinClass) -> usize {
        pin_charge::free_slots(self.limits.of(class), self.occupancy.of_class(class))
    }
}

/// A folded pin: it holds history from `time` while the folded keeper-witnessed lower bound is below `expires`.
/// `at` is the position of the record that first set it, which a repeat of the same pin answers with, and `after` the
/// feed cursor a feed hold was taken from, which a repeat must name exactly.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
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

    /// Whether the pin still holds: it lapses only by [`rtdb_domain::lapse::lapsed`] at its expiry.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !WitnessedLower::passed(self.expires, witnessed_lo)))]
    pub fn holds(&self, witnessed_lo: Option<WitnessedLower>) -> bool {
        !rtdb_domain::lapse::lapsed(self.expires, witnessed_lo)
    }
}

/// Which receipt of its settling request frees a pin. A placement taken for the append that records it frees when that
/// append is refused; a recorded pin a later append releases frees when that append applies.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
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
    const fn of_number(number: i32) -> Option<Self> {
        match number {
            1 => Some(Self::Refusal),
            2 => Some(Self::Commit),
            _ => None,
        }
    }
}

impl SettlesOn {
    pub fn from_number(number: i32) -> Result<Self> {
        let decoded = Self::of_number(number);
        if history_pin_step::settles_on_from_number_valid(decoded.is_some()) && let Some(on) = decoded {
            Ok(on)
        } else {
            Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "A pin settlement names Refusal or Commit")
                .with_context("settles-on", i64::from(number).into()))
        }
    }
}

/// The request a pin is settled by: the digest of its transaction key ([`settling_key`]), the receipt that frees the
/// pin, and the fence by which that request is ordered or never. The register settles the pin from that receipt itself,
/// so a holder's lost release (a failed call, a dropped cleanup, a process exit) never leaves the pin to lapse
/// (RTDB.Core.PinSettlement `refuse_frees`, `freed_placement_never_recorded`). A request that is never answered at all
/// settles by its fence:
/// once the folded keeper-witnessed lower bound reaches it, no grant can order the request (`TimeWindowFilledAtGrant`,
/// with the writer refusing an armed request whose window outlasts the fence), so the register settles it as a definite
/// refusal ([`past_fence`], `spec/history.allium` `PinFenceSettlement`). An armed pin is a waiting record, never a lapse.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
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

/// Whether an armed request is past its fence at the folded keeper-witnessed lower bound `witnessed_lo`: no grant orders
/// it any more, so the register settles it as refused (`PinFenceSettlement`). Judged only at a folded bound: a bound a
/// caller fetched may pass the fence while a grant below it is still unfolded. It is the end's half of the lease armed at
/// the fence ([`rtdb_domain::lapse::lapsed`], `logkeeper_law::Lease::expire`; RTDB.Core.PinSettlement `fence_is_lease_end`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == WitnessedLower::passed(settling.fence, witnessed_lo)))]
pub fn past_fence(settling: PinSettling, witnessed_lo: Option<WitnessedLower>) -> bool {
    rtdb_domain::lapse::lapsed(settling.fence, witnessed_lo)
}

/// Whether a fresh attempt of a request may be ordered against the fence of an arming on it: its window must end at or
/// before the fence, so its grant is bounded by it (`require_within_arm_fence`). A request with no `before` is unbounded
/// and refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (before matches Some(end) && end.0 <= settling.fence.0)))]
pub fn within_arm_fence(before: Option<Timestamp>, settling: PinSettling) -> bool {
    match before { Some(before) => before.0 <= settling.fence.0, None => false }
}

/// Refuses an arming whose fence the folded keeper-witnessed lower bound has already reached: its request could never be
/// ordered, so the pin would be armed on nothing.
pub fn check_arm(settling: Option<PinSettling>, witnessed_lo: Option<WitnessedLower>) -> Result<()> {
    if let Some(settling) = settling
        && pin_charge::arm_fence_active(true, past_fence(settling, witnessed_lo))
    {
        return Err(Anomaly::from_code(OUT_OF_WINDOW, "A pin is armed on a request whose fence has already passed")
            .with_context("fence", settling.fence.0.into()));
    }
    Ok(())
}

/// The quota account a pin is charged to: its holder's account (for Bijection, the table that holds the pin) and the
/// quota installed for it. The register refuses a new pin that would take the account past its quota, naming the
/// account, before it judges the class ([`take_slot`]). Quotas that together fit the class leave it room for every pin within
/// its quota (RTDB.Core.PinCharge `installed_admits_within_quota`). The account's charge is a
/// projection of the live pins (RTDB.Core.PinCharge `scan_counts`): no separate counter, and nothing that can drift from the
/// register.
/// A pin armed to be released by the very request the new pin is armed on is not charged against it: a replacement
/// within one request takes the account's slot over rather than a second one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct PinAccount {
    pub id: [u8; 32],
    pub quota: u32,
}

impl PinAccount {
    /// The account of `holder`, a name its holder gives (for Bijection, the holding table), with its installed quota.
    pub fn of(holder: &[u8], quota: u32) -> Self {
        use sha2::{Digest, Sha256};

        let mut digest = Sha256::new();
        digest.update(b"rtdb.history.v1.pin-account\0");
        digest.update(holder);
        Self { id: digest.finalize().into(), quota }
    }
}

/// What a holder arms on a pin it asks for: the request whose answer settles it, and the account it is charged to.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PinTerms {
    pub settling: Option<PinSettling>,
    pub account: Option<PinAccount>,
}

/// The settling digest of a transaction key: the key its receipt is recorded under (for an adapter submission,
/// `typed::submit::receipt_key(principal, retry_key)`), so a pin names only its own principal's request.
pub fn settling_key(transaction_key: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};

    let mut digest = Sha256::new();
    digest.update(b"rtdb.history.v1.pin-settling\0");
    digest.update(transaction_key);
    digest.finalize().into()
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

/// One enrollment's keeper-time deadline. Advancing its cursor does not renew this window.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CursorPinWindow {
    pub warn_at: Timestamp,
    pub expires: Timestamp,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CursorPinCommand {
    Enroll { after: Version, account: Option<PinAccount> },
    Acknowledge { enrollment: Version, after: Version },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CursorPinGrant {
    pub enrollment: Version,
    pub window: CursorPinWindow,
    /// Upper bound of the keeper sample taken during the call, for pacing the notice.
    pub witnessed_upper: Timestamp,
}

impl CursorPinGrant {
    /// The caller has established liveness and account continuity. At warning,
    /// even the same commit needs a new generation in the original slot.
    pub fn replay(pin: &HistoryPinState, after: Version, witnessed_upper: WitnessedUpper) -> Option<Self> {
        let enrollment = Version(pin.at?);
        let window = CursorPinWindow::from_expiry(pin.expires);
        (pin.cursor_started.is_some() && pin.after == Some(after.0)
            && rtdb_domain::lapse::before(window.warn_at, witnessed_upper))
            .then_some(Self { enrollment, window, witnessed_upper: witnessed_upper.as_timestamp() })
    }
}

impl CursorPinWindow {
    pub fn starting(now: Timestamp, cut_time: Option<Timestamp>) -> Result<Self> {
        // A cap beyond the timestamp carrier cannot win against a finite cap.
        // Refuse only when the minimum itself is unrepresentable.
        let lifetime = rtdb_domain::lapse::arm(now, CURSOR_PIN_MAX_LIFETIME);
        let history = cut_time.and_then(|time| rtdb_domain::lapse::arm(time, MAX_HISTORY_WINDOW));
        let expires = first_end(lifetime, history).ok_or_else(|| {
            Anomaly::from_code(OUT_OF_WINDOW, "The cursor expiry exceeds the timestamp range")
        })?;
        let window = Self::from_expiry(expires);
        if !pin_charge::window_warns_after(now.0, window.warn_at.0) {
            return Err(Anomaly::from_code(OUT_OF_WINDOW, "The retained cut cannot be held long enough to warn before expiry"));
        }
        Ok(window)
    }

    /// Computes a fresh enrollment window from the safe lower bound `started_lower` and verifies that the pre-expiry
    /// warning leaves positive progress time above `witnessed_upper` under the cell's actual X-7 `ClockBounds`.
    pub fn starting_for(
        started_lower: WitnessedLower,
        witnessed_upper: WitnessedUpper,
        cut_time: Option<Timestamp>,
        bounds: rtdb_domain::lapse::ClockBounds,
    ) -> Result<Self> {
        let window = Self::starting(started_lower.as_timestamp(), cut_time)?;
        if !pin_charge::enrollment_notice_valid(
            bounds.is_valid(),
            rtdb_domain::lapse::renewal_notice_sufficient(
                CURSOR_PIN_NOTICE,
                bounds.max_behind_us,
                bounds.max_ahead_us,
                Duration::ZERO,
            ),
            rtdb_domain::lapse::before(window.warn_at, witnessed_upper),
        ) {
            return Err(Anomaly::from_code(
                OUT_OF_WINDOW,
                "The witnessed enrollment leaves no time before its warning",
            ));
        }
        Ok(window)
    }

    pub fn from_expiry(expires: Timestamp) -> Self {
        let counted = history_pin_step::cursor_window_notice_micros(CURSOR_PIN_NOTICE.as_secs());
        let notice_micros = history_pin_rule_step::notice_of(counted, CURSOR_PIN_NOTICE.as_micros() as u64);
        Self { warn_at: expires.before_at_the_earliest(notice_micros), expires }
    }
}

/// The earlier of two ends. An end that the range of instants does not hold ends nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> lifetime is None && history is None,
    lifetime matches Some(end) ==> out is Some && out->Some_0.0 <= end.0,
    history matches Some(end) ==> out is Some && out->Some_0.0 <= end.0,
    out == lifetime || out == history,
))]
fn first_end(lifetime: Option<Timestamp>, history: Option<Timestamp>) -> Option<Timestamp> {
    match (lifetime, history) {
        (Some(left), Some(right)) => Some(if left.0 < right.0 { left } else { right }),
        (Some(left), None) => Some(left),
        (None, right) => right,
    }
}

/// Whether a renewal that names the account `asked` leaves the pin charged as it is. One that names none does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (asked is None || asked == held)))]
fn keeps_account(held: Option<PinAccount>, asked: Option<PinAccount>) -> bool {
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

/// A live pin cannot change quota accounts by renewing instead of acquiring a slot.
pub fn require_same_account(name: &str, held: HistoryPinState, asked: Option<PinAccount>) -> Result<()> {
    if keeps_account(held.account, asked) { Ok(()) } else { Err(other_account(name)) }
}

fn other_account(name: &str) -> Anomaly {
    Anomaly::from_code(CONFLICT, "The hold id names a hold with different quota terms").with_context("pin", name.into())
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

/// A release is a renewal of a live record. Never recreate the predecessor
/// on a delayed retry after the deciding receipt already removed it.
pub fn require_feed_owner(name: &str, held: Option<HistoryPinState>, terms: PinTerms) -> Result<()> {
    if owns_hold(held, terms.settling) { return Ok(()); }
    Err(Anomaly::from_code(CONFLICT, "The settling request does not own this hold")
        .with_context("pin", name.into()))
}

/// Whether `held` is a feed hold of `class` that was taken from the cursor `after`. An enrollment of a cursor is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (held.cursor_started is None && held.after == Some(after) && held.class == class),
))]
fn is_feed_hold(held: HistoryPinState, after: u64, class: PinClass) -> bool {
    held.cursor_started.is_none() && same_version(held.after, Some(after)) && held.class.number() == class.number()
}

/// A live feed hold keeps its original cut, class and account. Record only a longer hold or a new arming.
/// Even a no-op repeat must name an admissible deadline at the observed lower bound.
pub fn feed_renewal(
    name: &str, held: HistoryPinState, after: u64, until: Timestamp, class: PinClass, terms: PinTerms,
    witnessed: Option<WitnessedLower>,
) -> Result<Option<Timestamp>> {
    if !is_feed_hold(held, after, class) {
        return Err(Anomaly::from_code(CONFLICT, "The hold id names a hold from another cursor")
            .with_context("pin", name.into()));
    }
    require_same_account(name, held, terms.account)?;
    check_window(HistoryPinState { expires: until, ..held }, witnessed)?;
    if rtdb_domain::lapse::lapsed(until, witnessed) { return Err(expiry_refusal(until, witnessed)); }
    Ok(longer(held, until, terms.settling))
}

/// The end that a renewal records, or `None` where the hold already has all that is asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(end) ==> held.expires.0 <= end.0 && until.0 <= end.0 && (end == until || end == held.expires),
    out is None ==> until.0 <= held.expires.0,
    // The release that a request asks for is recorded, also where the end stays.
    held.settling is None && asked is Some && asked->Some_0.on is Commit ==> out is Some,
))]
fn longer(held: HistoryPinState, until: Timestamp, asked: Option<PinSettling>) -> Option<Timestamp> {
    if until.0 > held.expires.0 { return Some(until); }
    let arms = renewed_arming(held.settling, asked).is_some();
    if history_pin_order_step::records_release(held.settling.is_some(), arms) { Some(held.expires) } else { None }
}

/// Whether a pin of the cut at `time` may last until `expires`: some time, and at most `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (time < expires && expires - time <= most)))]
fn fits_window(time: i64, expires: i64, most: i64) -> bool {
    time < expires && match expires.checked_sub(time) { Some(length) => length <= most, None => false }
}

/// The refusal names the latest end that the pin can have. If the end asked for is not after the pinned time, it also names the
/// earliest one that `witnessed` admits.
pub fn check_window(pin: HistoryPinState, witnessed: Option<WitnessedLower>) -> Result<()> {
    let most = history_pin_bound_step::bounded_window(MAX_HISTORY_WINDOW.as_micros());
    let early = history_pin_step::window_refusal_adds_remedy(pin_charge::window_early(pin.expires.0, pin.time.0));
    match history_pin_rule_step::window_of(fits_window(pin.time.0, pin.expires.0, most), early) {
        Window::Fits => Ok(()),
        Window::EndsEarly => Err(window_refusal(pin.time, most).with_remedy(later_end(pin.time, witnessed))),
        Window::TooLong => Err(window_refusal(pin.time, most)),
    }
}

fn window_refusal(time: Timestamp, most: i64) -> Anomaly {
    Anomaly::from_code(OUT_OF_WINDOW, "A pin expires after its time and within the maximum history window of it")
        .with_context(LATEST_UNTIL, history_pin_step::window_latest_until(time.0, most).into())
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

/// Judge the replacement against the live membership of the ordered pin register.
pub fn fold_pin<'a>(
    name: &str, pin: HistoryPinState, pins: impl IntoIterator<Item = (&'a String, &'a HistoryPinState)>,
    limits: PinLimits, witnessed: Option<WitnessedLower>,
) -> Result<HistoryPinState> {
    let (held, pins) = live_membership(name, pins, witnessed);
    place(held, pin, &pins, limits, witnessed).map_err(|refused| match refused {
        Refused::OtherHold => Anomaly::from_code(CONFLICT, "A pin of that name holds another time").with_context("pin", name.into()),
        refused => refusal_of(refused, name, pin, witnessed),
    })
}

/// Why a register does not take a pin.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
enum Refused {
    /// The name has a live pin that is another hold.
    OtherHold,
    OtherAccount,
    AccountFull(PinAccount),
    /// The witness has passed the end of the pin.
    Ended,
    ClassFull,
}

/// The refusal that the holder of `name` reads.
fn refusal_of(refused: Refused, name: &str, pin: HistoryPinState, witnessed: Option<WitnessedLower>) -> Anomaly {
    match refused {
        Refused::OtherHold => Anomaly::from_code(CONFLICT, "The cursor pin does not advance its live enrollment")
            .with_context("pin", name.into()),
        Refused::OtherAccount => other_account(name),
        Refused::AccountFull(account) => account_refusal(account, name),
        Refused::Ended => expiry_refusal(pin.expires, witnessed),
        Refused::ClassFull => capacity_refusal(pin.class, name),
    }
}

/// Whose slots are counted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
enum Payer {
    Class(PinClass),
    Account([u8; 32]),
}

#[cfg(verus_keep_ghost)]
verus! {

/// `pin` is counted among the slots of `payer`.
spec fn pays(pin: HistoryPinState, payer: Payer) -> bool {
    match payer {
        Payer::Class(class) => pin.class == class,
        Payer::Account(id) => pin.account matches Some(account) && account.id@ == id@,
    }
}

/// `pin` takes a slot from a new pin that is armed with `asking`.
pub open spec fn takes_slot(pin: HistoryPinState, asking: Option<PinSettling>, witnessed: Option<WitnessedLower>) -> bool {
    !WitnessedLower::passed(pin.expires, witnessed) && !handed_over(pin.settling, asking)
}

/// How many of `pins` take a slot of `payer`.
spec fn slots(pins: Seq<HistoryPinState>, payer: Payer, asking: Option<PinSettling>, witnessed: Option<WitnessedLower>) -> nat
    decreases pins.len(),
{
    if pins.len() == 0 { 0 } else {
        slots(pins.drop_last(), payer, asking, witnessed)
            + if pays(pins.last(), payer) && takes_slot(pins.last(), asking, witnessed) { 1nat } else { 0nat }
    }
}

/// The account of `pin`, if it names one, has a slot for it beside `pins`.
spec fn account_fits(pin: HistoryPinState, pins: Seq<HistoryPinState>, witnessed: Option<WitnessedLower>) -> bool {
    pin.account matches Some(account)
        ==> slots(pins, Payer::Account(account.id), pin.settling, witnessed) + 1 <= account.quota
}

/// The class of `pin` has a slot for it beside `pins`.
spec fn class_fits(pin: HistoryPinState, pins: Seq<HistoryPinState>, limits: PinLimits, witnessed: Option<WitnessedLower>) -> bool {
    slots(pins, Payer::Class(pin.class), pin.settling, witnessed) + 1 <= limits.granted(pin.class)
}

} // verus!

/// How many of `pins` are [`charged`] to `payer` against a new pin armed with `asking`. With `asking` `None` it is the
/// occupancy that an operator's register read answers with.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == slots(pins@, payer, asking, witnessed), out <= pins@.len()))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
fn charges(pins: &[HistoryPinState], payer: Payer, asking: Option<PinSettling>, witnessed: Option<WitnessedLower>) -> usize {
    let mut count = 0;
    let mut next = 0;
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
/// `Budget.slots quota`). It is the one admission of a feed pin ([`fold_pin`]) and of a cursor enrollment ([`fold_cursor_pin`]).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> account_fits(*pin, pins@, witnessed) && !WitnessedLower::passed(pin.expires, witnessed) && class_fits(*pin, pins@, limits, witnessed),
    match out {
        Ok(()) => true,
        Err(Refused::AccountFull(account)) => pin.account == Some(account) && !account_fits(*pin, pins@, witnessed),
        Err(Refused::Ended) => WitnessedLower::passed(pin.expires, witnessed),
        Err(Refused::ClassFull) => !class_fits(*pin, pins@, limits, witnessed),
        Err(_) => false,
    },
))]
fn take_slot(
    pin: &HistoryPinState, pins: &[HistoryPinState], limits: PinLimits, witnessed: Option<WitnessedLower>,
) -> std::result::Result<(), Refused> {
    if let Some(account) = pin.account {
        let held = charges(pins, Payer::Account(account.id), pin.settling, witnessed);
        if !pin_charge::admits(held, account.quota as usize) { return Err(Refused::AccountFull(account)); }
    }
    if !pin.holds(witnessed) { return Err(Refused::Ended); }
    let held = charges(pins, Payer::Class(pin.class), pin.settling, witnessed);
    if !pin_charge::admits(held, limits.of(pin.class)) { return Err(Refused::ClassFull); }
    Ok(())
}

/// What the register holds under the name of `pin` once `pin` is recorded. `held` is the live pin of that name, and `pins` are all
/// that the register holds. A renewal needs no slot, since the hold has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    held is None ==> match out {
        Ok(new) => new == pin && account_fits(pin, pins@, witnessed) && class_fits(pin, pins@, limits, witnessed)
            && !WitnessedLower::passed(pin.expires, witnessed),
        Err(refused) => !(refused is OtherHold) && !(refused is OtherAccount)
            && !(account_fits(pin, pins@, witnessed) && class_fits(pin, pins@, limits, witnessed) && !WitnessedLower::passed(pin.expires, witnessed)),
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
fn place(
    held: Option<HistoryPinState>, pin: HistoryPinState, pins: &[HistoryPinState], limits: PinLimits, witnessed: Option<WitnessedLower>,
) -> std::result::Result<HistoryPinState, Refused> {
    let Some(held) = held else {
        return match take_slot(&pin, pins, limits, witnessed) { Ok(()) => Ok(pin), Err(refused) => Err(refused) };
    };
    let Some(new) = renewed(held, pin) else { return Err(Refused::OtherHold) };
    if keeps_account(held.account, pin.account) { Ok(new) } else { Err(Refused::OtherAccount) }
}

/// The one charge rule of the pin register: whether the held `pin` takes a slot against a new pin armed with `asking`
/// (`None` when no new pin asks, as for [`PinOccupancy::of`]). A pin charges while it holds, unless the new pin's own
/// request hands it over: the held pin is released by that request's commit and the new pin is a placement freed by its
/// refusal, so whichever way the request settles (its receipt, or its fence as a refusal) exactly one of the two survives
/// ([`settle_pin`]). A new pin armed on the request's commit takes nothing over: on a commit both would be freed, on a
/// refusal both would stay. The class budget and the account quota ([`take_slot`]) and the
/// operator's register ([`PinRegister`]) count by this rule alone. It is RTDB.Core.PinCharge `charged`:
/// a placement pays what its request's commit would leave (`placement_charge`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == takes_slot(*pin, asking, witnessed),
))]
pub fn charged(pin: &HistoryPinState, asking: Option<PinSettling>, witnessed: Option<WitnessedLower>) -> bool {
    let placement = match asking { Some(arm) => matches!(arm.on, SettlesOn::Refusal), None => false };
    let releases = match (pin.settling, asking) {
        (Some(held), Some(ask)) => held.names(&ask.request) && matches!(held.on, SettlesOn::Commit),
        _ => false,
    };
    pin_charge::charged(pin.holds(witnessed), placement, releases)
}

/// The refusal of a pin that would take its account past its quota, naming the account and the refused pin.
pub fn account_refusal(account: PinAccount, holder: &str) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::PinAccount)).code(), "Pin account full")
        .with_context("pin-account", rtdb_value::ordered_hex::hex_bytes(&account.id).into())
        .with_context("pin-quota", i64::from(account.quota).into())
        .with_context("pin", holder.into())
}

/// The quota account a capacity refusal names, if the pin register refused over an account's quota.
pub fn refused_account(refusal: &Anomaly) -> Option<[u8; 32]> {
    if !history_pin_step::refused_account_matches_limit(refusal.limit() == Some(LimitKind::PinAccount)) { return None; }
    rtdb_value::ordered_hex::parse_hex_bytes(refusal.context.get("pin-account")?.as_str()?)
}

/// What a record of a cursor pin asks of the register.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
enum CursorAsk {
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
        &&& pin.cursor_started is Some && pin.settling is None && pin.class is Read && !WitnessedLower::passed(pin.expires, witnessed)
        &&& pin.after matches Some(after) && after < position
        &&& held matches Some(held) ==> held.account == pin.account
    },
    out matches Some(CursorAsk::Enrolls) ==> pin.at == Some(position),
    out matches Some(CursorAsk::Moves) ==> pin.at matches Some(enrolled) && enrolled < position
        // It stays the enrollment that it was, with its end, and never goes back.
        && (held matches Some(held) && goes_on(held, pin) && held.at == pin.at && held.expires == pin.expires),
))]
fn cursor_asks(
    held: Option<HistoryPinState>, pin: HistoryPinState, position: u64, witnessed: Option<WitnessedLower>,
) -> Option<CursorAsk> {
    let (Some(after), Some(enrolled)) = (pin.after, pin.at) else { return None };
    let read = matches!(pin.class, PinClass::Read);
    if !history_pin_order_step::is_enrollment(pin.cursor_started.is_some(), pin.settling.is_some(), read, after, position)
        || enrolled > position || !pin.holds(witnessed)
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
    held is None ==> (out is Ok <==> account_fits(*pin, pins@, witnessed) && !WitnessedLower::passed(pin.expires, witnessed)
        && class_fits(*pin, pins@, limits, witnessed)),
    held matches Some(held) ==> (out is Ok ==> goes_on(held, *pin) && held.expires.0 <= pin.expires.0),
    held matches Some(held) ==> (out matches Err(refused) ==> refused is OtherHold),
))]
fn enroll(
    held: Option<HistoryPinState>, pin: &HistoryPinState, pins: &[HistoryPinState], limits: PinLimits, witnessed: Option<WitnessedLower>,
) -> std::result::Result<(), Refused> {
    match held {
        None => take_slot(pin, pins, limits, witnessed),
        Some(held) => if supersedes(held, *pin) { Ok(()) } else { Err(Refused::OtherHold) },
    }
}

/// Replays a cursor enrollment or a move of that same generation in the shared pin register.
pub fn fold_cursor_pin<'a>(
    name: &str, pin: HistoryPinState, pins: impl IntoIterator<Item = (&'a String, &'a HistoryPinState)>, limits: PinLimits,
    position: u64, witnessed: Option<WitnessedLower>,
) -> Result<HistoryPinState> {
    let refuse = |refused| refusal_of(refused, name, pin, witnessed);
    let (held, pins) = live_membership(name, pins, witnessed);
    match (cursor_asks(held, pin, position, witnessed), pin.cursor_started) {
        (Some(CursorAsk::Moves), _) => {}
        (Some(CursorAsk::Enrolls), Some(started)) => {
            let window = CursorPinWindow::starting(started, (pin.after != Some(0)).then_some(pin.time))?;
            if window.expires != pin.expires { return Err(refuse(Refused::OtherHold)); }
            enroll(held, &pin, &pins, limits, witnessed).map_err(refuse)?;
        }
        _ => return Err(refuse(Refused::OtherHold)),
    }
    Ok(pin)
}

/// The keeper witness below which the fold admits a new or renewed pin wherever its writer did: it lapses no pin that the
/// writer took for live, and settles no arming that the writer counted on. `fences` are those of the armings on the pin's own
/// request and of `held`, the live pin that it renews. A fence disarms a released pin, which then charges its class again.
pub fn placement_stands_until(
    expires: Timestamp, held: Option<HistoryPinState>, fences: impl IntoIterator<Item = Timestamp>,
) -> Timestamp {
    let fence = fences.into_iter().fold(None, |held, fence| Some(history_pin_bound_step::earlier_fence(held, fence.0)));
    Timestamp(pin_charge::stands_until(expires.0, held.map(|held| held.expires.0), fence))
}

/// The live pin under `name`, in any class, and every pin of the register.
fn live_membership<'a>(
    name: &str, pins: impl IntoIterator<Item = (&'a String, &'a HistoryPinState)>, witnessed: Option<WitnessedLower>,
) -> (Option<HistoryPinState>, Vec<HistoryPinState>) {
    let mut held = None;
    let mut all = Vec::new();
    for (key, pin) in pins {
        if pin.holds(witnessed) && key.as_str() == name { held = Some(*pin); }
        all.push(*pin);
    }
    (held, all)
}

/// The refusal of a pin that the witness has passed, or whose end `expires` another witness has. It names the earliest end that
/// is admitted now.
pub fn expiry_refusal(expires: Timestamp, witnessed: Option<WitnessedLower>) -> Anomaly {
    Anomaly::from_code(PIN_EXPIRY, "The pin would expire before it is held").with_remedy(later_end(expires, witnessed))
}

fn later_end(refused: Timestamp, witnessed: Option<WitnessedLower>) -> Remedy {
    Remedy::PinEndTooEarly { earliest: Timestamp(pin_charge::earliest_end(refused.0, witnessed.map(WitnessedLower::as_micros))) }
}

const LATEST_UNTIL: &str = "latest-until";

/// The refusal of a pin, with the latest end that can be admitted.
pub fn with_latest_until(refusal: Anomaly, latest: Timestamp) -> Anomaly { refusal.with_context(LATEST_UNTIL, latest.0.into()) }

/// The latest end of a pin that the refusal says can be admitted.
pub fn latest_until(refusal: &Anomaly) -> Option<Timestamp> {
    refusal.context.get(LATEST_UNTIL)?.as_i64().map(Timestamp)
}

/// The earliest end that the refusal of a pin says would be admitted, if it refused the pin for ending too early.
pub fn earliest_until(refusal: &Anomaly) -> Option<Timestamp> {
    match refusal.remedy()? {
        Remedy::PinEndTooEarly { earliest } => Some(earliest),
        _ => None,
    }
}

/// The refusal of a full register class, naming the class and the holder whose new pin it refuses.
pub fn capacity_refusal(class: PinClass, holder: &str) -> Anomaly {
    class_refusal(class).with_context("pin", holder.into())
}

/// A recovered register has no requesting holder.
pub fn class_refusal(class: PinClass) -> Anomaly {
    let limit = class.limit();
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::LimitExceeded(limit)).code(), "Pin class full")
        .with_context("pin-class", class.name().into())
}

/// Refuses a late acquire for a pin token whose release already folded (out-of-order `[close, acquire]`).
pub fn closed_refusal(name: &str) -> Anomaly {
    Anomaly::from_code(CONFLICT, "The pin was already closed").with_context("pin", name.into())
}

/// Refuses a late placement armed on a request whose refusal fence is already active.
pub fn refused_request_refusal(name: &str) -> Anomaly {
    Anomaly::from_code(CONFLICT, "The pin's settling request was already refused").with_context("pin", name.into())
}

/// A late placement can add evidence to exactly one existing fence.
/// It cannot install a pin, settle an unrelated request or create a missing fence.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PinExpiry {
    Closed { name: String, expires: Timestamp },
    Refused { request: [u8; 32], expires: Timestamp },
}

impl PinExpiry {
    /// Apply a strict extension to a surviving fence. A stale record must not
    /// bring a lapsed fence back to life, even when replaying after restart.
    pub fn apply<'a>(
        self, closed: &mut ClosedPins, lo: Option<WitnessedLower>,
        refused: impl FnOnce(&[u8; 32]) -> Option<&'a mut Timestamp>,
    ) -> bool {
        match self {
            Self::Closed { name, expires } => closed.extend_tombstone(&name, expires, lo),
            Self::Refused { request, expires } => refused(&request).is_some_and(|end| extend_refusal(end, expires, lo)),
        }
    }
}

/// Moves the end of the fence of a refused request, and answers whether it did.
fn extend_refusal(end: &mut Timestamp, expires: Timestamp, lo: Option<WitnessedLower>) -> bool {
    let holds = !rtdb_domain::lapse::lapsed(*end, lo);
    if !history_pin_w29_step::extends_fence(holds, Some(end.0), expires.0) { return false; }
    *end = expires;
    true
}

/// The conflict can be answered only after its evidence is durable.
/// A record must precede both the old fence's expiry and any requested arm fence.
pub struct PinRejection {
    pub answer: Anomaly,
    pub record: Option<PinExpiry>,
    pub before: Option<Timestamp>,
}

/// Early closes shared by both pin registers. Only a genuinely new name can displace a survivor.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClosedPins(imbl::OrdMap<String, Option<Timestamp>>);

impl ClosedPins {
    /// Snapshot decoding checks duplicate names before handing over the map.
    pub fn restore(entries: imbl::OrdMap<String, Option<Timestamp>>) -> Option<Self> {
        pin_charge::fits_capacity(entries.len(), MAX_CLOSED_PINS).then_some(Self(entries))
    }

    pub fn entries(&self) -> impl Iterator<Item = (&String, &Option<Timestamp>)> {
        self.0.iter()
    }

    pub fn holds(&self, name: &str, lo: Option<WitnessedLower>) -> bool {
        history_pin_rule_step::is_closed(self.0.get(name).map(|until| closed_pin_holds(*until, lo)))
    }

    /// One judgment for hosted and local admission. A closed name takes
    /// precedence over a refused request. Equal and shorter repeats write nothing.
    pub fn rejection(
        &self, name: &str, expires: Timestamp, settling: Option<PinSettling>, lo: Option<WitnessedLower>,
        refused: impl FnOnce(&[u8; 32]) -> Option<Timestamp>,
    ) -> Result<Option<PinRejection>> {
        check_arm(settling, lo)?;
        if let Some(&known) = self.0.get(name).filter(|known| closed_pin_holds(**known, lo)) {
            return Ok(Some(closed_rejection(name, known, expires, settling)));
        }
        Ok(settling.and_then(|arm| refused_rejection(name, arm, refused(&arm.request), expires, lo)))
    }

    /// Moves the end of the tombstone of `name`, and answers whether it did. An end that the witness has passed takes it out.
    fn extend_tombstone(&mut self, name: &str, expires: Timestamp, lo: Option<WitnessedLower>) -> bool {
        let Some(end) = self.0.get_mut(name) else { return false };
        let known = end.map(|known| known.0);
        if !history_pin_w29_step::extends_fence(closed_pin_holds(*end, lo), known, expires.0) { return false; }
        *end = Some(expires);
        if rtdb_domain::lapse::lapsed(expires, lo) { self.0.remove(name); }
        true
    }

    pub fn prune(&mut self, lo: Option<WitnessedLower>) {
        if !history_pin_step::closed_pins_prune_needed(lo.is_some()) { return; }
        let Some(lo) = lo else { return };
        let expired: Vec<_> = self.0.iter()
            .filter(|(_, until)| !closed_pin_holds(**until, Some(lo)))
            .map(|(name, _)| name.clone()).collect();
        for name in expired {
            self.0.remove(&name);
        }
    }

    pub fn close(&mut self, name: &str, lo: Option<WitnessedLower>) {
        self.record(name, None, lo);
    }

    /// A rejected placement supplies expiry evidence without taking a slot.
    pub fn rejects(&mut self, name: &str, expires: Timestamp, lo: Option<WitnessedLower>) -> bool {
        if !history_pin_step::closed_pin_rejects_held(self.holds(name, lo)) {
            return false;
        }
        self.record(name, Some(expires), lo);
        true
    }

    fn record(&mut self, name: &str, observed: Option<Timestamp>, lo: Option<WitnessedLower>) {
        self.prune(lo);
        let until = if let Some(existing) = self.0.get(name) {
            merge_closed_until(*existing, observed)
        } else {
            if let Some(victim) = closed_victim(self.0.iter()).map(str::to_owned) {
                self.0.remove(&victim);
            }
            observed
        };
        self.0.insert(name.to_owned(), until);
    }
}

/// The rejection of a placement of a closed name. `known` is the end of its tombstone, if it has one.
fn closed_rejection(name: &str, known: Option<Timestamp>, expires: Timestamp, settling: Option<PinSettling>) -> PinRejection {
    let known = known.map(|end| end.0);
    PinRejection {
        answer: closed_refusal(name),
        record: history_pin_w29_step::outlasts(known, expires.0).then(|| PinExpiry::Closed { name: name.to_owned(), expires }),
        before: history_pin_w29_step::earliest_end(known, settling.map(|arm| arm.fence.0)).map(Timestamp),
    }
}

/// The rejection of a placement whose own request was refused, while the fence of that refusal holds.
fn refused_rejection(
    name: &str, arm: PinSettling, end: Option<Timestamp>, expires: Timestamp, lo: Option<WitnessedLower>,
) -> Option<PinRejection> {
    let end = end.filter(|end| history_pin_rule_step::pin_feed_refused_check(
        arm.on == SettlesOn::Refusal, !rtdb_domain::lapse::lapsed(*end, lo),
    ))?;
    Some(PinRejection {
        answer: refused_request_refusal(name),
        record: history_pin_w29_step::outlasts(Some(end.0), expires.0)
            .then_some(PinExpiry::Refused { request: arm.request, expires }),
        before: history_pin_w29_step::earliest_end(Some(end.0), Some(arm.fence.0)).map(Timestamp),
    })
}

/// Whether a closed-pin tombstone with optional witnessed expiry `until` still holds at `witnessed_lo`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (until matches Some(end) ==> !WitnessedLower::passed(end, witnessed_lo))))]
fn closed_pin_holds(until: Option<Timestamp>, witnessed_lo: Option<WitnessedLower>) -> bool {
    match until { Some(until) => !rtdb_domain::lapse::lapsed(until, witnessed_lo), None => true }
}

/// Merges a closed-pin tombstone's existing expiry with a newly observed expiry (from a rejected late acquire or repeat close).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    // It lasts to the later of the ends that are known, and to no other one.
    existing matches Some(end) ==> out is Some && end.0 <= out->Some_0.0,
    observed matches Some(end) ==> out is Some && end.0 <= out->Some_0.0,
    out == existing || out == observed,
))]
fn merge_closed_until(existing: Option<Timestamp>, observed: Option<Timestamp>) -> Option<Timestamp> {
    match (existing, observed) {
        (Some(a), Some(b)) => Some(if a.0 < b.0 { b } else { a }),
        (Some(a), None) => Some(a),
        (None, b) => b,
    }
}

/// The tombstone a new closed-pin tombstone evicts, if any: none while the map admits one more under
/// [`MAX_CLOSED_PINS`] (`Budget.slots MAX_CLOSED_PINS`, [`count_admits_one`]), else the deterministic victim
/// (`closed_eviction_victim`). The one admission of the durable fold's and the embedded register's tombstone maps.
fn closed_victim<'a, I>(closed: I) -> Option<&'a str>
where
    I: ExactSizeIterator<Item = (&'a String, &'a Option<Timestamp>)>,
{
    if history_pin_step::closed_victim_needed(count_admits_one(closed.len(), MAX_CLOSED_PINS)) {
        closed_eviction_victim(closed)
    } else {
        None
    }
}

/// Deterministic eviction victim of a full closed-pin tombstone map: prefers the earliest bounded expiry
/// (`Some(until)`), then deterministic key order.
fn closed_eviction_victim<'a>(closed: impl IntoIterator<Item = (&'a String, &'a Option<Timestamp>)>) -> Option<&'a str> {
    closed
        .into_iter()
        .min_by(|(ka, ua), (kb, ub)| {
            let first = history_pin_step::closed_eviction_prefers_first(
                ua.is_none(),
                history_pin_slot_step::tombstone_end(ua.map(|until| until.0)),
                ub.is_none(),
                history_pin_slot_step::tombstone_end(ub.map(|until| until.0)),
                ka < kb,
            );
            history_pin_slot_step::victim_order(history_pin_rule_step::is_one_tombstone(ka == kb, ua == ub), first)
        })
        .map(|(key, _)| key.as_str())
}

/// The register class a capacity refusal names, if it came from the pin register.
pub fn refused_class(refusal: &Anomaly) -> Option<PinClass> {
    PinClass::from_limit(refusal.limit()?)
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

/// The typed data-plane hold request, before binding it to an authenticated principal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FeedPinRequest {
    pub database: DatabaseId,
    pub client_id: u64,
    pub after: Version,
    pub until: Timestamp,
    pub class: PinClass,
}

/// The history register name of a client's hold under its authenticated principal.
pub fn feed_pin_name(principal: &[u8], pin_id: u64) -> String {
    use history_pin_slot_step::{hex_digit, lower_half, upper_half};
    use sha2::{Digest, Sha256};

    let mut name = Sha256::new();
    name.update(b"rtdb.adapter.v1.hold\0");
    name.update(principal);
    name.update(b"\0");
    name.update(pin_id.to_be_bytes());
    name.finalize().iter().flat_map(|byte| [hex_digit(upper_half(*byte)), hex_digit(lower_half(*byte))]).map(char::from).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    const ONE_EACH: PinLimits = PinLimits { read: 1, durable: 1, system: 1 };

    fn at_least(time: Timestamp) -> Option<WitnessedLower> { Some(WitnessedLower::from_persisted_widened(time)) }

    #[test]
    fn a_window_refusal_names_the_earliest_end_only_to_a_pin_that_ends_too_early() {
        let pin = |expires| HistoryPinState {
            time: Timestamp(10), expires: Timestamp(expires), at: None, after: None, cursor_started: None, class: PinClass::Read, settling: None, account: None,
        };
        let refused = |expires, witnessed: Option<i64>| {
            let refusal = check_window(pin(expires), witnessed.and_then(|lo| at_least(Timestamp(lo)))).unwrap_err();
            assert_eq!(refusal.code, OUT_OF_WINDOW);
            earliest_until(&refusal)
        };
        assert_eq!(refused(10, None), Some(Timestamp(11)));
        assert_eq!(refused(9, Some(30)), Some(Timestamp(31)));
        assert_eq!(refused(i64::MAX, Some(30)), None);
        assert!(check_window(pin(11), None).is_ok());
    }

    #[test]
    fn the_refusal_of_a_late_pin_never_names_an_end_that_was_refused() {
        for (expires, witnessed, earliest) in [
            (20, Some(20), 21), (20, Some(50), 51), (20, Some(5), 21), (20, None, 21), (i64::MAX, Some(5), i64::MAX),
        ] {
            assert_eq!(earliest_until(&expiry_refusal(Timestamp(expires), witnessed.and_then(|lo| at_least(Timestamp(lo))))), Some(Timestamp(earliest)));
        }
    }

    #[test]
    fn the_pin_membership_total_counts_live_keys_once_at_the_ordered_witness() {
        let held = HistoryPinState { time: Timestamp(10), expires: Timestamp(20), at: Some(3), after: None, cursor_started: None, class: PinClass::Read, settling: None, account: None };
        let pins = BTreeMap::from([(String::from("first"), held)]);
        let new = HistoryPinState { expires: Timestamp(30), at: Some(4), ..held };
        let full = fold_pin("second", new, &pins, ONE_EACH, at_least(Timestamp(19))).unwrap_err();
        assert_eq!(full.limit(), Some(LimitKind::PinRead));
        assert_eq!(refused_class(&full), Some(PinClass::Read));
        assert_eq!(full.context.get("pin").and_then(|pin| pin.as_str()), Some("second"), "the refusal names the requesting holder");
        assert_eq!(full.context.len(), 2, "the refusal discloses no other holder and no count");
        assert_eq!(fold_pin("first", new, &pins, ONE_EACH, at_least(Timestamp(19))).unwrap().at, held.at);
        assert_eq!(fold_pin("first", new, &pins, ONE_EACH, at_least(Timestamp(20))).unwrap(), new);
        assert_eq!(fold_pin("second", new, &pins, ONE_EACH, at_least(Timestamp(20))).unwrap(), new);
        let late = fold_pin("second", held, &pins, ONE_EACH, at_least(Timestamp(20))).unwrap_err();
        assert_eq!((late.code.clone(), earliest_until(&late)), (PIN_EXPIRY, Some(Timestamp(21))));
        assert!(fold_pin("second", HistoryPinState { expires: Timestamp(21), ..held }, &pins, ONE_EACH, at_least(Timestamp(20))).is_ok());

        let started = Timestamp(19);
        let window = CursorPinWindow::starting(started, Some(held.time)).unwrap();
        let enrollment = HistoryPinState {
            expires: window.expires, at: Some(4), after: Some(2), cursor_started: Some(started), ..held
        };
        assert_eq!(fold_cursor_pin("cursor", enrollment, &pins, ONE_EACH, 4, Some(started)).unwrap_err().kind, full.kind);
        assert_eq!(fold_cursor_pin("cursor", enrollment, &pins, ONE_EACH, 4, at_least(Timestamp(20))).unwrap(), enrollment);
        let durable_enrollment = HistoryPinState { class: PinClass::Durable, ..enrollment };
        assert_eq!(fold_cursor_pin("cursor", durable_enrollment, &pins, ONE_EACH, 4, at_least(Timestamp(20))).unwrap_err().code, CONFLICT,
            "a cursor enrollment is always a read hold");

        let census = PinAccount::of(b"census", 1);
        let charged = HistoryPinState { account: Some(census), ..enrollment };
        let wide = PinLimits { read: 8, durable: 8, system: 8 };
        let enrolled = BTreeMap::from([(String::from("cursor"), fold_cursor_pin("cursor", charged, &pins, wide, 4, at_least(Timestamp(20))).unwrap())]);
        let refused = fold_cursor_pin("another cursor", charged, &enrolled, wide, 4, at_least(Timestamp(20))).unwrap_err();
        assert_eq!(refused_account(&refused), Some(census.id), "a cursor enrollment is charged to its account, as a feed pin is");
    }

    #[test]
    fn a_pin_is_settled_by_its_own_requests_receipt_and_by_no_holder_message() {
        let request = settling_key(b"append");
        let other = settling_key(b"another append");
        let pin = |on| HistoryPinState {
            time: Timestamp(10), expires: Timestamp(100), at: Some(3), after: None, cursor_started: None, class: PinClass::Durable,
            settling: Some(PinSettling { request, on, fence: Timestamp(50) }), account: None,
        };
        let placement = pin(SettlesOn::Refusal);
        assert_eq!(settle_pin(placement, &request, false), None, "a refused append frees the placement it carried");
        assert_eq!(settle_pin(placement, &request, true), Some(HistoryPinState { settling: None, account: None, ..placement }),
            "an applied append records it: it holds until a later settlement or its expiry");
        assert_eq!(settle_pin(placement, &other, false), Some(placement), "another request's receipt settles nothing");
        let release = pin(SettlesOn::Commit);
        assert_eq!(settle_pin(release, &request, true), None, "the append that releases a recorded pin frees it");
        assert_eq!(settle_pin(release, &request, false), Some(HistoryPinState { settling: None, account: None, ..release }));
        let unarmed = HistoryPinState { settling: None, account: None, ..placement };
        assert_eq!(settle_pin(unarmed, &request, false), Some(unarmed));
        let renewed = fold_pin("p", HistoryPinState { expires: Timestamp(200), settling: None, account: None, ..placement },
            &BTreeMap::from([(String::from("p"), placement)]), ONE_EACH, None).unwrap();
        assert_eq!(renewed.settling, placement.settling, "a renewal that arms nothing keeps the arming");
        let recorded = BTreeMap::from([(String::from("p"), unarmed)]);
        let duplicate = fold_pin("p", placement, &recorded, ONE_EACH, None).unwrap();
        assert_eq!(duplicate.settling, None, "a late duplicate placement never re-arms a pin its request's receipt recorded");
        let released = fold_pin("p", release, &recorded, ONE_EACH, None).unwrap();
        assert_eq!(released.settling, release.settling, "a recorded pin may be armed on the request that releases it");
        let other = PinSettling { request: other, on: SettlesOn::Commit, fence: Timestamp(60) };
        let first = fold_pin("p", HistoryPinState { settling: Some(other), ..placement }, &BTreeMap::from([(String::from("p"), placement)]),
            ONE_EACH, None).unwrap();
        assert_eq!(first.settling, placement.settling, "a second request never re-arms a pin armed on the first");
        assert_eq!(SettlesOn::from_number(SettlesOn::Commit.number()).unwrap(), SettlesOn::Commit);
        assert!(SettlesOn::from_number(0).is_err());
    }

    #[test]
    fn an_armed_pin_waits_only_until_its_requests_fence() {
        let armed = PinSettling { request: settling_key(b"append"), on: SettlesOn::Refusal, fence: Timestamp(50) };
        assert!(!past_fence(armed, None));
        assert!(!past_fence(armed, at_least(Timestamp(49))), "below the fence the request may still be ordered");
        assert!(past_fence(armed, at_least(Timestamp(50))), "at the fence no grant orders it");
        assert!(within_arm_fence(Some(Timestamp(50)), armed));
        assert!(!within_arm_fence(Some(Timestamp(51)), armed), "a window past the fence could be granted after it");
        assert!(!within_arm_fence(None, armed), "an unbounded request is never within a fence");
        let pin = HistoryPinState {
            time: Timestamp(10), expires: Timestamp(100), at: Some(3), after: None, cursor_started: None, class: PinClass::Durable,
            settling: Some(armed), account: None,
        };
        assert!(check_arm(pin.settling, at_least(Timestamp(49))).is_ok());
        assert_eq!(check_arm(pin.settling, at_least(Timestamp(50))).unwrap_err().code, OUT_OF_WINDOW, "an arming on a passed fence is refused");
        assert!(check_arm(None, at_least(Timestamp(99))).is_ok());
    }

    /// `Budget.quotas_compose` over the read class: readers composed as accounts whose quotas sum within the class are
    /// never refused by the class, whatever order their holds arrive in, and a reader past its own quota is refused by
    /// its account. The countermodel is the unaccounted history (`restore_erasure_dst`): one more reader hold than the
    /// class holds is refused by the class, at whichever holder arrives last.
    #[test]
    fn readers_within_quotas_that_fit_the_read_class_are_never_refused_by_the_class() {
        let limits = PinLimits { read: 8, durable: 1, system: 1 };
        let accounts = [PinAccount::of(b"census", 3), PinAccount::of(b"query", 4), PinAccount::of(b"cursor", 1)];
        assert!(rtdb_value::budget::count_admits(0, accounts.iter().map(|a| a.quota as usize).sum(), limits.read),
            "the installed quotas fit the class");
        let hold = |account| HistoryPinState {
            time: Timestamp(10), expires: Timestamp(100), at: None, after: None, cursor_started: None, class: PinClass::Read,
            settling: None, account: Some(account),
        };
        let mut held = BTreeMap::new();
        for step in 0..32 {
            let account = accounts[(step * 5) % accounts.len()];
            let name = format!("hold-{step}");
            match fold_pin(&name, hold(account), &held, limits, None) {
                Ok(pin) => { held.insert(name, pin); }
                Err(refusal) => {
                    assert_eq!(refused_account(&refusal), Some(account.id), "only an account's own quota refuses it");
                    assert_eq!(refused_class(&refusal), None, "the class never refuses a reader within its quota");
                }
            }
        }
        assert_eq!(held.len(), 8, "every quota filled, and the class with it");

        let unaccounted = |_| HistoryPinState { account: None, ..hold(accounts[0]) };
        let mut held = BTreeMap::new();
        for step in 0..8 {
            held.insert(format!("hold-{step}"), fold_pin(&format!("hold-{step}"), unaccounted(step), &held, limits, None).unwrap());
        }
        let refused = fold_pin("hold-8", unaccounted(8), &held, limits, None).unwrap_err();
        assert_eq!(refused_class(&refused), Some(PinClass::Read), "unaccounted readers meet the class as the backstop");
    }

    #[test]
    fn an_account_holds_at_most_its_quota_and_a_replacement_in_one_request_takes_its_slot_over() {
        let table = PinAccount::of(b"orders", 1);
        let request = settling_key(b"append");
        let pin = |settling| HistoryPinState {
            time: Timestamp(10), expires: Timestamp(100), at: Some(3), after: None, cursor_started: None, class: PinClass::Durable,
            settling, account: Some(table),
        };
        let held = BTreeMap::from([(String::from("old"), pin(None))]);
        let refused = fold_pin("new", pin(None), &held, PinLimits { read: 8, durable: 8, system: 8 }, None).unwrap_err();
        assert_eq!(refused_account(&refused), Some(table.id), "the refusal names the account, not the class");
        assert_eq!(refused_class(&refused), None);
        let other = HistoryPinState { account: Some(PinAccount::of(b"invoices", 1)), ..pin(None) };
        assert!(fold_pin("new", other, &held, PinLimits { read: 8, durable: 8, system: 8 }, None).is_ok(), "accounts never share a quota");

        let released = BTreeMap::from([(String::from("old"), pin(Some(PinSettling { request, on: SettlesOn::Commit, fence: Timestamp(50) })))]);
        let placement = pin(Some(PinSettling { request, on: SettlesOn::Refusal, fence: Timestamp(50) }));
        assert!(fold_pin("new", placement, &released, PinLimits { read: 8, durable: 8, system: 8 }, None).is_ok(),
            "the request that releases the account's pin may place its replacement");
        for committed in [false, true] {
            let survivor = if committed { placement } else { released["old"] };
            let recorded = settle_pin(survivor, &request, committed).unwrap();
            assert_eq!(recorded, pin(None));
            let live = BTreeMap::from([(String::from("survivor"), recorded)]);
            let refused = fold_pin("another", pin(None), &live, PinLimits { read: 8, durable: 8, system: 8 }, None).unwrap_err();
            assert_eq!(refused_account(&refused), Some(table.id), "the surviving pin still fills the quota");
        }
        let elsewhere = pin(Some(PinSettling { request: settling_key(b"other"), on: SettlesOn::Refusal, fence: Timestamp(50) }));
        assert!(fold_pin("new", elsewhere, &released, PinLimits { read: 8, durable: 8, system: 8 }, None).is_err());
        let released_too = pin(Some(PinSettling { request, on: SettlesOn::Commit, fence: Timestamp(50) }));
        assert!(fold_pin("new", released_too, &released, PinLimits { read: 8, durable: 8, system: 8 }, None).is_err(),
            "a new pin the same commit also frees takes nothing over: a refusal would leave both");
        assert_eq!(charges(&[released["old"]], Payer::Account(table.id), None, None), 1, "the account's occupancy counts every holding pin");
        let asked = [
            PinAccountAsked { holder: b"orders".to_vec(), account: table },
            PinAccountAsked { holder: b"invoices".to_vec(), account: PinAccount::of(b"invoices", 3) },
        ];
        let register = PinRegister::read(PinLimits { read: 8, durable: 8, system: 8 }, &released, &asked, None);
        assert_eq!(register.accounts, vec![
            PinAccountOccupancy { holder: b"orders".to_vec(), quota: 1, live: 1 },
            PinAccountOccupancy { holder: b"invoices".to_vec(), quota: 3, live: 0 },
        ], "the register reads each asked account, in the order asked, by the same charge the quota is judged by");
        assert_eq!(register.occupancy.durable, 1);
        let expired = BTreeMap::from([(String::from("old"), HistoryPinState { expires: Timestamp(20), ..pin(None) })]);
        assert!(fold_pin("new", pin(None), &expired, PinLimits { read: 8, durable: 8, system: 8 }, at_least(Timestamp(20))).is_ok(),
            "an expired pin charges nothing");
    }

    /// One charge rule for the class and the account: a replacement within one request takes the class's slot over as it
    /// takes the account's, and the operator's register counts every holding pin.
    #[test]
    fn a_replacement_in_one_request_takes_its_class_slot_over_and_exactly_one_pin_survives_settlement() {
        let request = settling_key(b"append");
        let pin = |settling| HistoryPinState {
            time: Timestamp(10), expires: Timestamp(100), at: Some(3), after: None, cursor_started: None, class: PinClass::Durable,
            settling, account: None,
        };
        let old = pin(Some(PinSettling { request, on: SettlesOn::Commit, fence: Timestamp(50) }));
        let full = BTreeMap::from([(String::from("old"), old)]);
        let placement = pin(Some(PinSettling { request, on: SettlesOn::Refusal, fence: Timestamp(50) }));
        assert_eq!(fold_pin("new", placement, &full, ONE_EACH, None).unwrap(), placement, "the full class hands its slot over");
        let unarmed = fold_pin("new", pin(None), &full, ONE_EACH, None).unwrap_err();
        assert_eq!(refused_class(&unarmed), Some(PinClass::Durable));
        let commit_armed = pin(Some(PinSettling { request, on: SettlesOn::Commit, fence: Timestamp(50) }));
        assert_eq!(refused_class(&fold_pin("new", commit_armed, &full, ONE_EACH, None).unwrap_err()), Some(PinClass::Durable));
        for committed in [true, false] {
            let survivors = [settle_pin(old, &request, committed), settle_pin(placement, &request, committed)];
            assert_eq!(survivors.iter().flatten().count(), 1, "exactly one of the two survives either receipt");
        }
        let both = BTreeMap::from([(String::from("old"), old), (String::from("new"), placement)]);
        assert_eq!(PinOccupancy::of(both.values(), None).durable, 2, "until the request settles the register shows both");
    }

    #[test]
    fn system_holds_and_application_pins_never_take_each_others_slots() {
        let version = HistoryPinState { time: Timestamp(10), expires: Timestamp(100), at: Some(3), after: None, cursor_started: None, class: PinClass::Durable, settling: None, account: None };
        let reservation = HistoryPinState { class: PinClass::System, at: Some(4), ..version };
        let full_durable = BTreeMap::from([(String::from("version"), version)]);
        assert_eq!(fold_pin("fork", reservation, &full_durable, ONE_EACH, None).unwrap(), reservation, "application pins leave the system reserve whole");
        let full_system = BTreeMap::from([(String::from("fork"), reservation)]);
        assert_eq!(fold_pin("version", version, &full_system, ONE_EACH, None).unwrap(), version, "system holds never take an application pin's slot");
        let refused = fold_pin("copy", HistoryPinState { at: Some(5), ..reservation }, &full_system, ONE_EACH, None).unwrap_err();
        assert_eq!(refused_class(&refused), Some(PinClass::System));
        assert_eq!(fold_pin("fork", HistoryPinState { class: PinClass::Durable, ..reservation }, &full_system, ONE_EACH, None).unwrap_err().code, CONFLICT);
    }

    #[test]
    fn a_full_class_never_takes_or_refuses_for_the_other_class() {
        let durable = HistoryPinState { time: Timestamp(10), expires: Timestamp(100), at: Some(3), after: None, cursor_started: None, class: PinClass::Durable, settling: None, account: None };
        let read = HistoryPinState { class: PinClass::Read, at: Some(4), ..durable };
        let full_durable = BTreeMap::from([(String::from("version"), durable)]);
        assert_eq!(fold_pin("census", read, &full_durable, ONE_EACH, None).unwrap(), read, "durable pins leave the read headroom whole");
        let refused = fold_pin("another-version", HistoryPinState { at: Some(5), ..durable }, &full_durable, ONE_EACH, None).unwrap_err();
        assert_eq!(refused_class(&refused), Some(PinClass::Durable));
        assert_eq!(refused.context.get("pin").and_then(|pin| pin.as_str()), Some("another-version"));

        let full_read = BTreeMap::from([(String::from("census"), read)]);
        assert_eq!(fold_pin("version", durable, &full_read, ONE_EACH, None).unwrap(), durable);
        assert_eq!(fold_pin("census", HistoryPinState { class: PinClass::Durable, ..read }, &full_read, ONE_EACH, None).unwrap_err().code, CONFLICT,
            "a live key keeps the class that admitted it");

        let both = BTreeMap::from([(String::from("census"), read), (String::from("version"), durable)]);
        assert_eq!(PinOccupancy::of(both.values(), None), PinOccupancy { read: 1, durable: 1, system: 0 });
        let register = PinRegister { limits: DEFAULT_PIN_LIMITS, occupancy: PinOccupancy::of(both.values(), None), accounts: Vec::new(), holding: None };
        assert_eq!((register.free(PinClass::Read), register.free(PinClass::Durable), register.free(PinClass::System)),
            (DEFAULT_PIN_LIMITS.read - 1, DEFAULT_PIN_LIMITS.durable - 1, DEFAULT_PIN_LIMITS.system));
        assert_eq!(PinRegister { limits: ONE_EACH, occupancy: PinOccupancy { read: 1, durable: 1, system: 0 }, accounts: Vec::new(), holding: None }.free(PinClass::Durable), 0);
        assert_eq!(PinOccupancy::of(both.values(), at_least(Timestamp(100))), PinOccupancy::default());
    }

    #[test]
    fn the_register_names_the_oldest_live_pin_and_counts_them_all() {
        let pin = |time, expires| HistoryPinState { time: Timestamp(time), expires: Timestamp(expires), at: Some(3), after: None, cursor_started: None, class: PinClass::Read, settling: None, account: None };
        let pins = BTreeMap::from([(String::from("a"), pin(30, 200)), (String::from("b"), pin(10, 100)), (String::from("c"), pin(20, 200))]);
        let holding = |witnessed| PinRegister::read(DEFAULT_PIN_LIMITS, &pins, &[], witnessed).holding;
        assert_eq!(holding(None), Some(HoldingPins { name: "b".into(), time: Timestamp(10), expires: Timestamp(100), pins: 3 }));
        assert_eq!(holding(at_least(Timestamp(100))), Some(HoldingPins { name: "c".into(), time: Timestamp(20), expires: Timestamp(200), pins: 2 }), "a lapsed pin holds nothing");
        assert_eq!(holding(at_least(Timestamp(200))), None);
        let one = pin(10, 100);
        assert_eq!(HoldingPins::of([(7, &String::from("late"), one), (5, &String::from("low"), pin(40, 100))]).unwrap().name, "low", "the version decides before the time");
    }

    #[test]
    fn a_class_number_round_trips_and_no_class_is_refused() {
        for class in [PinClass::Read, PinClass::Durable, PinClass::System] {
            assert_eq!(PinClass::from_number(class.number()).unwrap(), class);
        }
        assert!(PinClass::from_number(0).is_err());
        assert!(PinClass::from_number(4).is_err());
    }

    #[test]
    fn feed_pin_renewal_preserves_its_cursor_and_never_shortens_expiry() {
        let pin = HistoryPinState { time: Timestamp(10), expires: Timestamp(20), at: Some(3), after: Some(2), cursor_started: None, class: PinClass::Read, settling: None, account: None };
        let renew = |after, until, class| feed_renewal("feed", pin, after, Timestamp(until), class, PinTerms::default(), None);
        assert_eq!(renew(2, 19, PinClass::Read).unwrap(), None);
        assert_eq!(renew(2, 10, PinClass::Read).unwrap_err().code, OUT_OF_WINDOW);
        let at = at_least(Timestamp(17));
        let repeat = |end| feed_renewal("feed", pin, 2, Timestamp(end), pin.class, PinTerms::default(), at);
        assert_eq!(repeat(17).unwrap_err().code, PIN_EXPIRY);
        assert_eq!(repeat(18).unwrap(), None);
        assert_eq!(renew(3, 10, PinClass::Read).unwrap_err().code, CONFLICT);
        assert_eq!(renew(2, 21, PinClass::Read).unwrap(), Some(Timestamp(21)));
        assert_eq!(renew(3, 21, PinClass::Read).unwrap_err().code, CONFLICT);
        assert_eq!(renew(2, 21, PinClass::Durable).unwrap_err().code, CONFLICT);
        assert!(pin.holds(at_least(Timestamp(19))));
        assert!(!pin.holds(at_least(Timestamp(20))));
    }

    #[test]
    fn renewal_cannot_move_a_pin_into_a_full_account() {
        let full = PinAccount::of(b"orders", 1);
        let pin = HistoryPinState {
            time: Timestamp(10), expires: Timestamp(30), at: Some(3), after: Some(2), cursor_started: None,
            class: PinClass::Durable, settling: None, account: Some(full),
        };
        let release = PinSettling { request: settling_key(b"replace"), on: SettlesOn::Commit, fence: Timestamp(25) };
        for account in [None, Some(PinAccount::of(b"invoices", 1))] {
            let held = HistoryPinState { account, ..pin };
            let live = BTreeMap::from([(String::from("full"), pin), (String::from("held"), held)]);
            let terms = PinTerms { account: Some(full), settling: Some(release) };
            assert_eq!(feed_renewal("held", held, 2, Timestamp(30), held.class, terms, None).unwrap_err().code, CONFLICT);
            assert_eq!(fold_pin("held", pin, &live, DEFAULT_PIN_LIMITS, None).unwrap_err().code, CONFLICT);
            let terms = PinTerms { account: None, ..terms };
            assert_eq!(feed_renewal("held", held, 2, Timestamp(20), held.class, terms, None).unwrap(), Some(held.expires));
            // The new arming preserves expiry 30 but may only be ordered before 20.
            let requested = Timestamp(20);
            assert_eq!(placement_stands_until(requested, Some(held), [release.fence]), requested);
            assert_eq!(feed_renewal("held", held, 2, requested, held.class, terms, at_least(requested)).unwrap_err().code, PIN_EXPIRY);
            let armed = HistoryPinState { account: None, settling: Some(release), ..held };
            assert_eq!(fold_pin("held", armed, &live, DEFAULT_PIN_LIMITS, None).unwrap(), HistoryPinState { account, ..armed });
        }
    }

    #[test]
    fn cursor_expiry_uses_the_earliest_exact_cap_and_never_clamps_it() {
        let lifetime = i64::try_from(CURSOR_PIN_MAX_LIFETIME.as_micros()).unwrap();
        let history = i64::try_from(MAX_HISTORY_WINDOW.as_micros()).unwrap();
        let last = Timestamp(i64::MAX);
        let start = Timestamp(last.0 - lifetime);
        assert_eq!(CursorPinWindow::starting(start, Some(start)).unwrap().expires, last);
        let later = Timestamp(start.0 + 1);
        assert_eq!(CursorPinWindow::starting(later, None).unwrap_err().code, OUT_OF_WINDOW);
        assert_eq!(CursorPinWindow::starting(later, Some(later)).unwrap_err().code, OUT_OF_WINDOW);
        let cut = Timestamp(last.0 - history - 1);
        assert_eq!(CursorPinWindow::starting(later, Some(cut)).unwrap().expires, Timestamp(last.0 - 1));
    }

    #[test]
    fn cursor_pin_starting_for_rejects_enrollment_whose_warning_is_already_passed_by_upper_bound() {
        let started = Timestamp(10_000_000);
        let (lower, upper) = (WitnessedLower::from_persisted_widened(started), WitnessedUpper::from_widened);
        let bounds = rtdb_domain::lapse::ClockBounds::DEFAULT;
        let ok = CursorPinWindow::starting_for(lower, upper(Timestamp(started.0 + 2_000_000)), None, bounds).unwrap();
        assert!(ok.warn_at > Timestamp(started.0 + 2_000_000));
        // If witnessed_upper already reaches warn_at (e.g. wide skew or cut near MAX_HISTORY_WINDOW), refuse.
        let refused = CursorPinWindow::starting_for(lower, upper(ok.warn_at), None, bounds).unwrap_err();
        assert_eq!(refused.code, OUT_OF_WINDOW);
        // Invalid or excessive clock bounds whose uncertainty band covers the notice window are rejected.
        let invalid = rtdb_domain::lapse::ClockBounds {
            max_behind_us: 2_000_000,
            max_ahead_us: 1_000_000,
            max_rate_ppm: 500,
        };
        assert_eq!(
            CursorPinWindow::starting_for(lower, upper(Timestamp(started.0 + 2_000_000)), None, invalid).unwrap_err().code,
            OUT_OF_WINDOW
        );
    }

    #[test]
    fn replay_at_capacity_never_evicts_and_pruning_precedes_displacement() {
        let entries = (0..MAX_CLOSED_PINS).map(|i| (format!("p{i}"), None)).collect();
        let mut closed = ClosedPins::restore(entries).unwrap();
        assert!(closed.rejects("p0", Timestamp(40), None));
        assert!(closed.rejects("p1", Timestamp(50), None));
        closed.close("p1", None);
        assert!(closed.rejects("p1", Timestamp(45), None));
        assert!(closed.holds("p0", None));
        closed.close("new", at_least(Timestamp(40)));
        assert!(closed.holds("p1", at_least(Timestamp(49))));
        assert!(!closed.holds("p0", None));
        assert_eq!(closed.entries().count(), MAX_CLOSED_PINS);
        closed.close("overflow", None);
        assert!(!closed.holds("p1", None));
        assert!(closed.holds("new", None));
        assert_eq!(closed.entries().count(), MAX_CLOSED_PINS);
    }

    #[test]
    fn closed_pin_tombstones_merge_lapse_and_evict_deterministically() {
        assert!(closed_pin_holds(None, None));
        assert!(closed_pin_holds(None, at_least(Timestamp(1_000))));
        assert!(closed_pin_holds(Some(Timestamp(50)), at_least(Timestamp(49))));
        assert!(!closed_pin_holds(Some(Timestamp(50)), at_least(Timestamp(50))));

        assert_eq!(merge_closed_until(None, Some(Timestamp(50))), Some(Timestamp(50)));
        assert_eq!(merge_closed_until(Some(Timestamp(50)), None), Some(Timestamp(50)));
        assert_eq!(merge_closed_until(Some(Timestamp(50)), Some(Timestamp(80))), Some(Timestamp(80)));
        assert_eq!(merge_closed_until(Some(Timestamp(80)), Some(Timestamp(50))), Some(Timestamp(80)));

        let closed = BTreeMap::from([
            (String::from("unbounded-a"), None),
            (String::from("bounded-late"), Some(Timestamp(90))),
            (String::from("bounded-early"), Some(Timestamp(40))),
        ]);
        assert_eq!(closed_eviction_victim(&closed), Some("bounded-early"));
        let unbounded = BTreeMap::from([
            (String::from("z"), None),
            (String::from("a"), None),
        ]);
        assert_eq!(closed_eviction_victim(&unbounded), Some("a"));
        assert_eq!(closed_victim(closed.iter()), None, "a map with room admits a tombstone and evicts nothing");
        let full: BTreeMap<String, Option<Timestamp>> = (0..MAX_CLOSED_PINS)
            .map(|n| (format!("pin-{n:05}"), (n == 7).then_some(Timestamp(5))))
            .collect();
        assert_eq!(closed_victim(full.iter()), Some("pin-00007"), "a full map (Budget.slots MAX_CLOSED_PINS) evicts its victim");
        assert_eq!(closed_refusal("tok").code, CONFLICT);
        assert_eq!(refused_request_refusal("tok").code, CONFLICT);
    }
}
