//! Passive history pin policy shared by the durable fold and the embedded data plane.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, Code, IncorrectKind, Kind, Result, PIN_CONFLICT, PIN_OUT_OF_WINDOW}, timestamp::Timestamp};

/// The greatest supported history window and distance from a pin's cut to its expiry.
///
/// With the Cold Parquet archive tier, databases may retain century-scale bitemporal history
/// (up to 100 years / 36,525 days) while hot/warm Arrow tries stay bounded.
pub const MAX_HISTORY_WINDOW: Duration = Duration::from_secs(36_525 * 24 * 60 * 60);
/// The capacity budget of a database's pin register (R45): each class has its own slots, so a holder of one class
/// never occupies, and is never refused for, a slot of another. `read` is the read headroom: concurrent live
/// readers. `durable` holds the application's own version pins, which a holder admits by its own quotas before it
/// asks. `system` is the reserve for the holds a database's host takes for its machinery, so they never take an
/// application pin's slot. Together the durable and system classes match the scoped-hold cap (256).
pub const DEFAULT_PIN_LIMITS: PinLimits = PinLimits { read: 64, durable: 192, system: 64 };
/// How far ahead a holder sets a pin's `admit_before`: long enough for a request to arrive, and short enough that a
/// released key is soon forgotten.
pub const PIN_ADMISSION: Duration = Duration::from_secs(10 * 60);
pub const CURSOR_PIN_MAX_LIFETIME: Duration = Duration::from_secs(10 * 60);
pub const CURSOR_PIN_NOTICE: Duration = Duration::from_secs(60);

pub(crate) const CONFLICT: Code = Code::new(PIN_CONFLICT, Kind::Incorrect(IncorrectKind::PinConflict));
pub(crate) const OUT_OF_WINDOW: Code = Code::new(PIN_OUT_OF_WINDOW, Kind::Incorrect(IncorrectKind::OutOfWindow));
pub const PIN_EXPIRY: Code = Code::new("rtdb/pin-expiry", Kind::Incorrect(IncorrectKind::Invalid));

/// The register class a pin is counted in (R45). The holder declares it on the request and the register records it with
/// the pin, so a renewal, acknowledgement or replay counts the key in the class that admitted it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum PinClass {
    /// A hold owned by a live reader: a read's history hold, renewed while an owner lives, and every cursor enrollment.
    /// The whole class is the read headroom: no durable holder can take one of its slots.
    Read,
    /// A hold that outlives its requester's process until its own expiry: a version pin or a workflow-retained hold.
    Durable,
    /// A hold the database's host takes for its own machinery (a deployment, a fork reservation, a lagging reaction,
    /// a copy), outliving its requester's process until its own expiry. Its class is the host's reserve: no
    /// application pin occupies it, and no system hold takes an application pin's slot.
    System,
}

impl PinClass {
    /// The class's stable name, which a capacity refusal reports.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Durable => "durable",
            Self::System => "system",
        }
    }

    /// The class's wire and storage number. Zero is no class and is refused.
    pub const fn number(self) -> i32 {
        match self {
            Self::Read => 1,
            Self::Durable => 2,
            Self::System => 3,
        }
    }

    /// Decodes a recorded or requested class. An absent or unknown class is invalid: every pin names its class.
    pub fn from_number(number: i32) -> Result<Self> {
        match number {
            1 => Ok(Self::Read),
            2 => Ok(Self::Durable),
            3 => Ok(Self::System),
            _ => Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "A history pin names its register class")
                .with_context("pin-class", i64::from(number).into())),
        }
    }
}

/// The slots of each class of one database's pin register.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PinLimits {
    pub read: usize,
    pub durable: usize,
    pub system: usize,
}

impl PinLimits {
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
    /// The slots taken by the pins that still hold at `witnessed`, each in the class that admitted it.
    pub fn of<'a>(pins: impl IntoIterator<Item = &'a HistoryPinState>, witnessed: Option<Timestamp>) -> Self {
        let live: Vec<_> = pins.into_iter().filter(|pin| pin.holds(witnessed)).collect();
        let slots = |class| slots(live.iter().filter(|pin| pin.class == class).map(|pin| pin.settling));
        Self { read: slots(PinClass::Read), durable: slots(PinClass::Durable), system: slots(PinClass::System) }
    }

    pub const fn of_class(self, class: PinClass) -> usize {
        match class {
            PinClass::Read => self.read,
            PinClass::Durable => self.durable,
            PinClass::System => self.system,
        }
    }
}

/// One database's pin register as an operator reads it (R45 `ReadPinRegister`): each class's budget and its live members
/// at a keeper-witnessed lower bound. The durable fold and the embedded data plane answer with this one value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PinRegister {
    pub limits: PinLimits,
    pub occupancy: PinOccupancy,
}

impl PinRegister {
    /// The slots of `class` a new key can still take.
    pub const fn free(self, class: PinClass) -> usize {
        self.limits.of(class).saturating_sub(self.occupancy.of_class(class))
    }
}

/// A folded pin: it holds history from `time` while the folded keeper-witnessed lower bound is below `expires`.
/// `at` is the position of the record that first set it, which a repeat of the same pin answers with, and `after` the
/// feed cursor a feed hold was taken from, which a repeat must name exactly.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryPinState {
    pub time: Timestamp,
    pub expires: Timestamp,
    #[serde(default)]
    pub at: Option<u64>,
    #[serde(default)]
    pub after: Option<u64>,
    #[serde(default)]
    pub cursor_started: Option<Timestamp>,
    pub class: PinClass,
    /// The request whose receipt settles the pin, when its holder armed one ([`settle_pin`]).
    #[serde(default)]
    pub settling: Option<PinSettling>,
    /// The quota account the pin is charged to, when its holder names one ([`PinAccount`]).
    #[serde(default)]
    pub account: Option<PinAccount>,
    /// With its name, the pin's single-use key ([`PinKey`](crate::pin_leases::PinKey)). A cursor enrollment, which the
    /// writer takes itself, has the keeper time it started at.
    pub admit_before: Timestamp,
}

impl HistoryPinState {
    /// Whether the pin still holds: it lapses only by [`rtdb_value::lapse::lapsed`] at its expiry.
    pub fn holds(&self, witnessed_lo: Option<Timestamp>) -> bool {
        !rtdb_value::lapse::lapsed(self.expires, witnessed_lo)
    }
}

/// Which receipt of its settling request frees a pin. A placement taken for the append that records it frees when that
/// append is refused; a recorded pin a later append releases frees when that append applies.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SettlesOn {
    Refusal,
    Commit,
}

impl SettlesOn {
    pub const fn number(self) -> i32 {
        match self {
            Self::Refusal => 1,
            Self::Commit => 2,
        }
    }

    pub fn from_number(number: i32) -> Result<Self> {
        match number {
            1 => Ok(Self::Refusal),
            2 => Ok(Self::Commit),
            _ => Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "A pin settlement names Refusal or Commit")
                .with_context("settles-on", i64::from(number).into())),
        }
    }
}

/// The request a pin is settled by: the digest of its transaction key ([`settling_key`]), the receipt that frees the
/// pin, and the fence by which that request is ordered or never. The register settles the pin from that receipt itself,
/// so a holder's lost release (a failed call, a dropped cleanup, a process exit) never leaves the pin to lapse
/// (Bijection.Laws.Lease `no_token_outlives_its_refusal`). A request that is never answered at all settles by its fence:
/// once the folded keeper-witnessed lower bound reaches it, no grant can order the request (`TimeWindowFilledAtGrant`,
/// with the writer refusing an armed request whose window outlasts the fence), so the register settles it as a definite
/// refusal ([`past_fence`], `spec/history.allium` `PinFenceSettlement`). An armed pin is a waiting record, never a lapse.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PinSettling {
    pub request: [u8; 32],
    pub on: SettlesOn,
    /// The instant by which the request is ordered or never: its window's `before` is at or below it.
    pub fence: Timestamp,
}

impl PinSettling {
    /// Whether this arming frees its pin on the refusal of `request`: a placement that request would record.
    pub fn places_for(self, request: &[u8; 32]) -> bool {
        self.request == *request && self.on == SettlesOn::Refusal
    }

    /// Whether this arming names `request`, on either receipt.
    pub fn names(self, request: &[u8; 32]) -> bool {
        self.request == *request
    }
}

/// Whether an armed request is past its fence at the folded keeper-witnessed lower bound `witnessed_lo`: no grant orders
/// it any more, so the register settles it as refused (`PinFenceSettlement`). Judged only at a folded bound: a bound a
/// caller fetched may pass the fence while a grant below it is still unfolded.
pub fn past_fence(settling: PinSettling, witnessed_lo: Option<Timestamp>) -> bool {
    rtdb_value::lapse::lapsed(settling.fence, witnessed_lo)
}

/// Whether a fresh attempt of a request may be ordered against the fence of an arming on it: its window must end at or
/// before the fence, so its grant is bounded by it (`require_within_arm_fence`). A request with no `before` is unbounded
/// and refused.
pub fn within_arm_fence(before: Option<Timestamp>, settling: PinSettling) -> bool {
    before.is_some_and(|before| before <= settling.fence)
}

/// Refuses an arming whose fence the folded keeper-witnessed lower bound has already reached: its request could never be
/// ordered, so the pin would be armed on nothing.
pub fn check_arm(settling: Option<PinSettling>, witnessed_lo: Option<Timestamp>) -> Result<()> {
    if let Some(settling) = settling
        && past_fence(settling, witnessed_lo)
    {
        return Err(Anomaly::from_code(OUT_OF_WINDOW, "A pin is armed on a request whose fence has already passed")
            .with_context("fence", settling.fence.0.into()));
    }
    Ok(())
}

/// The quota account a pin is charged to: its holder's account (for Bijection, the table that holds the pin) and the
/// quota installed for it. The register refuses a new pin that would take the account past its quota, naming the
/// account, before it judges the class (Bijection.Laws.Lease `Register.step`, `.overQuota`). The account's charge is a
/// projection of the live pins ([`slots`], as a class's is): no separate counter, and nothing that can drift from the
/// register.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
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
/// (Bijection.Laws.Lease `Register.step` on `settle`, and `store::port::pin_settlement::settle_pin_lease`):
/// `None` frees it; otherwise the pin, disarmed once its own request settled. A pin settled by another request, or by
/// none, is unchanged. A refusal-armed pin whose request applied is recorded: it holds until a later settlement or its
/// expiry. A commit-armed pin whose request was refused keeps holding, disarmed. Either way it stays charged to its
/// account, which never changes while the pin lives.
pub fn settle_pin(pin: HistoryPinState, request: &[u8; 32], committed: bool) -> Option<HistoryPinState> {
    match pin.settling {
        Some(settling) if settling.request == *request => match (settling.on, committed) {
            (SettlesOn::Refusal, false) | (SettlesOn::Commit, true) => None,
            (SettlesOn::Refusal, true) | (SettlesOn::Commit, false) => Some(HistoryPinState { settling: None, ..pin }),
        },
        _ => Some(pin),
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
    Enroll { after: Version },
    Acknowledge { enrollment: Version, after: Version },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CursorPinGrant {
    pub enrollment: Version,
    pub window: CursorPinWindow,
    /// Upper bound of the keeper sample taken during the call, for pacing the notice.
    pub witnessed_upper: Timestamp,
}

impl CursorPinWindow {
    pub fn starting(now: Timestamp, cut_time: Option<Timestamp>) -> Result<Self> {
        let micros = |duration: Duration| i64::try_from(duration.as_micros()).expect("pin durations fit");
        let maximum = now.0.saturating_add(micros(CURSOR_PIN_MAX_LIFETIME));
        let expires = cut_time.map_or(maximum, |time| maximum.min(time.0.saturating_add(micros(MAX_HISTORY_WINDOW))));
        let window = Self::from_expiry(Timestamp(expires));
        if window.warn_at <= now {
            return Err(Anomaly::from_code(OUT_OF_WINDOW, "The retained cut cannot be held long enough to warn before expiry"));
        }
        Ok(window)
    }

    /// Computes a fresh enrollment window from the safe lower bound `started_lower` and verifies that the pre-expiry
    /// warning leaves positive progress time above `witnessed_upper` under the cell's actual X-7 `ClockBounds`.
    pub fn starting_for(
        started_lower: Timestamp,
        witnessed_upper: Timestamp,
        cut_time: Option<Timestamp>,
        bounds: logkeeper_contract::ClockBounds,
    ) -> Result<Self> {
        let window = Self::starting(started_lower, cut_time)?;
        if !bounds.is_valid()
            || !rtdb_value::lapse::renewal_notice_sufficient(
                CURSOR_PIN_NOTICE,
                bounds.max_behind_us,
                bounds.max_ahead_us,
                Duration::ZERO,
            )
            || window.warn_at <= witnessed_upper
        {
            return Err(Anomaly::from_code(
                OUT_OF_WINDOW,
                "The witnessed enrollment leaves no time before its warning",
            ));
        }
        Ok(window)
    }

    pub fn from_expiry(expires: Timestamp) -> Self {
        let notice = i64::try_from(CURSOR_PIN_NOTICE.as_micros()).expect("pin notice fits");
        Self { warn_at: Timestamp(expires.0.saturating_sub(notice)), expires }
    }
}

pub fn check_window(pin: HistoryPinState) -> Result<()> {
    let most = i64::try_from(MAX_HISTORY_WINDOW.as_micros()).unwrap_or(i64::MAX);
    if pin.expires <= pin.time || pin.expires.0.saturating_sub(pin.time.0) > most {
        return Err(Anomaly::from_code(OUT_OF_WINDOW, "A pin expires after its time and within the maximum history window of it")
            .with_context("latest-until", pin.time.0.saturating_add(most).into()));
    }
    Ok(())
}

/// The arming a renewal of a held pin folds to. A held pin keeps its first arming until its own request settles it, so
/// no second request re-arms it (Bijection.Laws.Lease `arm_keeps_first`); [`crate::pin_leases::PinLeases`] refuses one that asks. A held pin that its request already settled
/// (disarmed) may be armed afresh only on a commit, the release a later request asks for, never on a refusal: a delayed
/// duplicate of its placement must not re-arm a pin its request's receipt already recorded, or that request's fence would
/// free a pin its committed record names (`PinFenceSettlement`; RTDB.Core.PinSettlement `place_never_rearms_a_placement`).
pub fn renewed_arming(held: Option<PinSettling>, asked: Option<PinSettling>) -> Option<PinSettling> {
    held.or(asked.filter(|asked| asked.on == SettlesOn::Commit))
}

/// The slots that live pins with these settlements take, of their class or of their account: the most of them that can
/// still hold once every armed request settles (Bijection.Laws.Lease `worstCharge`). A request's commit keeps its
/// placements and its refusal keeps the pins it would have released, so each request takes the larger of the two, and
/// a replacement takes over the slot of the pin it releases. Arming or settling a pin never takes another slot. Until
/// those requests settle both pins of each replacement hold, so at most twice the slots are live.
pub(crate) fn slots(pins: impl IntoIterator<Item = Option<PinSettling>>) -> usize {
    let mut unarmed = 0;
    let mut requests = std::collections::BTreeMap::<[u8; 32], (usize, usize)>::new();
    for settling in pins {
        let Some(PinSettling { request, on, .. }) = settling else {
            unarmed += 1;
            continue;
        };
        let (placed, released) = requests.entry(request).or_default();
        match on {
            SettlesOn::Refusal => *placed += 1,
            SettlesOn::Commit => *released += 1,
        }
    }
    unarmed + requests.into_values().map(|(placed, released)| placed.max(released)).sum::<usize>()
}

/// The refusal of a pin that would take its account past its quota, naming the account and the refused pin.
pub fn account_refusal(account: PinAccount, holder: &str) -> Anomaly {
    Anomaly::capacity_exceeded()
        .with_context("pin-account", account.id.iter().map(|byte| format!("{byte:02x}")).collect::<String>().into())
        .with_context("pin-quota", i64::from(account.quota).into())
        .with_context("pin", holder.into())
}

/// The quota account a capacity refusal names, if the pin register refused over an account's quota.
pub fn refused_account(refusal: &Anomaly) -> Option<[u8; 32]> {
    let hex = refusal.context.get("pin-account")?.as_str()?;
    let bytes = (0..hex.len()).step_by(2).map(|at| hex.get(at..at + 2).and_then(|pair| u8::from_str_radix(pair, 16).ok()))
        .collect::<Option<Vec<u8>>>()?;
    bytes.try_into().ok()
}

/// The refusal of a full register class, naming the class and the holder whose new pin it refuses.
pub fn capacity_refusal(class: PinClass, holder: &str) -> Anomaly {
    Anomaly::capacity_exceeded()
        .with_context("pin-class", class.name().into())
        .with_context("pin", holder.into())
}

/// The register class a capacity refusal names, if it came from the pin register.
pub fn refused_class(refusal: &Anomaly) -> Option<PinClass> {
    match refusal.context.get("pin-class").and_then(|class| class.as_str()) {
        Some("read") => Some(PinClass::Read),
        Some("durable") => Some(PinClass::Durable),
        Some("system") => Some(PinClass::System),
        _ => None,
    }
}

/// The typed data-plane hold request, before binding it to an authenticated principal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FeedPinRequest {
    pub database: DatabaseId,
    pub client_id: u64,
    pub after: Version,
    pub until: Timestamp,
    pub class: PinClass,
    /// The pin is refused once keeper-witnessed time reaches this instant. A later one renews the pin or takes the id again.
    pub admit_before: Timestamp,
}

/// The history register name of a client's hold under its authenticated principal.
pub fn feed_pin_name(principal: &[u8], pin_id: u64) -> String {
    use sha2::{Digest, Sha256};

    let mut name = Sha256::new();
    name.update(b"rtdb.adapter.v1.hold\0");
    name.update(principal);
    name.update(b"\0");
    name.update(pin_id.to_be_bytes());
    name.finalize().iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pin_is_settled_by_its_own_requests_receipt_and_by_no_holder_message() {
        let request = settling_key(b"append");
        let other = settling_key(b"another append");
        let pin = |on| HistoryPinState {
            time: Timestamp(10), expires: Timestamp(100), at: Some(3), after: None, cursor_started: None, class: PinClass::Durable,
            admit_before: Timestamp(50),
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
        assert_eq!(SettlesOn::from_number(SettlesOn::Commit.number()).unwrap(), SettlesOn::Commit);
        assert!(SettlesOn::from_number(0).is_err());
    }

    #[test]
    fn an_armed_pin_waits_only_until_its_requests_fence() {
        let armed = PinSettling { request: settling_key(b"append"), on: SettlesOn::Refusal, fence: Timestamp(50) };
        assert!(!past_fence(armed, None));
        assert!(!past_fence(armed, Some(Timestamp(49))), "below the fence the request may still be ordered");
        assert!(past_fence(armed, Some(Timestamp(50))), "at the fence no grant orders it");
        assert!(within_arm_fence(Some(Timestamp(50)), armed));
        assert!(!within_arm_fence(Some(Timestamp(51)), armed), "a window past the fence could be granted after it");
        assert!(!within_arm_fence(None, armed), "an unbounded request is never within a fence");
        let pin = HistoryPinState {
            time: Timestamp(10), expires: Timestamp(100), at: Some(3), after: None, cursor_started: None, class: PinClass::Durable,
            admit_before: Timestamp(50), settling: Some(armed), account: None,
        };
        assert!(check_arm(pin.settling, Some(Timestamp(49))).is_ok());
        assert_eq!(check_arm(pin.settling, Some(Timestamp(50))).unwrap_err().code, OUT_OF_WINDOW, "an arming on a passed fence is refused");
        assert!(check_arm(None, Some(Timestamp(99))).is_ok());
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
    fn cursor_pin_starting_for_rejects_enrollment_whose_warning_is_already_passed_by_upper_bound() {
        let started = Timestamp(10_000_000);
        let bounds = logkeeper_contract::ClockBounds::DEFAULT;
        let ok = CursorPinWindow::starting_for(started, Timestamp(started.0 + 2_000_000), None, bounds).unwrap();
        assert!(ok.warn_at > Timestamp(started.0 + 2_000_000));
        // If witnessed_upper already reaches warn_at (e.g. wide skew or cut near MAX_HISTORY_WINDOW), refuse.
        let refused = CursorPinWindow::starting_for(started, ok.warn_at, None, bounds).unwrap_err();
        assert_eq!(refused.code, OUT_OF_WINDOW);
        // Invalid or excessive clock bounds whose uncertainty band covers the notice window are rejected.
        let invalid = logkeeper_contract::ClockBounds {
            max_behind_us: 2_000_000,
            max_ahead_us: 1_000_000,
            max_rate_ppm: 500,
        };
        assert_eq!(
            CursorPinWindow::starting_for(started, Timestamp(started.0 + 2_000_000), None, invalid).unwrap_err().code,
            OUT_OF_WINDOW
        );
    }
}
