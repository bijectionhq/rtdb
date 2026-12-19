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
pub const CURSOR_PIN_MAX_LIFETIME: Duration = Duration::from_secs(10 * 60);
pub const CURSOR_PIN_NOTICE: Duration = Duration::from_secs(60);

const CONFLICT: Code = Code::new(PIN_CONFLICT, Kind::Incorrect(IncorrectKind::PinConflict));
const OUT_OF_WINDOW: Code = Code::new(PIN_OUT_OF_WINDOW, Kind::Incorrect(IncorrectKind::OutOfWindow));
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

/// A live feed hold keeps its original cut and register class, and appends only an extension of its expiry.
pub fn feed_renewal(name: &str, held: HistoryPinState, after: u64, until: Timestamp, class: PinClass) -> Result<Option<Timestamp>> {
    if held.cursor_started.is_some() || held.after != Some(after) || held.class != class {
        return Err(Anomaly::from_code(CONFLICT, "The hold id names a hold from another cursor")
            .with_context("pin", name.into()));
    }
    Ok((until > held.expires).then_some(until))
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
/// no second request re-arms it (Bijection.Laws.Lease `arm_keeps_first`); [`fold_pin`] refuses one that asks. A held pin that its request already settled
/// (disarmed) may be armed afresh only on a commit, the release a later request asks for, never on a refusal: a delayed
/// duplicate of its placement must not re-arm a pin its request's receipt already recorded, or that request's fence would
/// free a pin its committed record names (`PinFenceSettlement`; RTDB.Core.PinSettlement `place_never_rearms_a_placement`).
pub fn renewed_arming(held: Option<PinSettling>, asked: Option<PinSettling>) -> Option<PinSettling> {
    held.or(asked.filter(|asked| asked.on == SettlesOn::Commit))
}

/// Judge the replacement against the live membership of the ordered pin register.
pub fn fold_pin<'a>(
    name: &str, pin: HistoryPinState, pins: impl IntoIterator<Item = (&'a String, &'a HistoryPinState)>,
    limits: PinLimits, witnessed: Option<Timestamp>,
) -> Result<HistoryPinState> {
    let live: Vec<_> = pins.into_iter().filter(|(_, pin)| pin.holds(witnessed)).collect();
    let held = live.iter().find(|(key, _)| key.as_str() == name).map(|(_, pin)| **pin);
    match held {
        Some(held) if held.time == pin.time && held.after == pin.after && held.class == pin.class
            && held.cursor_started.is_none() && pin.cursor_started.is_none() =>
        {
            // Another request cannot take over an armed pin: its holder would believe that its own answer settles the
            // pin. `renewed_arming` decides the rest, and a renewal that names no account keeps the held pin's.
            let rearmed = held.settling.zip(pin.settling)
                .is_some_and(|(armed, asked)| !armed.names(&asked.request) || armed.on != asked.on);
            let recharged = pin.account.is_some_and(|account| held.account.is_none_or(|charged| charged.id != account.id));
            if rearmed || recharged {
                return Err(Anomaly::from_code(CONFLICT, "The pin is armed by another request or charged to another account")
                    .with_context("pin", name.into()));
            }
            let pin = HistoryPinState { settling: renewed_arming(held.settling, pin.settling), account: pin.account.or(held.account), ..pin };
            Ok(HistoryPinState { expires: held.expires.max(pin.expires), at: held.at.or(pin.at), ..pin })
        }
        Some(_) => Err(Anomaly::from_code(CONFLICT, "A pin of that name holds another time")
            .with_context("pin", name.into())),
        None => {
            if let Some(account) = pin.account {
                let charged = live.iter().filter(|(_, held)| held.account.is_some_and(|charged| charged.id == account.id));
                if slots(charged.map(|(_, held)| held.settling).chain([pin.settling])) > account.quota as usize {
                    return Err(account_refusal(account, name));
                }
            }
            admit_new_pin(name, pin, live.iter().map(|(_, held)| *held), limits, witnessed)
        }
    }
}

/// The slots that live pins with these settlements take, of their class or of their account: the most of them that can
/// still hold once every armed request settles (Bijection.Laws.Lease `worstCharge`). A request's commit keeps its
/// placements and its refusal keeps the pins it would have released, so each request takes the larger of the two, and
/// a replacement takes over the slot of the pin it releases. Arming or settling a pin never takes another slot. Until
/// those requests settle both pins of each replacement hold, so at most twice the slots are live.
fn slots(pins: impl IntoIterator<Item = Option<PinSettling>>) -> usize {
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

/// Replays a cursor enrollment or a move of that same generation in the shared pin register.
pub fn fold_cursor_pin<'a>(
    name: &str, pin: HistoryPinState, pins: impl IntoIterator<Item = (&'a String, &'a HistoryPinState)>, limits: PinLimits,
    position: u64, witnessed: Option<Timestamp>,
) -> Result<HistoryPinState> {
    let conflict = || Anomaly::from_code(CONFLICT, "The cursor pin does not advance its live enrollment")
        .with_context("pin", name.into());
    let (Some(started), Some(after), Some(enrolled)) = (pin.cursor_started, pin.after, pin.at) else {
        return Err(conflict());
    };
    // A cursor enrollment is owned by its live consumer and lapses within ten minutes: it is always a read hold.
    if pin.class != PinClass::Read || after >= position || enrolled > position || !pin.holds(witnessed) {
        return Err(conflict());
    }
    let live: Vec<_> = pins.into_iter().filter(|(_, pin)| pin.holds(witnessed)).collect();
    let held = live.iter().find(|(key, _)| key.as_str() == name).map(|(_, pin)| **pin);
    match (enrolled == position, held) {
        (true, held) => {
            let window = CursorPinWindow::starting(started, (after != 0).then_some(pin.time))?;
            if window.expires != pin.expires {
                return Err(conflict());
            }
            match held {
                None => admit_new_pin(name, pin, live.iter().map(|(_, held)| *held), limits, witnessed),
                // SHARD-v2 R62: a consumer near its pin's lapse enrolls a fresh hold at its current cursor, which supersedes the old one
                // in the same slot. The new hold starts above the old one's cut, so the floor never moves down and no gap opens, and it
                // is a new enrollment with its own fixed window: the old hold's deadline is dropped with it, never extended.
                Some(held) if supersedes(held, pin) => Ok(pin),
                Some(_) => Err(conflict()),
            }
        }
        (false, Some(held)) if held.at == pin.at && held.cursor_started == pin.cursor_started && held.class == pin.class
            && held.expires == pin.expires && held.after.is_some_and(|previous| after > previous)
            && pin.time >= held.time => Ok(pin),
        _ => Err(conflict()),
    }
}

/// Admits a key new to the register against its own class's budget. A full class refuses `CapacityExceeded` naming
/// the class and the requesting holder's own key, never another holder or a count.
fn admit_new_pin<'a>(
    name: &str, pin: HistoryPinState, live: impl IntoIterator<Item = &'a HistoryPinState>, limits: PinLimits,
    witnessed: Option<Timestamp>,
) -> Result<HistoryPinState> {
    if !pin.holds(witnessed) {
        return Err(Anomaly::from_code(PIN_EXPIRY, "The pin would expire before it is held"));
    }
    let class = live.into_iter().filter(|held| held.class == pin.class).map(|held| held.settling);
    if slots(class.chain([pin.settling])) > limits.of(pin.class) {
        return Err(capacity_refusal(pin.class, name));
    }
    Ok(pin)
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

/// Whether the enrollment `pin` may take the place of the live enrollment `held` under one name: a later enrollment, from a cursor
/// that did not move down, ending no sooner (R62).
fn supersedes(held: HistoryPinState, pin: HistoryPinState) -> bool {
    held.cursor_started.is_some() && held.at < pin.at
        && held.after.is_some_and(|previous| pin.after.is_some_and(|after| after >= previous))
        && pin.time >= held.time && pin.expires >= held.expires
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
    use std::collections::BTreeMap;

    const ONE_EACH: PinLimits = PinLimits { read: 1, durable: 1, system: 1 };

    #[test]
    fn the_pin_membership_total_counts_live_keys_once_at_the_ordered_witness() {
        let held = HistoryPinState { time: Timestamp(10), expires: Timestamp(20), at: Some(3), after: None, cursor_started: None, class: PinClass::Read, settling: None, account: None };
        let pins = BTreeMap::from([(String::from("first"), held)]);
        let new = HistoryPinState { expires: Timestamp(30), at: Some(4), ..held };
        let full = fold_pin("second", new, &pins, ONE_EACH, Some(Timestamp(19))).unwrap_err();
        assert_eq!(full.kind, Kind::Conflict(rtdb_value::error::ConflictKind::CapacityExceeded));
        assert_eq!(refused_class(&full), Some(PinClass::Read));
        assert_eq!(full.context.get("pin").and_then(|pin| pin.as_str()), Some("second"), "the refusal names the requesting holder");
        assert_eq!(full.context.len(), 2, "the refusal discloses no other holder and no count");
        assert_eq!(fold_pin("first", new, &pins, ONE_EACH, Some(Timestamp(19))).unwrap().at, held.at);
        assert_eq!(fold_pin("first", new, &pins, ONE_EACH, Some(Timestamp(20))).unwrap(), new);
        assert_eq!(fold_pin("second", new, &pins, ONE_EACH, Some(Timestamp(20))).unwrap(), new);
        assert_eq!(fold_pin("second", held, &pins, ONE_EACH, Some(Timestamp(20))).unwrap_err().code, PIN_EXPIRY);

        let started = Timestamp(19);
        let window = CursorPinWindow::starting(started, Some(held.time)).unwrap();
        let enrollment = HistoryPinState {
            expires: window.expires, at: Some(4), after: Some(2), cursor_started: Some(started), ..held
        };
        assert_eq!(fold_cursor_pin("cursor", enrollment, &pins, ONE_EACH, 4, Some(started)).unwrap_err().kind, full.kind);
        assert_eq!(fold_cursor_pin("cursor", enrollment, &pins, ONE_EACH, 4, Some(Timestamp(20))).unwrap(), enrollment);
        let durable_enrollment = HistoryPinState { class: PinClass::Durable, ..enrollment };
        assert_eq!(fold_cursor_pin("cursor", durable_enrollment, &pins, ONE_EACH, 4, Some(Timestamp(20))).unwrap_err().code, CONFLICT,
            "a cursor enrollment is always a read hold");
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
        let refused = fold_pin("p", HistoryPinState { settling: Some(other), ..placement }, &BTreeMap::from([(String::from("p"), placement)]),
            ONE_EACH, None).unwrap_err();
        assert_eq!(refused.code, CONFLICT, "a second request never re-arms a pin armed on the first");
        assert_eq!(SettlesOn::from_number(SettlesOn::Commit.number()).unwrap(), SettlesOn::Commit);
        assert!(SettlesOn::from_number(0).is_err());
    }

    /// K1 arms the live pin of K0 (Bijection.Laws.Lease `arm_keeps_first`): K0's answer must still settle it.
    #[test]
    fn a_renewal_never_takes_over_another_requests_arming_or_account() {
        let (first, second) = (settling_key(b"first"), settling_key(b"second"));
        let arm = |request, on| Some(PinSettling { request, on, fence: Timestamp(50) });
        let pin = |settling, account| HistoryPinState {
            time: Timestamp(10), expires: Timestamp(100), at: Some(3), after: None, cursor_started: None, class: PinClass::Durable,
            settling, account,
        };
        let table = Some(PinAccount::of(b"orders", 1));
        let renew = |held, renewal| fold_pin("p", renewal, &BTreeMap::from([(String::from("p"), held)]), DEFAULT_PIN_LIMITS, None);
        let held = pin(arm(first, SettlesOn::Commit), table);
        for other in [arm(second, SettlesOn::Commit), arm(second, SettlesOn::Refusal), arm(first, SettlesOn::Refusal)] {
            assert_eq!(renew(held, pin(other, None)).map_err(|error| error.code), Err(CONFLICT), "the first arming stands");
        }
        assert_eq!(renew(held, held).unwrap(), held, "the same request may repeat itself");
        let later = Some(PinSettling { request: first, on: SettlesOn::Commit, fence: Timestamp(70) });
        assert_eq!(renew(held, pin(later, None)).unwrap(), held, "and never moves its first fence");
        let settled = settle_pin(held, &first, false).unwrap();
        assert_eq!(renew(settled, pin(arm(second, SettlesOn::Commit), None)).unwrap().settling, arm(second, SettlesOn::Commit),
            "a settled pin may be armed again");
        let invoices = Some(PinAccount::of(b"invoices", 8));
        assert_eq!(renew(held, pin(None, invoices)).map_err(|error| error.code), Err(CONFLICT), "a pin never moves between accounts");
        assert_eq!(renew(pin(None, None), pin(None, table)).map_err(|error| error.code), Err(CONFLICT), "nor joins one uncharged");
    }

    /// Each request replaces a pin within full quotas, so the class holds both pins until it settles. Whatever the
    /// requests' answers are, and in whatever order they come, the class and every account stay within their limits.
    #[test]
    fn a_handover_takes_one_slot_of_its_class_and_never_passes_a_limit_however_it_settles() {
        let limits = PinLimits { read: 1, durable: 2, system: 1 };
        let requests = [settling_key(b"orders"), settling_key(b"invoices")];
        let accounts = [PinAccount::of(b"orders", 1), PinAccount::of(b"invoices", 1)];
        let pin = |table: usize, on: Option<SettlesOn>| HistoryPinState {
            time: Timestamp(10), expires: Timestamp(100), at: Some(3), after: None, cursor_started: None, class: PinClass::Durable,
            settling: on.map(|on| PinSettling { request: requests[table], on, fence: Timestamp(50) }), account: Some(accounts[table]),
        };
        let take = |pins: &mut BTreeMap<String, HistoryPinState>, name: &str, pin| {
            let folded = fold_pin(name, pin, &*pins, limits, None);
            folded.map(|pin| pins.insert(name.into(), pin)).map(drop)
        };
        let mut pins = BTreeMap::new();
        take(&mut pins, "old-0", pin(0, Some(SettlesOn::Commit))).unwrap();
        take(&mut pins, "new-0", pin(0, Some(SettlesOn::Refusal))).unwrap();
        take(&mut pins, "old-1", pin(1, Some(SettlesOn::Commit))).expect("the pending replacement of another table takes no slot");
        take(&mut pins, "new-1", pin(1, Some(SettlesOn::Refusal))).unwrap();
        assert_eq!(PinOccupancy::of(pins.values(), None), PinOccupancy { read: 0, durable: 2, system: 0 });
        let third = HistoryPinState { account: None, ..pin(0, None) };
        assert_eq!(refused_class(&take(&mut pins, "third", third).unwrap_err()), Some(PinClass::Durable));
        for order in [[0, 1], [1, 0]] {
            for answers in [[false, false], [false, true], [true, false], [true, true]] {
                let mut pins = pins.clone();
                for table in order {
                    pins = pins.into_iter()
                        .filter_map(|(name, pin)| settle_pin(pin, &requests[table], answers[table]).map(|pin| (name, pin))).collect();
                }
                let names: Vec<_> = pins.keys().map(String::as_str).collect();
                assert_eq!(names.len(), 2, "each table keeps one pin: {names:?}");
                for (table, applied) in answers.into_iter().enumerate() {
                    assert!(pins.contains_key(&format!("{}-{table}", if applied { "new" } else { "old" })));
                }
            }
        }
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
            settling: Some(armed), account: None,
        };
        assert!(check_arm(pin.settling, Some(Timestamp(49))).is_ok());
        assert_eq!(check_arm(pin.settling, Some(Timestamp(50))).unwrap_err().code, OUT_OF_WINDOW, "an arming on a passed fence is refused");
        assert!(check_arm(None, Some(Timestamp(99))).is_ok());
    }

    #[test]
    fn a_settled_pin_stays_charged_to_its_account() {
        let table = PinAccount::of(b"orders", 1);
        let request = settling_key(b"append");
        let pin = |settling| HistoryPinState {
            time: Timestamp(10), expires: Timestamp(100), at: Some(3), after: None, cursor_started: None, class: PinClass::Durable,
            settling, account: Some(table),
        };
        for (on, committed) in [(SettlesOn::Refusal, true), (SettlesOn::Commit, false)] {
            let settled = settle_pin(pin(Some(PinSettling { request, on, fence: Timestamp(50) })), &request, committed).unwrap();
            assert_eq!(settled, pin(None), "settling disarms the pin and changes nothing else");
            let held = BTreeMap::from([(String::from("old"), settled)]);
            let refused = fold_pin("new", pin(None), &held, DEFAULT_PIN_LIMITS, None).unwrap_err();
            assert_eq!(refused_account(&refused), Some(table.id), "a recorded pin still takes its account's slot");
        }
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
        let elsewhere = pin(Some(PinSettling { request: settling_key(b"other"), on: SettlesOn::Refusal, fence: Timestamp(50) }));
        assert!(fold_pin("new", elsewhere, &released, PinLimits { read: 8, durable: 8, system: 8 }, None).is_err());
        let expired = BTreeMap::from([(String::from("old"), HistoryPinState { expires: Timestamp(20), ..pin(None) })]);
        assert!(fold_pin("new", pin(None), &expired, PinLimits { read: 8, durable: 8, system: 8 }, Some(Timestamp(20))).is_ok(),
            "an expired pin charges nothing");
    }

    #[test]
    fn system_holds_and_application_pins_never_take_each_others_slots() {
        let version = HistoryPinState { time: Timestamp(10), expires: Timestamp(100), at: Some(3), after: None, cursor_started: None, class: PinClass::Durable, settling: None, account: None };
        let reservation = HistoryPinState { class: PinClass::System, at: Some(4), ..version };
        let full_durable = BTreeMap::from([(String::from("version"), version)]);
        assert_eq!(fold_pin("fork", reservation, &full_durable, ONE_EACH, None).unwrap(), reservation, "application pins leave the system reserve whole");
        let full_system = BTreeMap::from([(String::from("fork"), reservation)]);
        assert_eq!(fold_pin("version", version, &full_system, ONE_EACH, None).unwrap(), version, "system holds never take an application pin's slot");
        let refused = fold_pin("reaction", HistoryPinState { at: Some(5), ..reservation }, &full_system, ONE_EACH, None).unwrap_err();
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
        let register = PinRegister { limits: DEFAULT_PIN_LIMITS, occupancy: PinOccupancy::of(both.values(), None) };
        assert_eq!((register.free(PinClass::Read), register.free(PinClass::Durable), register.free(PinClass::System)),
            (DEFAULT_PIN_LIMITS.read - 1, DEFAULT_PIN_LIMITS.durable - 1, DEFAULT_PIN_LIMITS.system));
        assert_eq!(PinRegister { limits: ONE_EACH, occupancy: PinOccupancy { read: 1, durable: 1, system: 0 } }.free(PinClass::Durable), 0);
        assert_eq!(PinOccupancy::of(both.values(), Some(Timestamp(100))), PinOccupancy::default());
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
        assert_eq!(feed_renewal("feed", pin, 2, Timestamp(19), PinClass::Read).unwrap(), None);
        assert_eq!(feed_renewal("feed", pin, 2, Timestamp(21), PinClass::Read).unwrap(), Some(Timestamp(21)));
        assert_eq!(feed_renewal("feed", pin, 3, Timestamp(21), PinClass::Read).unwrap_err().code, CONFLICT);
        assert_eq!(feed_renewal("feed", pin, 2, Timestamp(21), PinClass::Durable).unwrap_err().code, CONFLICT);
        assert!(pin.holds(Some(Timestamp(19))));
        assert!(!pin.holds(Some(Timestamp(20))));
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
