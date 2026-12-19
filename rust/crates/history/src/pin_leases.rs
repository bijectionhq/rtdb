//! The history pin register's one fold, which the durable head and the embedded database share.
//!
//! A pin is a lease under a single-use [`PinKey`]. Releasing a key ends every key of its name up to it, whether or not
//! their requests have arrived, so a late, repeated or reordered request never takes a slot that its owner gave back.
//! A lapse, a receipt that settles the pin ([`settle_pin`]) and a restore that undoes it end a key as a release does.
//! The fold refuses a pin whose window or expiry passed, or whose account or class is full. The history floor is its
//! caller's to check.

use imbl::OrdMap;

use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use crate::history_pin::{
    CONFLICT, CursorPinWindow, HistoryPinState, OUT_OF_WINDOW, PIN_EXPIRY, PinClass, PinLimits, PinSettling, account_refusal,
    capacity_refusal, check_window, past_fence, renewed_arming, settle_pin, slots,
};

/// The released keys a register remembers. One more closes the earliest window among them to every name, so a release is
/// never refused: the pins that can lose by it are the slowest to arrive, and their holders ask again under a later window.
pub const RELEASED_PIN_LIMIT: usize = 512;

/// A pin's name and admission window. The windows of one name are ordered, and a later one renews or replaces the pin.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PinKey {
    pub name: String,
    /// The key is refused once keeper-witnessed time reaches this instant.
    pub admit_before: Timestamp,
}

impl PinKey {
    /// The window that a holder names at `now` on its own clock, to take, renew or release a pin alike. A release so named
    /// ends every request that the same clock named before it.
    pub fn window(now: Timestamp) -> Timestamp {
        let admission = i64::try_from(crate::history_pin::PIN_ADMISSION.as_micros()).expect("a pin's admission window fits");
        Timestamp(now.0.saturating_add(admission))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PinLeases {
    held: OrdMap<String, HistoryPinState>,
    /// The latest released window of each name, while a request under it could still be admitted.
    released: OrdMap<String, Timestamp>,
    /// Every key whose window is at or before this instant is refused.
    closed: Option<Timestamp>,
    /// The requests a definite refusal fenced, each until this instant.
    refused: OrdMap<[u8; 32], Timestamp>,
}

impl PinLeases {
    pub fn restored(
        held: OrdMap<String, HistoryPinState>, released: OrdMap<String, Timestamp>, closed: Option<Timestamp>,
        refused: OrdMap<[u8; 32], Timestamp>,
    ) -> Self {
        Self { held, released, closed, refused }
    }

    pub fn held(&self) -> &OrdMap<String, HistoryPinState> { &self.held }

    pub fn released(&self) -> &OrdMap<String, Timestamp> { &self.released }

    pub fn closed(&self) -> Option<Timestamp> { self.closed }

    pub fn refused(&self) -> &OrdMap<[u8; 32], Timestamp> { &self.refused }

    /// Ends every key of `ends`, then takes every pin of `takes`, all or nothing. The answer is whether the register
    /// changed: a repeat needs no record.
    pub fn swap(
        &mut self, ends: &[PinKey], takes: Vec<(String, HistoryPinState)>, limits: PinLimits, witnessed: Option<Timestamp>,
    ) -> Result<bool> {
        let mut next = self.clone();
        next.expire(witnessed);
        let mut changed = false;
        for key in ends {
            changed |= next.end(key, witnessed, RELEASED_PIN_LIMIT);
        }
        for (name, pin) in takes {
            changed |= next.take(name, pin, limits, witnessed)?;
        }
        // The writer refuses an arming whose fence has passed (`check_arm`). A replay folds one that passed by its own
        // header's witness as settled at once, so the fold stays total and agrees with the writer's.
        next.settle_past_fence(witnessed);
        *self = next;
        Ok(changed)
    }

    /// Ends the pins that keeper-witnessed time has passed, as a release would, and forgets the released keys whose window
    /// it passed. Every request past its arm's fence settles as refused.
    pub fn expire(&mut self, witnessed: Option<Timestamp>) {
        self.lapse(witnessed, RELEASED_PIN_LIMIT);
        self.settle_past_fence(witnessed);
    }

    /// `PinFenceSettlement`: every request an armed pin names whose fence the folded keeper-witnessed lower bound has
    /// reached was never ordered and never will be (its window ends at the fence, and every grant at or after this fold
    /// is at or past the bound), and every earlier grant's receipt is already folded and disarmed the pin. Judged only at
    /// the folded bound, never at one a caller fetched.
    fn settle_past_fence(&mut self, witnessed: Option<Timestamp>) {
        let past: std::collections::BTreeSet<[u8; 32]> = self.held.values().filter_map(|pin| pin.settling)
            .filter(|settling| past_fence(*settling, witnessed)).map(|settling| settling.request).collect();
        for request in past {
            self.settle_refused(&request, witnessed);
        }
    }

    /// The earliest fence among the pins armed on `request`.
    pub fn arm_fence(&self, request: &[u8; 32]) -> Option<PinSettling> {
        self.held.values().filter_map(|pin| pin.settling).filter(|settling| settling.names(request)).min_by_key(|settling| settling.fence)
    }

    /// Ends the pins that `undone` selects, whose positions a restore undid, as a release would. A name they leave is taken
    /// again under a later window.
    pub fn end_undone(&mut self, undone: impl Fn(&HistoryPinState) -> bool, witnessed: Option<Timestamp>) {
        self.end_where(undone, witnessed, RELEASED_PIN_LIMIT);
    }

    /// Settles every pin armed by `request` from its receipt ([`settle_pin`]): no holder message takes part. A pin the
    /// receipt frees ends its key, so a late request for the pin takes no slot.
    pub fn settle(&mut self, request: &[u8; 32], committed: bool, witnessed: Option<Timestamp>) {
        self.end_where(|pin| settle_pin(*pin, request, committed).is_none(), witnessed, RELEASED_PIN_LIMIT);
        self.held = std::mem::take(&mut self.held).into_iter()
            .filter_map(|(name, pin)| settle_pin(pin, request, committed).map(|pin| (name, pin))).collect();
    }

    /// Settles `request`'s definite refusal that folds no receipt ([`Self::settle`]). When it freed a live placement, the
    /// request is fenced until the latest expiry among the placements it freed (RTDB.Core.PinSettlement `step` on `refuse`).
    pub fn refuse(&mut self, request: &[u8; 32], witnessed: Option<Timestamp>) {
        self.expire(witnessed);
        self.settle_refused(request, witnessed);
    }

    fn settle_refused(&mut self, request: &[u8; 32], witnessed: Option<Timestamp>) {
        self.refused = std::mem::take(&mut self.refused).into_iter()
            .filter(|(_, until)| !rtdb_value::lapse::lapsed(*until, witnessed)).collect();
        let freed = self.held.values().filter(|pin| pin.settling.is_some_and(|settling| settling.places_for(request)))
            .map(|pin| pin.expires).max();
        self.settle(request, false, witnessed);
        if let Some(until) = freed.max(self.refused.get(request).copied()) {
            self.refused.insert(*request, until);
        }
    }

    /// Whether a definite refusal fenced `request` and the fence still holds.
    pub fn request_refused(&self, request: &[u8; 32], witnessed: Option<Timestamp>) -> bool {
        self.refused.get(request).is_some_and(|until| !rtdb_value::lapse::lapsed(*until, witnessed))
    }

    fn lapse(&mut self, witnessed: Option<Timestamp>, limit: usize) {
        self.end_where(|pin| !pin.holds(witnessed), witnessed, limit);
    }

    fn end_where(&mut self, ends: impl Fn(&HistoryPinState) -> bool, witnessed: Option<Timestamp>, limit: usize) {
        let ended: Vec<_> = self.held.iter().filter(|(_, pin)| ends(pin))
            .map(|(name, pin)| (name.clone(), pin.admit_before)).collect();
        for (name, window) in ended {
            self.held.remove(&name);
            let window = self.released.get(&name).map_or(window, |released| window.max(*released));
            self.released.insert(name, window);
        }
        self.forget(witnessed);
        while self.released.len() > limit {
            self.closed = self.closed.max(self.released.values().min().copied());
            self.forget(witnessed);
        }
    }

    fn forget(&mut self, witnessed: Option<Timestamp>) {
        let shut = self.closed.max(witnessed);
        if self.released.values().any(|window| Some(*window) <= shut) {
            self.released = std::mem::take(&mut self.released).into_iter().filter(|(_, window)| Some(*window) > shut).collect();
        }
    }

    /// A window after every key of `name`, for a pin that the writer itself orders now.
    pub fn next_window(&self, name: &str, witnessed: Option<Timestamp>) -> Timestamp {
        let last = self.held.get(name).map(|pin| pin.admit_before).max(self.released.get(name).copied())
            .max(self.closed).max(witnessed);
        PinKey::window(last.unwrap_or(Timestamp(0)))
    }

    fn end(&mut self, key: &PinKey, witnessed: Option<Timestamp>, limit: usize) -> bool {
        let held = self.held.get(&key.name).is_some_and(|pin| pin.admit_before <= key.admit_before);
        if held {
            self.held.remove(&key.name);
        }
        if self.shut(&key.name, key.admit_before, witnessed) {
            return held;
        }
        self.released.insert(key.name.clone(), key.admit_before);
        self.lapse(witnessed, limit);
        true
    }

    fn shut(&self, name: &str, window: Timestamp, witnessed: Option<Timestamp>) -> bool {
        Some(window) <= self.closed.max(witnessed).max(self.released.get(name).copied())
    }

    fn take(&mut self, name: String, pin: HistoryPinState, limits: PinLimits, witnessed: Option<Timestamp>) -> Result<bool> {
        check_window(pin)?;
        let closed = |message| Err(Anomaly::from_code(OUT_OF_WINDOW, message).with_context("pin", name.as_str().into()));
        let held = self.held.get(&name).copied();
        // Another request cannot take over an armed pin: the first request's answer would then settle nothing, and its
        // holder would never learn it.
        let taken_over = held.is_some_and(|held| {
            pin.settling.is_some_and(|settling| held.settling.is_some_and(|armed| !armed.names(&settling.request) || armed.on != settling.on))
                || pin.account.is_some_and(|account| held.account.is_none_or(|charged| charged.id != account.id))
        });
        // A renewal keeps the position, the later expiry, the first arming, and the account it does not name.
        let pin = held.map_or(pin, |held| HistoryPinState {
            at: held.at.or(pin.at), expires: held.expires.max(pin.expires), settling: renewed_arming(held.settling, pin.settling),
            account: pin.account.or(held.account), ..pin
        });
        if let Some(held) = held {
            if held == pin {
                return Ok(false);
            }
            if held.cursor_started.is_none() && pin.admit_before < held.admit_before {
                return closed("The pin was renewed under a later admission window");
            }
            if taken_over || held.cursor_started.is_some() || held.admit_before == pin.admit_before
                || (held.time, held.after, held.class) != (pin.time, pin.after, pin.class)
            {
                return Err(Anomaly::from_code(CONFLICT, "A pin of that name holds another cut, class, expiry, arming or account")
                    .with_context("pin", name.into()));
            }
        }
        if self.released.get(&name).is_some_and(|released| pin.admit_before <= *released) {
            return closed("The pin was released");
        }
        if self.shut(&name, pin.admit_before, witnessed) {
            return closed("The pin's admission window has passed");
        }
        if !pin.holds(witnessed) {
            return Err(Anomaly::from_code(PIN_EXPIRY, "The pin would expire before it is held").with_context("pin", name.into()));
        }
        if held.is_none()
            && let Some(account) = pin.account
            && slots(self.held.values().filter(|held| held.account.is_some_and(|charged| charged.id == account.id))
                .map(|held| held.settling).chain([pin.settling])) > account.quota as usize
        {
            return Err(account_refusal(account, &name));
        }
        self.admit(name, pin, limits)?;
        Ok(true)
    }

    /// Folds a cursor enrollment recorded at `position`, or a move of that same enrollment.
    pub fn take_cursor(
        &mut self, name: String, pin: HistoryPinState, limits: PinLimits, position: u64, witnessed: Option<Timestamp>,
    ) -> Result<()> {
        self.expire(witnessed);
        let conflict = || Anomaly::from_code(CONFLICT, "The cursor pin does not advance its live enrollment")
            .with_context("pin", name.as_str().into());
        let (Some(started), Some(after), Some(enrolled)) = (pin.cursor_started, pin.after, pin.at) else {
            return Err(conflict());
        };
        // A cursor enrollment is owned by its live consumer and lapses within ten minutes: it is always a read hold.
        if pin.class != PinClass::Read || after >= position || enrolled > position {
            return Err(conflict());
        }
        if !pin.holds(witnessed) {
            return Err(Anomaly::from_code(PIN_EXPIRY, "The pin would expire before it is held"));
        }
        let held = self.held.get(&name).copied();
        if enrolled == position {
            let window = CursorPinWindow::starting(started, (after != 0).then_some(pin.time))?;
            // SHARD-v2 R62: a consumer near its pin's lapse enrolls a fresh hold at its current cursor, which supersedes the old one
            // in the same slot. The new hold starts above the old one's cut, so the floor never moves down and no gap opens, and it
            // is a new enrollment with its own fixed window: the old hold's deadline is dropped with it, never extended.
            let supersedes = held.is_none_or(|held| held.cursor_started.is_some() && held.at < pin.at
                && held.after <= pin.after && pin.time >= held.time && pin.expires >= held.expires);
            if window.expires != pin.expires || !supersedes {
                return Err(conflict());
            }
        } else if !held.is_some_and(|held| held.at == pin.at && held.cursor_started == pin.cursor_started
            && held.class == pin.class && held.expires == pin.expires && held.after < pin.after && pin.time >= held.time)
        {
            return Err(conflict());
        }
        self.admit(name, pin, limits)
    }

    /// Takes the slot of `name` in its class. A pin never competes with the one it replaces.
    fn admit(&mut self, name: String, pin: HistoryPinState, limits: PinLimits) -> Result<()> {
        let others = self.held.iter().filter(|(held, other)| other.class == pin.class && **held != name)
            .map(|(_, other)| other.settling);
        if slots(others.chain([pin.settling])) > limits.of(pin.class) {
            return Err(capacity_refusal(pin.class, &name));
        }
        self.held.insert(name, pin);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history_pin::{DEFAULT_PIN_LIMITS, PinAccount, SettlesOn, refused_account, refused_class, settling_key};

    const ONE_EACH: PinLimits = PinLimits { read: 1, durable: 1, system: 1 };

    fn pin(window: i64, expires: i64) -> HistoryPinState {
        HistoryPinState {
            time: Timestamp(0), expires: Timestamp(expires), at: None, after: Some(1), cursor_started: None,
            class: PinClass::Read, admit_before: Timestamp(window), settling: None, account: None,
        }
    }

    fn key(name: &str, window: i64) -> PinKey { PinKey { name: name.into(), admit_before: Timestamp(window) } }

    /// Any order of requests, duplicates and late arrivals, with room for two remembered releases.
    #[test]
    fn no_schedule_returns_a_released_pin_or_overfills_a_class() {
        let limits = PinLimits { read: 1, durable: 2, system: 1 };
        let classes = [PinClass::Read, PinClass::Durable, PinClass::System];
        let mut seed = 20_261_219_u64;
        let mut draw = |below: i64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            i64::try_from(seed >> 33).unwrap() % below
        };
        let (mut admitted, mut evicted) = (0, false);
        for _ in 0..200 {
            let (mut leases, mut now, mut ended) = (PinLeases::default(), 0, Vec::new());
            for _ in 0..60 {
                let (name, window) = (draw(5).to_string(), now - 4 + draw(16));
                match draw(5) {
                    0 => {
                        now += draw(4);
                        leases.lapse(Some(Timestamp(now)), 2);
                    },
                    1 | 2 => {
                        leases.end(&key(&name, window), Some(Timestamp(now)), 2);
                        ended.push((name, Timestamp(window)));
                    },
                    _ => {
                        let pin = HistoryPinState { class: classes[usize::try_from(draw(3)).unwrap()], ..pin(window, now + draw(12)) };
                        admitted += usize::from(leases.take(name, pin, limits, Some(Timestamp(now))).is_ok());
                    },
                }
                assert!(leases.held.iter().all(|(name, pin)| pin.holds(Some(Timestamp(now)))
                    && ended.iter().all(|(ended, window)| ended != name || pin.admit_before > *window)), "{leases:?} after {ended:?}");
                for class in classes {
                    assert!(leases.held.values().filter(|pin| pin.class == class).count() <= limits.of(class), "{leases:?}");
                }
                assert!(leases.released.len() <= 2);
                evicted |= leases.closed.is_some();
            }
        }
        assert!(admitted > 1_000 && evicted, "the schedules reach admissions ({admitted}) and the released-key bound");
    }

    #[test]
    fn a_swap_is_all_or_nothing_and_reports_whether_it_changed_the_register() {
        let mut leases = PinLeases::default();
        assert!(leases.swap(&[], vec![("a".into(), pin(10, 20))], ONE_EACH, None).unwrap());
        assert!(!leases.swap(&[], vec![("a".into(), pin(10, 20))], ONE_EACH, None).unwrap(), "a repeat needs no record");
        let before = leases.clone();
        assert!(leases.swap(&[], vec![("b".into(), pin(10, 20))], ONE_EACH, None).is_err());
        assert!(leases.swap(&[key("a", 10)], vec![("b".into(), pin(30, 5))], ONE_EACH, Some(Timestamp(5))).is_err());
        assert_eq!(leases, before);
        assert!(leases.swap(&[key("a", 10)], vec![("b".into(), pin(10, 20))], ONE_EACH, None).unwrap(), "a full class still swaps");
        assert!(!leases.swap(&[key("a", 10)], Vec::new(), ONE_EACH, None).unwrap(), "a repeated release needs no record");
    }

    #[test]
    fn each_class_refuses_only_its_own_holders_and_names_no_other() {
        use crate::history_pin::{PinOccupancy, PinRegister};

        let classes = [PinClass::Read, PinClass::Durable, PinClass::System];
        let mut leases = PinLeases::default();
        for class in classes {
            assert!(leases.swap(&[], vec![(class.name().into(), HistoryPinState { class, ..pin(10, 20) })], ONE_EACH, None).unwrap());
        }
        let occupancy = PinOccupancy::of(leases.held.values(), None);
        assert_eq!(occupancy, PinOccupancy { read: 1, durable: 1, system: 1 });
        assert_eq!(PinRegister { limits: DEFAULT_PIN_LIMITS, occupancy }.free(PinClass::Read), DEFAULT_PIN_LIMITS.read - 1);
        assert_eq!(PinRegister { limits: ONE_EACH, occupancy }.free(PinClass::Durable), 0);
        for class in classes {
            let full = leases.swap(&[], vec![("new".into(), HistoryPinState { class, ..pin(10, 20) })], ONE_EACH, None).unwrap_err();
            assert_eq!(refused_class(&full), Some(class));
            assert_eq!(full.context.get("pin").and_then(|pin| pin.as_str()), Some("new"), "the refusal names the requesting holder");
            assert_eq!(full.context.len(), 2, "the refusal discloses no other holder and no count");
        }
        let reclassed = HistoryPinState { class: PinClass::Durable, ..pin(11, 20) };
        assert_eq!(leases.swap(&[], vec![("read".into(), reclassed)], ONE_EACH, None).unwrap_err().code, CONFLICT);
        assert!(leases.swap(&[], vec![("new".into(), pin(21, 30))], ONE_EACH, Some(Timestamp(20))).unwrap(), "an expired pin frees its slot");
        assert_eq!(PinOccupancy::of(leases.held.values(), None).read, 1);
    }

    #[test]
    fn a_renewal_keeps_the_first_records_position_and_its_slot() {
        let mut leases = PinLeases::default();
        let first = HistoryPinState { at: Some(3), ..pin(10, 20) };
        leases.swap(&[], vec![("feed".into(), first)], ONE_EACH, None).unwrap();
        let renewal = HistoryPinState { at: Some(9), ..pin(15, 40) };
        assert!(leases.swap(&[], vec![("feed".into(), renewal)], ONE_EACH, None).unwrap());
        assert_eq!(leases.held.get("feed"), Some(&HistoryPinState { at: Some(3), ..renewal }));
        assert_eq!(leases.swap(&[], vec![("feed".into(), first)], ONE_EACH, None).unwrap_err().code, OUT_OF_WINDOW, "the first request repeats late");
        let moved = HistoryPinState { after: Some(2), ..pin(16, 40) };
        assert_eq!(leases.swap(&[], vec![("feed".into(), moved)], ONE_EACH, None).unwrap_err().code, CONFLICT);
        let longer = HistoryPinState { expires: Timestamp(50), ..renewal };
        assert_eq!(leases.swap(&[], vec![("feed".into(), longer)], ONE_EACH, None).unwrap_err().code, CONFLICT, "a key is used once");
    }

    #[test]
    fn a_lapsed_pin_stays_ended_though_it_lapsed_inside_its_window() {
        let mut leases = PinLeases::default();
        assert!(leases.swap(&[], vec![("read".into(), pin(50, 20))], ONE_EACH, None).unwrap());
        leases.expire(Some(Timestamp(20)));
        assert_eq!(leases.held.get("read"), None);
        let late = |leases: &mut PinLeases, window| leases.swap(&[], vec![("read".into(), pin(window, 90))], ONE_EACH, Some(Timestamp(20)));
        assert_eq!(late(&mut leases, 40).unwrap_err().code, OUT_OF_WINDOW, "an earlier request under the name arrives late");
        assert!(late(&mut leases, 60).unwrap());
    }

    #[test]
    fn a_pin_its_requests_receipt_freed_is_not_taken_again_by_a_late_request() {
        let (append, other) = (settling_key(b"append"), settling_key(b"other"));
        let armed = |on| HistoryPinState { settling: Some(PinSettling { request: append, on, fence: Timestamp(500) }), ..pin(10, 20) };
        for (on, committed) in [(SettlesOn::Refusal, false), (SettlesOn::Commit, true)] {
            let mut leases = PinLeases::default();
            leases.swap(&[], vec![("a".into(), armed(on))], ONE_EACH, None).unwrap();
            leases.settle(&other, committed, None);
            assert_eq!(leases.held.get("a"), Some(&armed(on)), "another request's receipt settles nothing");
            leases.settle(&append, committed, None);
            assert!(leases.held.is_empty());
            assert_eq!(leases.swap(&[], vec![("a".into(), armed(on))], ONE_EACH, None).unwrap_err().code, OUT_OF_WINDOW);
            assert!(leases.swap(&[], vec![("a".into(), pin(11, 20))], ONE_EACH, None).unwrap());
        }
        let mut leases = PinLeases::default();
        leases.swap(&[], vec![("a".into(), armed(SettlesOn::Refusal))], ONE_EACH, None).unwrap();
        leases.swap(&[], vec![("a".into(), pin(11, 15))], ONE_EACH, None).unwrap();
        let renewed = leases.held["a"];
        assert_eq!((renewed.settling, renewed.expires), (armed(SettlesOn::Refusal).settling, Timestamp(20)),
            "a renewal keeps the arming and never shortens the hold");
        leases.settle(&append, true, None);
        assert!(leases.held["a"].settling.is_none(), "the applied append records it");
        assert!(!leases.swap(&[], vec![("a".into(), HistoryPinState { settling: renewed.settling, ..pin(11, 15) })], ONE_EACH, None).unwrap());
        assert!(leases.held["a"].settling.is_none(), "a late repeat does not arm a recorded pin again");
    }

    #[test]
    fn an_unanswered_request_settles_at_its_fence_and_ends_the_keys_it_frees() {
        let append = settling_key(b"append");
        let armed = |on, fence| HistoryPinState { settling: Some(PinSettling { request: append, on, fence: Timestamp(fence) }), ..pin(60, 100) };
        let limits = PinLimits { read: 2, durable: 1, system: 1 };
        let mut leases = PinLeases::default();
        leases.swap(&[], vec![("new".into(), armed(SettlesOn::Refusal, 40)), ("old".into(), armed(SettlesOn::Commit, 45))], limits, None).unwrap();
        assert_eq!(leases.arm_fence(&append).map(|settling| settling.fence), Some(Timestamp(40)), "the earliest fence bounds the request");
        leases.expire(Some(Timestamp(39)));
        assert_eq!(leases.held.len(), 2, "below its fence the request may still be ordered");
        leases.expire(Some(Timestamp(40)));
        assert!(!leases.held.contains_key("new") && leases.held["old"].settling.is_none());
        assert!(leases.request_refused(&append, Some(Timestamp(99))) && !leases.request_refused(&append, Some(Timestamp(100))));
        let late = leases.swap(&[], vec![("new".into(), armed(SettlesOn::Refusal, 400))], limits, Some(Timestamp(40)));
        assert_eq!(late.unwrap_err().code, OUT_OF_WINDOW, "a late repeat of the placement takes no slot");
    }

    /// K1 arms the live pin of K0 (Bijection.Laws.Lease `arm_keeps_first`): K0's answer must still settle it.
    #[test]
    fn a_renewal_never_takes_over_another_requests_arming_or_account() {
        let (first, second) = (settling_key(b"first"), settling_key(b"second"));
        let arm = |request, on| Some(PinSettling { request, on, fence: Timestamp(500) });
        let named = |window, settling, account| HistoryPinState { settling, account, ..pin(window, 100) };
        let orders = Some(PinAccount::of(b"orders", 1));
        let holding = |held| {
            let mut leases = PinLeases::default();
            leases.swap(&[], vec![("p".into(), held)], ONE_EACH, None).unwrap();
            leases
        };
        let renew = |leases: &mut PinLeases, renewal| leases.swap(&[], vec![("p".into(), renewal)], ONE_EACH, None).map_err(|error| error.code);
        let mut armed = holding(named(10, arm(first, SettlesOn::Commit), orders));
        for other in [arm(second, SettlesOn::Commit), arm(second, SettlesOn::Refusal), arm(first, SettlesOn::Refusal)] {
            assert_eq!(renew(&mut armed, named(11, other, None)), Err(CONFLICT), "the first arming stands");
        }
        assert_eq!(renew(&mut armed, named(11, None, Some(PinAccount::of(b"invoices", 8)))), Err(CONFLICT), "a pin never moves between accounts");
        assert_eq!(renew(&mut armed, named(11, arm(first, SettlesOn::Commit), None)), Ok(true), "the same request may renew its pin");
        armed.settle(&first, false, None);
        assert_eq!(renew(&mut armed, named(12, arm(second, SettlesOn::Commit), None)), Ok(true), "a settled pin may be armed again");
        assert_eq!(armed.held["p"].settling, arm(second, SettlesOn::Commit));
        assert_eq!(renew(&mut holding(pin(10, 100)), named(11, None, orders)), Err(CONFLICT), "an uncharged pin joins no account");
    }

    /// Each request replaces a pin within full quotas, so the class holds both pins until it settles. Whatever the
    /// requests' answers are, and in whatever order they come, the class and every account stay within their limits.
    #[test]
    fn a_handover_takes_one_slot_of_its_class_and_never_passes_a_limit_however_it_settles() {
        use crate::history_pin::PinOccupancy;

        let limits = PinLimits { read: 2, durable: 1, system: 1 };
        let requests = [settling_key(b"orders"), settling_key(b"invoices")];
        let accounts = [PinAccount::of(b"orders", 1), PinAccount::of(b"invoices", 1)];
        let take = |leases: &mut PinLeases, name: &str, table: usize, on| leases.swap(&[], vec![(name.into(), HistoryPinState {
            settling: Some(PinSettling { request: requests[table], on, fence: Timestamp(500) }), account: Some(accounts[table]), ..pin(10, 100)
        })], limits, None);
        let mut pending = PinLeases::default();
        take(&mut pending, "old-0", 0, SettlesOn::Commit).unwrap();
        take(&mut pending, "new-0", 0, SettlesOn::Refusal).unwrap();
        take(&mut pending, "old-1", 1, SettlesOn::Commit).expect("the pending replacement of another table takes no slot");
        take(&mut pending, "new-1", 1, SettlesOn::Refusal).unwrap();
        assert_eq!(PinOccupancy::of(pending.held.values(), None).read, 2);
        assert_eq!(refused_class(&pending.swap(&[], vec![("third".into(), pin(10, 100))], limits, None).unwrap_err()), Some(PinClass::Read));
        for order in [[0, 1], [1, 0]] {
            for answers in [[false, false], [false, true], [true, false], [true, true]] {
                let mut leases = pending.clone();
                for table in order {
                    leases.settle(&requests[table], answers[table], None);
                }
                assert_eq!(leases.held.len(), 2, "each table keeps one pin: {leases:?}");
                for (table, applied) in answers.into_iter().enumerate() {
                    let held = &leases.held[&format!("{}-{table}", if applied { "new" } else { "old" })];
                    assert_eq!((held.settling, held.account), (None, Some(accounts[table])), "a settled pin stays charged to its account");
                }
            }
        }
    }

    #[test]
    fn an_account_holds_at_most_its_quota_and_a_replacement_in_one_request_takes_its_slot_over() {
        let limits = PinLimits { read: 8, durable: 8, system: 8 };
        let account = Some(PinAccount::of(b"orders", 1));
        let armed = |request: &[u8], on| HistoryPinState {
            settling: Some(PinSettling { request: settling_key(request), on, fence: Timestamp(500) }), account, ..pin(10, 20)
        };
        let holding = |held| {
            let mut leases = PinLeases::default();
            leases.swap(&[], vec![("old".into(), held)], limits, None).unwrap();
            leases
        };
        let take = |leases: &PinLeases, new, witnessed| leases.clone().swap(&[], vec![("new".into(), new)], limits, witnessed);
        let plain = HistoryPinState { account, ..pin(30, 40) };
        let held = holding(HistoryPinState { account, ..pin(10, 20) });
        let full = take(&held, plain, None).unwrap_err();
        assert_eq!(refused_account(&full), account.map(|account| account.id), "the refusal names the account, not the class");
        assert_eq!(refused_class(&full), None);
        let other = HistoryPinState { account: Some(PinAccount::of(b"invoices", 1)), ..plain };
        assert!(take(&held, other, None).unwrap(), "accounts never share a quota");
        assert!(take(&held, plain, Some(Timestamp(20))).unwrap(), "an expired pin charges nothing");
        let releasing = holding(armed(b"append", SettlesOn::Commit));
        assert!(take(&releasing, armed(b"append", SettlesOn::Refusal), None).unwrap(),
            "the request that releases the account's pin may place its replacement");
        assert!(take(&releasing, armed(b"other", SettlesOn::Refusal), None).is_err());
    }

    #[test]
    fn a_full_memory_of_releases_refuses_no_release_and_only_the_earliest_windows() {
        let mut leases = PinLeases::default();
        let limit = i64::try_from(RELEASED_PIN_LIMIT).unwrap();
        for window in 1..=limit + 1 {
            assert!(leases.swap(&[key(&format!("pin-{window}"), window)], Vec::new(), DEFAULT_PIN_LIMITS, None).unwrap());
        }
        assert_eq!((leases.released.len(), leases.closed), (RELEASED_PIN_LIMIT, Some(Timestamp(1))));
        let mut take = |name: &str, window| leases.swap(&[], vec![(name.into(), pin(window, 10_000))], DEFAULT_PIN_LIMITS, None).is_ok();
        assert!(!take("pin-1", 1), "a forgotten release still refuses its key");
        assert!(!take("other", 1));
        assert!(take("other", 2));
        assert!(!take("pin-2", 2));
        assert!(take("pin-2", 3), "a released name is taken again under a later window");
    }

    #[test]
    fn the_writers_own_window_follows_every_key_of_the_name() {
        let mut leases = PinLeases::default();
        for expires in [50, 10_000_000_000] {
            let window = leases.next_window("nightly", Some(Timestamp(5)));
            assert!(leases.swap(&[], vec![("nightly".into(), pin(window.0, expires))], ONE_EACH, Some(Timestamp(5))).unwrap());
            assert!(leases.swap(&[PinKey { name: "nightly".into(), admit_before: window }], Vec::new(), ONE_EACH, Some(Timestamp(5))).unwrap());
        }
    }
}
