//! Named holds on a database's own history.
//!
//! A pin keeps the history floor, and with it the compaction horizon, at or below its time until it is released or
//! expires. It holds the database's own files, so erasure reaches what it keeps as it reaches any other history.
//! A pin expires once the folded keeper-witnessed lower bound on now reaches its expiry: never by a node's clock, nor
//! by a batch's system time, which a writer's clock stamps. Writer, followers and roots fold the same witnesses, so
//! they drop a pin alike. Each pin is counted in the register class its holder declared (R45), and every settlement outcome
//! fits its class budget. Both sides of a pending replacement hold until the request settles.
//! A pin past its expiry is also inert with nothing folded: what decides retention or schedules work from pins reads
//! [`DbHead::live_pins`], which also takes a keeper-witnessed lower bound its caller fetched itself, so a collector
//! that asks the keepers for a witness lets a parked database's expired pin go without a write.
//! An early release logs `HistoryPinReleased`. A late placement that adds evidence logs `HistoryPinRejected`.
//! A conflict that leaves the fences unchanged needs no record.
//! A pin may name the submission whose receipt settles it ([`rtdb_history::history_pin::PinSettling`]): folding that
//! receipt frees or records the pin ([`DbHead::settle_pins`]), on the writer and every replica alike. A definite refusal
//! that folds no receipt (an answered refusal, or an error the adapter fixed as not applied) logs
//! `HistoryPinRequestRefused`: it settles the pins as the refusal does and fences the request until the placements it
//! freed would have expired, so no later attempt under that key applies and records a freed pin. No release the holder
//! sends is needed. A request that is never answered at all settles by its arm's fence: once the folded keeper-witnessed
//! lower bound reaches it, the register settles the request as that definite refusal would ([`Retention::expire_pins`],
//! `PinFenceSettlement`). So an armed pin waits for its request's evidence and is decided kept or released by it; only an
//! unarmed pin ends by its own expiry.

use rtdb_history::history_pin::{
    HistoryPinState, PinAccountAsked, PinExpiry, PinLimits, PinRegister, PinRejection, PinSettling, check_window,
    fold_cursor_pin, fold_pin, past_fence, placement_stands_until, settle_pin,
    settling_key,
};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_domain::lapse::WitnessedLower};

use crate::history::DbHead;

use super::Retention;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placing;
use placing::{Placing, fenced_until, judge, latest_freed};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod register_step;
use register_step::Receipt;

impl DbHead {
    /// The greater of the folded witnessed lower bound and `fetched`, one that the caller fetched itself.
    fn furthest_lower(&self, fetched: Option<WitnessedLower>) -> Option<WitnessedLower> {
        let folded = self.witnessed_lower();
        if register_step::is_further(folded.map(WitnessedLower::as_micros), fetched.map(WitnessedLower::as_micros)) { fetched } else { folded }
    }

    /// The pin `name`, while it holds.
    pub fn pin(&self, name: &str) -> Option<HistoryPinState> {
        self.index.retention.pins.get(name).copied().filter(|pin| pin.holds(self.witnessed_lower()))
    }

    /// The lowest time any pin still holds, which the history floor and the compaction horizon stay at or below.
    pub fn oldest_pin(&self) -> Option<Timestamp> {
        self.index.retention.pins.values().filter(|pin| pin.holds(self.witnessed_lower()))
            .fold(None, |oldest, pin| Some(register_step::oldest_time(oldest, pin.time.0))).map(Timestamp)
    }

    /// The pins that still hold, by name.
    pub fn pins(&self) -> impl Iterator<Item = (&String, HistoryPinState)> + '_ {
        self.index.retention.pins.iter().filter(|(_, pin)| pin.holds(self.witnessed_lower())).map(|(name, pin)| (name, *pin))
    }

    /// The pin register as an operator reads it: each class's budget and its live members, and each
    /// asked quota account's, judged as [`Self::live_pins`] judges ([`PinRegister::read`]).
    pub fn pin_register(&self, asked: &[PinAccountAsked], witnessed: Option<WitnessedLower>) -> PinRegister {
        PinRegister::read(self.index.limits.pins, &self.index.retention.pins, asked, self.furthest_lower(witnessed))
    }

    /// This head after the receipt of the transaction keyed `transaction_key` settled the pins it arms: a refusal frees
    /// the placements it carried, a commit records them and frees the recorded pins it releases. Writer, followers and
    /// roots fold the receipt alike, so they settle alike.
    /// Refuses the commit of a request that a refusal fenced and whose fence still holds: its placements are freed, so no order
    /// of the log has both. The fence of a request whose refusal freed no placement is not kept, so that case is not seen here.
    pub fn settle_pins(&self, transaction_key: &[u8], committed: bool) -> Result<Self> {
        let request = settling_key(transaction_key);
        match register_step::receipt(committed, self.request_refused(&request, None), self.arms(&request)) {
            Receipt::Contradicts => Err(Anomaly::from_code(crate::errors::TRANSACTION_ORDER,
                "A transaction committed after the history pins armed on it were settled as its refusal")),
            Receipt::Unchanged => Ok(self.clone()),
            Receipt::Settles => {
                let mut head = self.clone();
                std::sync::Arc::make_mut(&mut head.index).retention.settle_pins(&request, committed);
                Ok(head)
            }
        }
    }

    /// Like [`Self::settle_pins`], returning `meta` unchanged without cloning when no pin or fence is affected.
    pub fn settle_pins_arc(meta: std::sync::Arc<Self>, transaction_key: &[u8], committed: bool) -> Result<std::sync::Arc<Self>> {
        if register_step::settles_nothing(meta.index.retention.pins.is_empty(), meta.index.retention.refused.is_empty()) {
            return Ok(meta);
        }
        let request = settling_key(transaction_key);
        match register_step::receipt(committed, meta.request_refused(&request, None), meta.arms(&request)) {
            Receipt::Contradicts => Err(Anomaly::from_code(crate::errors::TRANSACTION_ORDER,
                "A transaction committed after the history pins armed on it were settled as its refusal")),
            Receipt::Unchanged => Ok(meta),
            Receipt::Settles => {
                let mut head = (*meta).clone();
                std::sync::Arc::make_mut(&mut head.index).retention.settle_pins(&request, committed);
                Ok(std::sync::Arc::new(head))
            }
        }
    }

    /// Whether a pin is armed on `request`, on either receipt.
    fn arms(&self, request: &[u8; 32]) -> bool {
        self.index.retention.pins.values().any(|pin| register_step::is_armed(pin.settling.map(|arm| arm.names(request))))
    }

    /// Whether a pin arms a settlement on the transaction keyed `transaction_key`: what a definite refusal of that
    /// transaction with no receipt must settle by a logged `HistoryPinRequestRefused`.
    pub fn arms_pins(&self, transaction_key: &[u8]) -> bool {
        self.arms(&settling_key(transaction_key))
    }

    /// Whether a live placement is armed on the refusal of the transaction keyed `transaction_key`: what its definite
    /// refusal would free and fence.
    pub fn arms_placements(&self, transaction_key: &[u8]) -> bool {
        let request = settling_key(transaction_key);
        self.pins().any(|(_, pin)| register_step::is_armed(pin.settling.map(|arm| arm.places_for(&request))))
    }

    /// The earliest fence among the pins armed on the transaction keyed `transaction_key`: a fresh attempt under that key
    /// is ordered only within it (`WriterCore::require_within_arm_fence`), so no grant orders it once the folded
    /// witnessed lower bound reaches it and the register settles it (`PinFenceSettlement`).
    pub fn arm_fence(&self, transaction_key: &[u8]) -> Option<rtdb_history::history_pin::PinSettling> {
        let request = settling_key(transaction_key);
        self.index.retention.pins.values().filter_map(|pin| pin.settling).filter(|settling| settling.names(&request))
            .fold(None, |first: Option<PinSettling>, arm| {
                if register_step::is_earlier_fence(first.map(|first| first.fence.0), arm.fence.0) { Some(arm) } else { first }
            })
    }

    /// The keeper witness below which a record that places or renews the pin `name` folds as this head judges it
    /// ([`placement_stands_until`]).
    pub fn placement_stands_until(&self, name: &str, expires: Timestamp, settling: Option<PinSettling>) -> Timestamp {
        let held = self.pin(name);
        let own = settling.into_iter().chain(held.and_then(|held| held.settling));
        let siblings = self.pins().filter_map(|(_, pin)| pin.settling)
            .filter(|arm| register_step::is_armed(settling.map(|asked| arm.names(&asked.request))));
        placement_stands_until(expires, held, own.chain(siblings).map(|arm| arm.fence))
    }

    /// Whether a definite refusal fenced the transaction keyed `transaction_key` and the fence still holds at the folded
    /// witnessed lower bound or at `witnessed`, a keeper-witnessed lower bound the caller fetched: a fresh attempt
    /// under that key is refused, never applied, so no placement the refusal freed is recorded by a later retry
    /// (RTDB.Core.PinSettlement `freed_placement_never_recorded`).
    pub fn pin_request_refused(&self, transaction_key: &[u8], witnessed: Option<WitnessedLower>) -> bool {
        self.request_refused(&settling_key(transaction_key), witnessed)
    }

    /// Whether a settling request digest `request` is fenced by a definite refusal at the folded witnessed lower bound
    /// or `witnessed`.
    pub fn request_refused(&self, request: &[u8; 32], witnessed: Option<WitnessedLower>) -> bool {
        self.index.retention.is_request_refused(request, self.furthest_lower(witnessed))
    }

    /// Whether `name` was closed before its acquire folded (`[close, acquire]`) and its tombstone still holds at the
    /// folded witnessed lower bound or `witnessed`.
    pub fn pin_closed(&self, name: &str, witnessed: Option<WitnessedLower>) -> bool {
        self.index.retention.is_closed(name, self.furthest_lower(witnessed))
    }

    /// The refusal and any expiry evidence owed before answering it, at this folded head.
    pub fn pin_rejection(&self, name: &str, expires: Timestamp, settling: Option<PinSettling>) -> Result<Option<PinRejection>> {
        let register = &self.index.retention;
        register.closed.rejection(name, expires, settling, self.witnessed_lower(), |key| register.refused.get(key).copied())
    }

    /// The pins that still hold by name, judged against the greater of the folded witnessed lower bound and `witnessed`,
    /// a keeper-witnessed lower bound on now the caller fetched itself (never a node's clock), though nothing folded it.
    /// Every decision on retention reads these.
    pub fn live_pins(&self, witnessed: Option<WitnessedLower>) -> impl Iterator<Item = (&String, HistoryPinState)> + '_ {
        let lo = self.furthest_lower(witnessed);
        self.index.retention.pins.iter().filter(move |(_, pin)| pin.holds(lo)).map(|(name, pin)| (name, *pin))
    }
}

impl Retention {
    pub(crate) fn is_closed(&self, name: &str, witnessed_lo: Option<WitnessedLower>) -> bool {
        self.closed.holds(name, witnessed_lo)
    }

    pub(crate) fn is_request_refused(&self, request: &[u8; 32], witnessed_lo: Option<WitnessedLower>) -> bool {
        register_step::stays_fenced(self.refused.get(request).map(|until| rtdb_domain::lapse::lapsed(*until, witnessed_lo)))
    }

    pub(crate) fn reject_pin(&mut self, record: PinExpiry, lo: Option<WitnessedLower>) -> Result<()> {
        let refused = &mut self.refused;
        if !record.apply(&mut self.closed, lo, move |key| refused.get_mut(key)) {
            return Err(Anomaly::from_code(crate::errors::TRANSACTION_ORDER,
                "A rejected placement must extend an existing pin fence"));
        }
        Ok(())
    }

    pub(crate) fn apply_cursor_pin(
        &mut self, name: String, pin: HistoryPinState, position: u64, witnessed_lo: Option<WitnessedLower>, limit: PinLimits,
    ) -> Result<()> {
        self.expire_pins(witnessed_lo);
        if self.closed.rejects(&name, pin.expires, witnessed_lo) {
            return Ok(());
        }
        let pin = fold_cursor_pin(&name, pin, self.pins.iter(), limit, position, witnessed_lo)?;
        self.pins.insert(name, pin);
        Ok(())
    }

    pub(crate) fn apply_pin(&mut self, name: String, pin: HistoryPinState, witnessed_lo: Option<WitnessedLower>, limit: PinLimits) -> Result<()> {
        check_window(pin, witnessed_lo)?;
        self.expire_pins(witnessed_lo);
        // Out-of-order `[close, acquire]`: a pin released before its acquire folded stays closed and never takes a slot.
        if self.closed.rejects(&name, pin.expires, witnessed_lo) {
            return Ok(());
        }
        let refused = pin.settling.is_some_and(|arm| self.is_request_refused(&arm.request, witnessed_lo));
        match judge(pin, self.pins.get(&name).copied(), refused, witnessed_lo.map(WitnessedLower::as_micros)) {
            Placing::Fenced(request) => { self.fence(request, Some(pin.expires)); return Ok(()); }
            Placing::Settles(request) => {
                self.settle_refused(&request);
                self.fence(request, Some(pin.expires));
                return Ok(());
            }
            Placing::Nothing => return Ok(()),
            Placing::Judged => {}
        }
        let pin = fold_pin(&name, pin, self.pins.iter(), limit, witnessed_lo)?;
        self.pins.insert(name, pin);
        // The writer refuses an arming whose fence has passed (`check_arm`); a replay folds one that passed by its own
        // header's witness as settled at once, so the fold stays total and agrees with the writer's.
        self.settle_past_fence(witnessed_lo);
        Ok(())
    }

    /// Settles every pin armed by `request` from its receipt ([`settle_pin`]): no holder message takes part.
    pub(crate) fn settle_pins(&mut self, request: &[u8; 32], committed: bool) {
        let armed: Vec<_> = self.pins.iter().filter(|(_, pin)| pin.settling.is_some_and(|arm| arm.names(request)))
            .map(|(name, _)| name.clone()).collect();
        for name in armed {
            self.pins = self.pins.alter(|held| held.and_then(|pin| settle_pin(pin, request, committed)), name);
        }
    }

    /// A definite refusal of `request` with no receipt ([`crate::sections::HistoryPinRequestRefused`]): its pins settle as
    /// its refusal settles them, and when it freed a live placement the request is fenced until the latest expiry among
    /// the placements it freed (RTDB.Core.PinSettlement `step` on `refuse`).
    pub(crate) fn refuse_request(&mut self, request: &[u8; 32], witnessed_lo: Option<WitnessedLower>) {
        self.expire_pins(witnessed_lo);
        self.settle_refused(request);
    }

    /// Settles `request` as definitely refused: frees its placements, keeps (disarmed) the recorded pins it would have
    /// released, and fences its key until the latest expiry among the placements it freed.
    fn settle_refused(&mut self, request: &[u8; 32]) {
        let freed = self.pins.values().fold(None, |latest, pin| latest_freed(latest, pin, request));
        self.settle_pins(request, false);
        self.fence(*request, freed);
    }

    /// Fences `request` until `until` at the least. A refusal that freed no placement fences nothing.
    fn fence(&mut self, request: [u8; 32], until: Option<Timestamp>) {
        let standing = self.refused.get(&request).copied();
        self.refused.extend(until.map(|until| (request, fenced_until(standing, until))));
    }

    /// `PinFenceSettlement`: every request an armed pin names whose fence the folded keeper-witnessed lower bound has
    /// reached was never ordered and never will be (its window ends at the fence, and every grant at or after this fold
    /// is at or past the bound), and every earlier grant's receipt is already folded and disarmed the pin. So the
    /// register settles it as a definite refusal from that evidence: decided released, never left to the pin's expiry.
    /// Judged only at the folded bound, never at one a caller fetched.
    /// The fences that the bound has passed go first. So the register that a series of witnesses leaves is the one that the
    /// greatest of them leaves, and it does not depend on how many of them a frame carried or a node folded.
    fn settle_past_fence(&mut self, witnessed_lo: Option<WitnessedLower>) {
        self.refused = self.refused.iter().filter(|(_, until)| !rtdb_domain::lapse::lapsed(**until, witnessed_lo))
            .map(|(request, until)| (*request, *until)).collect();
        let past: std::collections::BTreeSet<[u8; 32]> = self.pins.values().filter_map(|pin| pin.settling)
            .filter(|settling| past_fence(*settling, witnessed_lo)).map(|settling| settling.request).collect();
        for request in past {
            self.settle_refused(&request);
        }
    }

    pub(crate) fn release_pin(&mut self, name: &str, witnessed_lo: Option<WitnessedLower>) {
        let live = self.pins.get(name).map(|pin| pin.holds(witnessed_lo));
        self.pins.remove(name);
        if register_step::closes_name(live) {
            self.closed.close(name, witnessed_lo);
        }
        self.expire_pins(witnessed_lo);
    }

    /// Folds the witnessed lower bound into the register: unarmed pins past their expiry end, closed tombstones past
    /// their expiry compact, and every armed request past its fence settles ([`Self::settle_past_fence`]).
    pub(crate) fn expire_pins(&mut self, witnessed_lo: Option<WitnessedLower>) {
        let expired: Vec<_> = self.pins.iter().filter(|(_, held)| !held.holds(witnessed_lo))
            .map(|(name, _)| name.clone()).collect();
        for name in expired {
            self.pins.remove(&name);
        }
        self.closed.prune(witnessed_lo);
        self.settle_past_fence(witnessed_lo);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_history::history_pin::MAX_HISTORY_WINDOW;
    use rtdb_value::error::{PIN_CONFLICT, PIN_OUT_OF_WINDOW};
    use crate::{history::control_section, meta::HeadLimits, sections::{HistoryPin, HistoryPinReleased}};

    fn at_least(time: Timestamp) -> Option<WitnessedLower> { Some(WitnessedLower::from_persisted_widened(time)) }

    /// The head after folding the history pin `name` logged at `version`.
    fn pin_at(meta: &DbHead, version: u64, name: &str, time: i64, expires: i64, after: Option<u64>) -> Result<DbHead> {
        let pin = HistoryPin { name: name.into(), time, expires, after: after.map(rtdb_storage_encoding::coord::Version), original_at: None, cursor_started: None, class: rtdb_history::history_pin::PinClass::Read, settling: None, account: None };
        meta.fold_control(&control_section(&pin), version)
    }

    fn pin(meta: &DbHead, name: &str, time: i64, expires: i64) -> Result<DbHead> { pin_at(meta, 1, name, time, expires, None) }

    fn release(meta: &DbHead, name: &str) -> Result<DbHead> {
        meta.fold_control(&control_section(&HistoryPinReleased { name: name.into() }), 1)
    }

    #[test]
    fn a_refusal_precedes_expiry_and_a_witness_settles_only_a_new_live_placement() {
        use rtdb_history::history_pin::{PinClass, SettlesOn};

        let request = [6; 32];
        let pin = HistoryPinState {
            time: Timestamp(1), expires: Timestamp(20), at: None, after: None, cursor_started: None,
            class: PinClass::Read, account: None,
            settling: Some(PinSettling { request, on: SettlesOn::Refusal, fence: Timestamp(10) }),
        };
        assert_eq!(judge(pin, None, false, None), Placing::Judged);
        assert_eq!(judge(pin, None, false, Some(9)), Placing::Judged);
        assert_eq!(judge(pin, None, false, Some(10)), Placing::Settles(request));
        assert_eq!(judge(pin, Some(pin), false, Some(10)), Placing::Judged);
        assert_eq!(judge(pin, None, false, Some(20)), Placing::Nothing);
        assert_eq!(judge(pin, None, true, Some(20)), Placing::Fenced(request));

        for time in [i64::MIN, 9, 10, 19, 20, i64::MAX] {
            let lo = at_least(Timestamp(time));
            let expected = if !pin.holds(lo) {
                Placing::Nothing
            } else if past_fence(pin.settling.unwrap(), lo) {
                Placing::Settles(request)
            } else {
                Placing::Judged
            };
            assert_eq!(judge(pin, None, false, lo.map(WitnessedLower::as_micros)), expected);
        }
    }

    #[test]
    fn a_rejected_placement_cannot_create_or_shorten_a_fence_on_replay() -> Result<()> {
        use crate::sections::HistoryPinRejected;
        use rtdb_history::history_pin::{PinSettling, SettlesOn};

        let head = DbHead::genesis([1; 16]);
        let extending = |expires| control_section(&HistoryPinRejected(PinExpiry::Closed {
            name: "late".into(), expires: Timestamp(expires),
        }));
        assert!(head.fold_control(&extending(50), 1).is_err());
        let closed = release(&head, "late")?.fold_control(&extending(50), 2)?;
        assert!(closed.fold_control(&extending(49), 3).is_err());
        assert!(closed.fold_control(&extending(50), 3).is_err());
        assert!(closed.witnessed(Timestamp(50)).fold_control(&extending(90), 3).is_err());
        let request = [8; 32];
        let unknown = HistoryPinRejected(PinExpiry::Refused { request, expires: Timestamp(90) });
        assert!(closed.fold_control(&control_section(&unknown), 3).is_err());
        let arm = PinSettling { request, on: SettlesOn::Refusal, fence: Timestamp(40) };
        let rejected = closed.pin_rejection("late", Timestamp(60), Some(arm))?.unwrap();
        assert_eq!(rejected.before, Some(Timestamp(40)));
        assert!(closed.witnessed(Timestamp(40)).pin_rejection("late", Timestamp(60), Some(arm)).is_err());
        Ok(())
    }

    #[test]
    fn a_pin_holds_its_time_until_it_is_released_and_a_repeat_changes_nothing() -> Result<()> {
        let meta = pin(&pin(&DbHead::genesis([1; 16]), "nightly", 5, 100)?, "weekly", 3, 100)?;
        assert_eq!(meta.oldest_pin(), Some(Timestamp(3)));
        assert_eq!(pin(&meta, "nightly", 5, 100)?.pin("nightly").map(|held| held.time), Some(Timestamp(5)));
        assert_eq!(pin(&meta, "nightly", 6, 100).unwrap_err().code.name, "rtdb/pin-conflict");
        let released = release(&meta, "weekly")?;
        assert_eq!(released.oldest_pin(), Some(Timestamp(5)), "a release lets the floor rise to the next pin");
        assert_eq!(release(&released, "weekly")?.oldest_pin(), Some(Timestamp(5)));
        Ok(())
    }

    #[test]
    fn a_full_register_keeps_both_arms_until_receipt_or_cancellation() -> Result<()> {
        use rtdb_history::history_pin::{PinAccount, PinAccountAsked, PinClass, PinSettling, SettlesOn, settling_key};
        let limits = HeadLimits { pins: PinLimits { read: 1, durable: 1, system: 1 }, ..HeadLimits::default() };
        let account = PinAccount::of(b"table", 1);
        let asked = [PinAccountAsked { holder: b"table".to_vec(), account }];
        let arm = |meta: &DbHead, name: &str, on, at| meta.fold_control(&control_section(&HistoryPin {
            name: name.into(), time: 5, expires: 100, after: None, original_at: None, cursor_started: None,
            class: PinClass::Durable, account: Some(account),
            settling: Some(PinSettling { request: settling_key(b"append"), on, fence: Timestamp(50) }),
        }), at);
        let old = arm(&DbHead::genesis([1; 16]).with_limits(limits)?, "old", SettlesOn::Commit, 1)?;
        let both = arm(&old, "new", SettlesOn::Refusal, 2)?;
        let both = both.with_limits(limits)?;
        let smaller = HeadLimits { pins: PinLimits { durable: 0, ..limits.pins }, ..limits };
        let rejected = both.clone().with_limits(smaller).unwrap_err();
        assert_eq!(rejected.limit(), Some(rtdb_value::error::LimitKind::PinCount));
        assert_eq!(both.limits(), limits);
        let retry = arm(&both, "new", SettlesOn::Refusal, 3)?;
        assert_eq!(retry.pin_register(&asked, None), both.pin_register(&asked, None));
        let live = both.pin_register(&asked, None);
        assert_eq!((live.occupancy.durable, live.accounts[0].live), (2, 2));
        assert!(arm(&both, "extra", SettlesOn::Refusal, 3).is_err());
        let other_class = pin_at(&both, 3, "read", 5, 100, None)?;
        assert_eq!(other_class.pin_register(&[], None).occupancy.read, 1);
        for (head, survivor) in [
            (both.settle_pins(b"append", true)?, "new"),
            (both.settle_pins(b"append", false)?, "old"),
            (both.witnessed(Timestamp(50)), "old"),
        ] {
            let read = head.pin_register(&asked, None);
            assert_eq!((read.occupancy.durable, read.accounts[0].live), (1, 1));
            assert_eq!(head.pin(survivor).unwrap().account, Some(account));
        }
        Ok(())
    }

    #[test]
    fn a_folded_receipt_settles_the_pins_its_transaction_arms_and_no_holder_release_is_needed() -> Result<()> {
        use rtdb_history::history_pin::{PinClass, PinSettling, SettlesOn, settling_key};
        let armed = |meta: &DbHead, name: &str, on| meta.fold_control(&control_section(&HistoryPin {
            name: name.into(), time: 5, expires: 100, after: None, original_at: None, cursor_started: None, class: PinClass::Durable,
            settling: Some(PinSettling { request: settling_key(b"append"), on, fence: Timestamp(500) }), account: None,
        }), 1);
        let placed = armed(&DbHead::genesis([1; 16]), "placement", SettlesOn::Refusal)?;
        let both = armed(&placed, "released", SettlesOn::Commit)?;
        assert!(both.arms_pins(b"append") && !both.arms_pins(b"another append"));
        assert!(both.arms_placements(b"append") && !armed(&DbHead::genesis([1; 16]), "released", SettlesOn::Commit)?.arms_placements(b"append"));

        let refused = both.settle_pins(b"append", false)?;
        assert!(refused.pin("placement").is_none(), "the refusal frees the placement its append carried");
        assert!(refused.pin("released").is_some_and(|pin| pin.settling.is_none()), "a refused release leaves the pin held");

        let committed = both.settle_pins(b"append", true)?;
        assert!(committed.pin("placement").is_some_and(|pin| pin.settling.is_none()), "the commit records the placement");
        assert!(committed.pin("released").is_none(), "the commit frees the pin it releases");

        assert_eq!(both.settle_pins(b"another append", false)?.pins().count(), 2, "another receipt settles nothing");
        let renewed = both.fold_control(&control_section(&HistoryPin {
            name: "placement".into(), time: 5, expires: 120, after: None, original_at: None, cursor_started: None,
            class: PinClass::Durable, settling: None, account: None,
        }), 2)?;
        assert!(renewed.pin("placement").is_some_and(|pin| pin.settling.is_some()), "a renewal keeps the arming");
        Ok(())
    }

    #[test]
    fn a_definite_refusal_frees_its_placements_and_fences_its_request_until_they_would_have_expired() -> Result<()> {
        use rtdb_history::history_pin::{PinClass, PinSettling, SettlesOn, settling_key};
        use crate::sections::HistoryPinRequestRefused;
        let armed = |meta: &DbHead, name: &str, expires, on| meta.fold_control(&control_section(&HistoryPin {
            name: name.into(), time: 5, expires, after: None, original_at: None, cursor_started: None, class: PinClass::Durable,
            settling: Some(PinSettling { request: settling_key(b"append"), on, fence: Timestamp(500) }), account: None,
        }), 1);
        let placed = armed(&armed(&DbHead::genesis([1; 16]), "early", 50, SettlesOn::Refusal)?, "late", 100, SettlesOn::Refusal)?;
        let released = armed(&placed, "released", 100, SettlesOn::Commit)?;
        let refuse = |meta: &DbHead| meta.fold_control(&control_section(&HistoryPinRequestRefused { request: settling_key(b"append") }), 2);
        let refused = refuse(&released)?;
        assert!(refused.pin("early").is_none() && refused.pin("late").is_none(), "the refusal frees every placement it arms");
        assert!(refused.pin("released").is_some_and(|pin| pin.settling.is_none()), "a refused release leaves the pin held, disarmed");
        assert!(refused.pin_request_refused(b"append", None), "the request is fenced");
        assert!(refused.pin_request_refused(b"append", at_least(Timestamp(99))), "until its latest freed placement would have expired");
        assert!(!refused.pin_request_refused(b"append", at_least(Timestamp(100))));
        assert!(!refused.pin_request_refused(b"another append", None));
        let unarmed = refuse(&DbHead::genesis([1; 16]))?;
        assert!(!unarmed.pin_request_refused(b"append", None), "a refusal that frees nothing fences nothing");
        Ok(())
    }

    #[test]
    fn an_unanswered_request_settles_at_its_fence_and_never_waits_for_the_pins_expiry() -> Result<()> {
        use rtdb_history::history_pin::{PinClass, PinSettling, SettlesOn, settling_key};
        let armed = |meta: &DbHead, name: &str, key: &[u8], fence, on| meta.fold_control(&control_section(&HistoryPin {
            name: name.into(), time: 5, expires: 100, after: None, original_at: None, cursor_started: None, class: PinClass::Durable,
            settling: Some(PinSettling { request: settling_key(key), on, fence: Timestamp(fence) }), account: None,
        }), 1);
        let placed = armed(&DbHead::genesis([1; 16]), "placement", b"append", 40, SettlesOn::Refusal)?;
        let both = armed(&placed, "released", b"append", 40, SettlesOn::Commit)?;
        let other = armed(&both, "other", b"another append", 60, SettlesOn::Refusal)?;
        assert_eq!(other.arm_fence(b"append").map(|settling| settling.fence), Some(Timestamp(40)));

        let waiting = other.witnessed(Timestamp(39));
        assert!(waiting.pin("placement").is_some_and(|pin| pin.settling.is_some()), "below its fence the request may still be ordered");

        let settled = other.witnessed(Timestamp(40));
        assert!(settled.pin("placement").is_none(), "past its fence the unanswered request is refused: its placement is freed");
        assert!(settled.pin("released").is_some_and(|pin| pin.settling.is_none()), "the pin it would have released stays held, disarmed");
        assert!(settled.pin_request_refused(b"append", None), "its key is fenced");
        assert!(settled.pin_request_refused(b"append", at_least(Timestamp(99))), "until the freed placement would have expired");
        assert!(settled.pin("other").is_some_and(|pin| pin.settling.is_some()), "another request's arming waits for its own fence");
        assert!(settled.arm_fence(b"append").is_none());
        let late = settled.settle_pins(b"append", true).err().map(|error| error.code);
        assert_eq!(late, Some(crate::errors::TRANSACTION_ORDER), "a commit after its fence settled it contradicts the log");
        assert_eq!(settled.settle_pins(b"append", false)?.snapshots()?, settled.snapshots()?, "a refusal agrees with it");
        Ok(())
    }

    #[test]
    fn a_series_of_witnesses_leaves_what_the_greatest_of_them_leaves() -> Result<()> {
        use rtdb_history::history_pin::{PinClass, PinSettling, SettlesOn, settling_key};
        let armed = |meta: &DbHead, name: &str, key: &[u8], fence, expires, on| meta.fold_control(&control_section(&HistoryPin {
            name: name.into(), time: 5, expires, after: None, original_at: None, cursor_started: None, class: PinClass::Durable,
            settling: Some(PinSettling { request: settling_key(key), on, fence: Timestamp(fence) }), account: None,
        }), 1);
        let meta = armed(&DbHead::genesis([1; 16]), "early", b"append", 40, 60, SettlesOn::Refusal)?;
        let meta = armed(&meta, "late", b"append", 40, 80, SettlesOn::Refusal)?;
        let meta = armed(&meta, "released", b"append", 40, 90, SettlesOn::Commit)?;
        let meta = armed(&meta, "other", b"another append", 50, 70, SettlesOn::Refusal)?;
        let meta = pin(&release(&meta, "closed")?, "closed", 5, 65)?;
        assert!(meta.witnessed(Timestamp(45)).retention().refused.len() == 1);
        assert!(meta.witnessed(Timestamp(45)).witnessed(Timestamp(100)).retention().refused.is_empty(), "a lapsed fence is dropped");
        for first in 35..=100 {
            for last in first..=100 {
                let (whole, parts) = (meta.witnessed(Timestamp(last)), meta.witnessed(Timestamp(first)).witnessed(Timestamp(last)));
                assert_eq!(whole.snapshots()?, parts.snapshots()?, "witnesses {first} and {last}");
            }
        }
        Ok(())
    }

    #[test]
    fn a_pin_beyond_the_window_is_refused_out_of_window() -> Result<()> {
        let most = i64::try_from(MAX_HISTORY_WINDOW.as_micros()).unwrap();
        let meta = DbHead::genesis([1; 16]);
        let beyond = pin(&meta, "long", 0, most + 1).unwrap_err();
        assert_eq!(beyond.code.name, PIN_OUT_OF_WINDOW);
        assert_eq!(beyond.context.get("latest-until").and_then(|until| until.as_i64()), Some(most));
        assert_eq!(pin(&meta, "backwards", 5, 5).unwrap_err().code.name, PIN_OUT_OF_WINDOW);
        Ok(())
    }

    #[test]
    fn a_pin_expires_by_the_witnessed_lower_bound_and_never_by_the_folded_batch_time() -> Result<()> {
        let held = pin(&DbHead::genesis([1; 16]), "nightly", 0, 10)?;
        let stamped = held.advance(rtdb_storage_encoding::coord::TimedCut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 1), system_time: Timestamp(50) })?;
        assert!(stamped.pin("nightly").is_some(), "a writer's batch time past the expiry does not expire the pin");
        assert!(stamped.witnessed(Timestamp(9)).pin("nightly").is_some());
        let later = stamped.witnessed(Timestamp(10));
        assert_eq!(later.oldest_pin(), None, "the pin stops holding once the witnessed lower bound reaches its expiry");
        assert_eq!(later.witnessed(Timestamp(3)).witnessed_lo(), Some(Timestamp(10)), "the witnessed bound never falls");
        Ok(())
    }

    #[test]
    fn folding_a_widened_lower_bound_keeps_a_pin_when_raw_reaches_expiry_under_max_ahead() -> Result<()> {
        let bounds = rtdb_domain::lapse::ClockBounds::DEFAULT; // max_ahead_us = 1.5s
        let expires = 10_000_000_i64;
        let held = pin(&DbHead::genesis([1; 16]), "cursor", 0, expires)?;

        // Raw keeper reading at `expires` widens once to `expires - 1.5s < expires`: pin stays held (F15-P8-2).
        let raw_at_expiry = rtdb_domain::lapse::RawSignedLower::from_raw(Timestamp(expires))
            .widen_once(bounds)
            .unwrap();
        let folded_early = held.witnessed(raw_at_expiry.as_timestamp());
        assert!(folded_early.pin("cursor").is_some());
        assert_eq!(folded_early.witnessed_lower(), Some(raw_at_expiry));
        assert_eq!(folded_early.effective_retry_floor(), Some(raw_at_expiry.as_timestamp()));

        // Once the widened lower bound reaches `expires`, the pin lapses cleanly with zero double margin.
        let raw_past_margin = rtdb_domain::lapse::RawSignedLower::from_raw(Timestamp(expires + bounds.max_ahead_us as i64))
            .widen_once(bounds)
            .unwrap();
        let folded_expired = folded_early.witnessed(raw_past_margin.as_timestamp());
        assert_eq!(folded_expired.pin("cursor"), None);
        assert_eq!(folded_expired.effective_retry_floor(), Some(Timestamp(expires)));
        Ok(())
    }

    #[test]
    fn a_pin_name_is_reusable_at_expiry_and_release_removes_elapsed_pins() -> Result<()> {
        let held = pin(&DbHead::genesis([1; 16]), "snapshot", 0, 10)?;
        let expired = held.witnessed(Timestamp(10));
        let reused = pin_at(&expired, 2, "snapshot", 5, 15, None)?;
        assert_eq!(reused.pin("snapshot"), Some(HistoryPinState { time: Timestamp(5), expires: Timestamp(15), at: Some(2), after: None, cursor_started: None, class: rtdb_history::history_pin::PinClass::Read, settling: None, account: None }));

        let cleaned = release(&expired, "other")?;
        assert!(cleaned.retention().pins.is_empty());
        Ok(())
    }

    #[test]
    fn a_new_pin_that_its_own_records_witness_has_passed_folds_to_no_hold() -> Result<()> {
        use rtdb_history::history_pin::{PinClass, PinSettling, SettlesOn, settling_key};
        let head = DbHead::genesis([1; 16]);
        for witness in [10, 11] {
            assert!(pin(&head.witnessed(Timestamp(witness)), "late", 0, 10)?.retention().pins.is_empty());
        }
        assert!(pin(&head.witnessed(Timestamp(9)), "late", 0, 10)?.pin("late").is_some());

        let armed = HistoryPin {
            name: "placement".into(), time: 5, expires: 100, after: None, original_at: None, cursor_started: None, class: PinClass::Durable,
            settling: Some(PinSettling { request: settling_key(b"append"), on: SettlesOn::Refusal, fence: Timestamp(40) }), account: None,
        };
        let settled = head.witnessed(Timestamp(40)).fold_control(&control_section(&armed), 1)?;
        assert!(settled.pin("placement").is_none());
        assert!(settled.pin_request_refused(b"append", None), "the request that would record the placement is refused");
        Ok(())
    }

    #[test]
    fn a_placement_stands_until_the_first_expiry_or_fence_that_its_admission_counts_on() -> Result<()> {
        use rtdb_history::history_pin::{PinClass, PinSettling, SettlesOn, settling_key};
        let arming = |key: &[u8], on, fence| PinSettling { request: settling_key(key), on, fence: Timestamp(fence) };
        let head = DbHead::genesis([1; 16]).fold_control(&control_section(&HistoryPin {
            name: "released".into(), time: 5, expires: 80, after: None, original_at: None, cursor_started: None, class: PinClass::Durable,
            settling: Some(arming(b"append", SettlesOn::Commit, 40)), account: None,
        }), 1)?;
        assert_eq!(head.placement_stands_until("new", Timestamp(30), None), Timestamp(30));
        assert_eq!(head.placement_stands_until("new", Timestamp(100), None), Timestamp(100));
        assert_eq!(head.placement_stands_until("new", Timestamp(100), Some(arming(b"append", SettlesOn::Refusal, 60))), Timestamp(40));
        assert_eq!(head.placement_stands_until("new", Timestamp(100), Some(arming(b"other", SettlesOn::Refusal, 60))), Timestamp(60));
        assert_eq!(head.placement_stands_until("released", Timestamp(100), None), Timestamp(40));
        Ok(())
    }

    #[test]
    fn a_pin_is_inert_once_a_fetched_witness_passes_its_expiry_with_nothing_folded() -> Result<()> {
        let meta = pin(&DbHead::genesis([1; 16]), "nightly", 0, 10)?;
        assert_eq!(meta.live_pins(None).count(), 1);
        assert_eq!(meta.live_pins(at_least(Timestamp(9))).count(), 1);
        assert_eq!(meta.live_pins(at_least(Timestamp(10))).count(), 0);
        assert!(meta.pin("nightly").is_some(), "the folded pin is unchanged: nothing was written");
        Ok(())
    }

    #[test]
    fn a_repeat_of_a_pin_keeps_the_version_of_the_record_that_first_set_it() -> Result<()> {
        let feed = |meta: &DbHead, version, after| pin_at(meta, version, "feed", 5, 100, Some(after));
        let meta = feed(&feed(&DbHead::genesis([1; 16]), 7, 3)?, 9, 3)?;
        assert_eq!(meta.pin("feed").and_then(|held| held.at), Some(7));
        assert_eq!(meta.head().basis.position(), 0, "a control record folds at the head's cut");
        assert_eq!(feed(&meta, 9, 4).unwrap_err().code.name, PIN_CONFLICT, "a hold from another cursor at the same time conflicts");
        assert_eq!(pin_at(&meta, 10, "feed", 6, 100, None).unwrap_err().category(), rtdb_value::error::AnomalyCategory::Incorrect);
        Ok(())
    }

    #[test]
    fn the_ordered_pin_quota_reports_capacity_and_reuses_released_or_expired_slots() -> Result<()> {
        use rtdb_value::error::LimitKind;

        assert_eq!(HeadLimits::default().pins, rtdb_history::history_pin::PinLimits { read: 64, durable: 192, system: 64 });
        let limits = HeadLimits { pins: rtdb_history::history_pin::PinLimits { read: 1, durable: 1, system: 1 }, ..HeadLimits::default() };
        let meta = pin(&DbHead::genesis([1; 16]).with_limits(limits)?, "first", 1, 100)?;
        let error = pin(&meta, "second", 2, 100).unwrap_err();
        assert_eq!(error.limit(), Some(LimitKind::PinCount));
        assert_eq!(rtdb_history::history_pin::refused_class(&error), Some(rtdb_history::history_pin::PinClass::Read));
        assert_eq!(error.context.get("pin").and_then(|pin| pin.as_str()), Some("second"));
        let renewed = pin(&meta, "first", 1, 125)?;
        assert_eq!(renewed.pin("first").unwrap().expires, Timestamp(125));
        assert!(pin(&renewed.witnessed(Timestamp(124)), "second", 2, 200).is_err());
        assert!(pin(&renewed.witnessed(Timestamp(125)), "second", 2, 200)?.pin("second").is_some());
        assert!(pin(&release(&renewed, "first")?, "second", 2, 200)?.pin("second").is_some());
        Ok(())
    }

    /// Shared history 1 (Native 11): seventy version pins fill only the durable class; every read hold still has its slot.
    #[test]
    fn durable_pins_alone_never_refuse_a_read_hold() -> Result<()> {
        use rtdb_history::history_pin::{PinClass, PinOccupancy, PinRegister, refused_class};

        let classed = |meta: &DbHead, version: u64, name: &str, class: PinClass| meta.fold_control(&control_section(&HistoryPin {
            name: name.into(), time: 1, expires: 1_000, after: None, original_at: None, cursor_started: None, class,
            settling: None, account: None,
        }), version);
        let mut meta = DbHead::genesis([1; 16]);
        let budget = HeadLimits::default().pins;
        for version in 0..budget.durable as u64 {
            meta = classed(&meta, version + 1, &format!("version-{version}"), PinClass::Durable)?;
        }
        let refused = classed(&meta, 100, "version-overflow", PinClass::Durable).unwrap_err();
        assert_eq!(refused_class(&refused), Some(PinClass::Durable));
        assert_eq!(refused.context.get("pin").and_then(|pin| pin.as_str()), Some("version-overflow"));
        for read in 0..budget.read as u64 {
            meta = classed(&meta, 200 + read, &format!("census-{read}"), PinClass::Read)?;
        }
        let register = meta.pin_register(&[], None);
        assert_eq!(register.holding.as_ref().map(|holding| holding.pins), Some(budget.durable + budget.read));
        assert_eq!(register.clone(), PinRegister { limits: budget, occupancy: PinOccupancy { read: budget.read, durable: budget.durable, system: 0 }, accounts: Vec::new(), holding: register.holding.clone() });
        let full = classed(&meta, 300, "census-overflow", PinClass::Read).unwrap_err();
        assert_eq!(refused_class(&full), Some(PinClass::Read), "only the read class's own members refuse a read hold");
        let freed = release(&meta, "version-0")?;
        assert_eq!(refused_class(&classed(&freed, 301, "census-overflow", PinClass::Read).unwrap_err()), Some(PinClass::Read),
            "a freed durable slot is never lent to the read class");
        assert!(classed(&freed, 302, "version-again", PinClass::Durable)?.pin("version-again").is_some());
        Ok(())
    }

    #[test]
    fn a_cursor_pin_moves_only_its_live_generation_without_renewing_the_shared_slot() -> Result<()> {
        use rtdb_history::history_pin::CursorPinWindow;
        use rtdb_storage_encoding::coord::Version;
        use rtdb_value::error::LimitKind;

        let limits = HeadLimits { pins: rtdb_history::history_pin::PinLimits { read: 1, durable: 1, system: 1 }, ..HeadLimits::default() };
        let head = DbHead::genesis([1; 16]).with_limits(limits)?.witnessed(Timestamp(20));
        let expires = CursorPinWindow::starting(Timestamp(20), Some(Timestamp(10)))?.expires;
        let initial = HistoryPin {
            name: "cursor".into(), time: 10, expires: expires.0, after: Some(Version(2)),
            original_at: None, cursor_started: Some(20), class: rtdb_history::history_pin::PinClass::Read,
            settling: None, account: None,
        };
        let record = |head: &DbHead, at, pin: &HistoryPin| head.fold_control(&control_section(pin), at);
        let held = record(&head, 4, &initial)?;
        assert_eq!(held.oldest_pin(), Some(Timestamp(10)));
        assert_eq!(pin(&held, "another", 20, 100).unwrap_err().limit(), Some(LimitKind::PinCount));

        let advanced = HistoryPin {
            time: 30, after: Some(Version(6)), original_at: Some(Version(4)), ..initial.clone()
        };
        assert!(record(&held, 7, &HistoryPin { expires: expires.0 + 1, ..advanced.clone() }).is_err());
        assert!(record(&held, 7, &HistoryPin { original_at: Some(Version(3)), ..advanced.clone() }).is_err());
        assert!(record(&held, 7, &HistoryPin { time: 9, ..advanced.clone() }).is_err());
        let moved = record(&held, 7, &advanced)?;
        assert_eq!(moved.oldest_pin(), Some(Timestamp(30)));
        assert_eq!(moved.pin("cursor").map(|pin| (pin.at, pin.after, pin.expires)), Some((Some(4), Some(6), expires)));
        assert!(record(&moved, 8, &advanced).is_err());
        let expired = moved.witnessed(expires);
        assert!(record(&expired, 8, &advanced).is_err());
        assert_eq!(expired.oldest_pin(), None);
        assert!(pin(&expired, "ordinary", expires.0, expires.0 + 1).is_ok());
        Ok(())
    }

    /// SHARD-v2 R62 (unrun; fixture times are guesses): near its lapse a consumer enrolls a fresh hold at its current cursor.
    #[test]
    fn a_cursor_re_enrollment_supersedes_its_live_hold_without_moving_the_floor_down_or_extending_the_old_deadline() -> Result<()> {
        use rtdb_history::history_pin::CursorPinWindow;
        use rtdb_storage_encoding::coord::Version;

        let head = DbHead::genesis([1; 16]).witnessed(Timestamp(20));
        let first = CursorPinWindow::starting(Timestamp(20), Some(Timestamp(10)))?.expires;
        let enroll = |at: u64, after: u64, time: i64, started: i64, expires: Timestamp| HistoryPin {
            name: "cursor".into(), time, expires: expires.0, after: Some(Version(after)), original_at: None, cursor_started: Some(started), class: rtdb_history::history_pin::PinClass::Read,
            settling: None, account: None,
        };
        let held = head.fold_control(&control_section(&enroll(4, 2, 10, 20, first)), 4)?;
        // The consumer acknowledged to 6, then enrolls again at 6 shortly before the first hold lapses.
        let acknowledged = held.fold_control(&control_section(&HistoryPin {
            time: 30, after: Some(Version(6)), original_at: Some(Version(4)), ..enroll(4, 2, 10, 20, first)
        }), 7)?;
        let near = acknowledged.witnessed(Timestamp(first.0 - 1));
        let second = CursorPinWindow::starting(Timestamp(first.0 - 1), Some(Timestamp(30)))?.expires;
        assert!(second >= first);
        let backwards = enroll(9, 5, 25, first.0 - 1, second);
        assert!(near.fold_control(&control_section(&backwards), 9).is_err(), "a re-enrollment below the held cut would move the floor down");
        let shorter = enroll(9, 6, 30, first.0 - 1, Timestamp(first.0 - 1));
        assert!(near.fold_control(&control_section(&shorter), 9).is_err());
        let renewed = near.fold_control(&control_section(&enroll(9, 6, 30, first.0 - 1, second)), 9)?;
        let pin = renewed.pin("cursor").unwrap();
        assert_eq!((pin.at, pin.after, pin.expires), (Some(9), Some(6), second), "the new hold replaced the old one in its slot");
        assert_eq!(renewed.oldest_pin(), Some(Timestamp(30)), "the floor did not move down");
        // The old enrollment's acknowledgement is refused: its deadline was dropped with it, never extended.
        let stale = HistoryPin { time: 40, after: Some(Version(8)), original_at: Some(Version(4)), ..enroll(4, 2, 10, 20, first) };
        assert!(renewed.fold_control(&control_section(&stale), 10).is_err());
        Ok(())
    }

    #[test]
    fn a_pin_closed_before_acquire_stays_closed_and_lapses_at_its_expiry() -> Result<()> {
        use rtdb_history::history_pin::{PinClass, PinOccupancy, PinSettling, SettlesOn, settling_key};
        use crate::sections::HistoryPinRequestRefused;

        // Out-of-order `[close, acquire]`: releasing before acquire tombstones the token so a delayed acquire is not held.
        let closed = release(&DbHead::genesis([1; 16]), "delayed")?;
        assert!(closed.pin_closed("delayed", None));
        let after_late = pin(&closed, "delayed", 5, 100)?;
        assert_eq!(after_late.pin("delayed"), None, "the late acquire must not hold a closed token");
        assert_eq!(after_late.oldest_pin(), None);
        assert_eq!(after_late.pin_register(&[], None).occupancy, PinOccupancy::default());
        assert!(after_late.pin_closed("delayed", at_least(Timestamp(99))), "tombstone holds until the rejected pin's expiry");

        // A second delayed acquire before expiry is also ignored.
        let after_second = pin(&after_late.witnessed(Timestamp(50)), "delayed", 5, 100)?;
        assert_eq!(after_second.pin("delayed"), None);

        // Once witnessed time reaches the rejected pin's expiry, the tombstone compacts cleanly.
        let compacted = after_second.witnessed(Timestamp(100));
        assert!(!compacted.pin_closed("delayed", None));
        assert!(compacted.retention().closed.entries().next().is_none());

        // Late placement armed on a request whose refusal fence is already active is not held either.
        let armed = |meta: &DbHead, name: &str, expires| meta.fold_control(&control_section(&HistoryPin {
            name: name.into(), time: 5, expires, after: None, original_at: None, cursor_started: None,
            class: PinClass::Durable,
            settling: Some(PinSettling { request: settling_key(b"append"), on: SettlesOn::Refusal, fence: Timestamp(500) }),
            account: None,
        }), 1);
        let placed = armed(&DbHead::genesis([1; 16]), "first", 80)?;
        let refused = placed.fold_control(&control_section(&HistoryPinRequestRefused { request: settling_key(b"append") }), 2)?;
        assert!(refused.pin_request_refused(b"append", None));
        let late_placement = armed(&refused, "late-sibling", 120)?;
        assert_eq!(late_placement.pin("late-sibling"), None, "a late placement on a fenced refused request is not held");
        assert!(late_placement.pin_request_refused(b"append", at_least(Timestamp(119))));
        Ok(())
    }
}
