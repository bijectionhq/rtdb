//! Named holds on a database's own history.
//!
//! A pin keeps the history floor, and with it the compaction horizon, at or below its time until it is released or
//! expires. It holds the database's own files, so erasure reaches what it keeps as it reaches any other history.
//! A pin expires once the folded keeper-witnessed lower bound on now reaches its expiry: never by a node's clock, nor
//! by a batch's system time, which a writer's clock stamps. Writer, followers and roots fold the same witnesses, so
//! they drop a pin alike. A database holds at most its quota of pins; one more refuses `CapacityExceeded`.
//! A pin past its expiry is also inert with nothing folded: what decides retention or schedules work from pins reads
//! [`DbHead::live_pins`], which also takes a keeper-witnessed lower bound its caller fetched itself, so a collector
//! that asks the keepers for a witness lets a parked database's expired pin go without a write. Only an early release
//! is logged (`HistoryPinReleased`).

use rtdb_history::history_pin::{HistoryPinState, check_window, fold_cursor_pin, fold_pin};
use rtdb_value::{error::Result, timestamp::Timestamp};

use crate::history::DbHead;

use super::Retention;

impl DbHead {
    /// The pin `name`, while it holds.
    pub fn pin(&self, name: &str) -> Option<HistoryPinState> {
        self.index.retention.pins.get(name).copied().filter(|pin| pin.holds(self.index.witness.0))
    }

    /// This head with the change-feed cursor holds of `lost`, the database it succeeds as the successor `D′` of a lost home of shards,
    /// carried (SHARD-v2 R60 §3 "Cursor holds", R62): each live cursor hold whose position is at or below `cut` (`C`) clamps this
    /// head's floor as it clamped the lost database's, so the cursor continues here; one above `C` read versions the loss undid, and
    /// is refused `feed-restored` by the birth's restore mark rather than carried. A named hold that is no cursor's is not carried:
    /// it held the lost database's own history, which no successor writes.
    pub fn with_carried_holds(&self, lost: &DbHead, cut: u64) -> Self {
        let mut next = self.clone();
        let pins = &mut next.index_mut().retention.pins;
        for (name, pin) in lost.live_pins(None) {
            if pin.cursor_started.is_some() && pin.after.is_none_or(|after| after <= cut) {
                pins.insert(name.clone(), pin);
            }
        }
        next
    }

    /// The lowest time any pin still holds, which the history floor and the compaction horizon stay at or below.
    pub fn oldest_pin(&self) -> Option<Timestamp> {
        self.index.retention.pins.values().filter(|pin| pin.holds(self.index.witness.0)).map(|pin| pin.time).min()
    }

    /// The pins that still hold, by name.
    pub fn pins(&self) -> impl Iterator<Item = (&String, HistoryPinState)> + '_ {
        self.index.retention.pins.iter().filter(|(_, pin)| pin.holds(self.index.witness.0)).map(|(name, pin)| (name, *pin))
    }

    /// The pins that still hold by name, judged against the greater of the folded witnessed lower bound and `witnessed`,
    /// a keeper-witnessed lower bound on now the caller fetched itself (never a node's clock), though nothing folded it.
    /// Every decision on retention reads these.
    pub fn live_pins(&self, witnessed: Option<Timestamp>) -> impl Iterator<Item = (&String, HistoryPinState)> + '_ {
        let lo = self.index.witness.0.max(witnessed);
        self.index.retention.pins.iter().filter(move |(_, pin)| pin.holds(lo)).map(|(name, pin)| (name, *pin))
    }
}

impl Retention {
    pub(crate) fn apply_cursor_pin(
        &mut self, name: String, pin: HistoryPinState, position: u64, witnessed_lo: Option<Timestamp>, limit: usize,
    ) -> Result<()> {
        self.expire_pins(witnessed_lo);
        let pin = fold_cursor_pin(&name, pin, self.pins.iter(), limit, position, witnessed_lo)?;
        self.pins.insert(name, pin);
        Ok(())
    }

    pub(crate) fn apply_pin(&mut self, name: String, pin: HistoryPinState, witnessed_lo: Option<Timestamp>, limit: usize) -> Result<()> {
        check_window(pin)?;
        self.expire_pins(witnessed_lo);
        let pin = fold_pin(&name, pin, self.pins.iter(), limit, witnessed_lo)?;
        self.pins.insert(name, pin);
        Ok(())
    }

    pub(crate) fn release_pin(&mut self, name: &str, witnessed_lo: Option<Timestamp>) {
        self.pins.remove(name);
        self.expire_pins(witnessed_lo);
    }

    pub(crate) fn expire_pins(&mut self, witnessed_lo: Option<Timestamp>) {
        let expired: Vec<_> = self.pins.iter().filter(|(_, held)| !held.holds(witnessed_lo))
            .map(|(name, _)| name.clone()).collect();
        for name in expired {
            self.pins.remove(&name);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_history::history_pin::MAX_HISTORY_WINDOW;
    use rtdb_value::error::{PIN_CONFLICT, PIN_OUT_OF_WINDOW};
    use crate::{history::control_section, meta::HeadLimits, sections::{HistoryPin, HistoryPinReleased}};

    /// The head after folding the history pin `name` logged at `version`.
    fn pin_at(meta: &DbHead, version: u64, name: &str, time: i64, expires: i64, after: Option<u64>) -> Result<DbHead> {
        let pin = HistoryPin { name: name.into(), time, expires, after: after.map(rtdb_value::coord::Version), original_at: None, cursor_started: None };
        meta.fold_control(&control_section(&pin), version)
    }

    fn pin(meta: &DbHead, name: &str, time: i64, expires: i64) -> Result<DbHead> { pin_at(meta, 1, name, time, expires, None) }

    fn release(meta: &DbHead, name: &str) -> Result<DbHead> {
        meta.fold_control(&control_section(&HistoryPinReleased { name: name.into() }), 1)
    }

    /// SHARD-v2 R60 §3, R62 (unrun; guessed fixture: a cursor hold folded from a `HistoryPin` naming `cursor_started`): the successor
    /// of a lost home carries each cursor hold at or below `C` and none above it, nor a named hold that is no cursor's.
    #[test]
    fn a_successor_carries_the_cursor_holds_at_or_below_its_cut() -> Result<()> {
        use rtdb_history::history_pin::CursorPinWindow;

        let started = Timestamp(20);
        let time = Timestamp(5);
        let expires = CursorPinWindow::starting(started, Some(time))?.expires;
        let cursor = |meta: &DbHead, name: &str, after: u64| meta.fold_control(&control_section(&HistoryPin {
            name: name.into(), time: time.0, expires: expires.0, after: Some(rtdb_value::coord::Version(after)), original_at: None,
            cursor_started: Some(started.0),
        }), after + 1);
        let lost = cursor(&cursor(&pin(&DbHead::genesis([1; 16]), "nightly", 5, 100)?, "at-or-below", 30)?, "above", 40)?;
        let carried = DbHead::genesis([2; 16]).with_carried_holds(&lost, 30);
        assert!(carried.pin("at-or-below").is_some(), "a cursor at or below C continues on the successor");
        assert!(carried.pin("above").is_none(), "a cursor above C met the loss's undone interval");
        assert!(carried.pin("nightly").is_none(), "a named hold that is no cursor's held only the lost database's history");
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
        let stamped = held.advance(rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 1), system_time: Timestamp(50) })?;
        assert!(stamped.pin("nightly").is_some(), "a writer's batch time past the expiry does not expire the pin");
        assert!(stamped.witnessed(Timestamp(9)).pin("nightly").is_some());
        let later = stamped.witnessed(Timestamp(10));
        assert_eq!(later.oldest_pin(), None, "the pin stops holding once the witnessed lower bound reaches its expiry");
        assert_eq!(later.witnessed(Timestamp(3)).witnessed_lo(), Some(Timestamp(10)), "the witnessed bound never falls");
        Ok(())
    }

    #[test]
    fn a_pin_name_is_reusable_at_expiry_and_release_removes_elapsed_pins() -> Result<()> {
        let held = pin(&DbHead::genesis([1; 16]), "snapshot", 0, 10)?;
        let expired = held.witnessed(Timestamp(10));
        let reused = pin_at(&expired, 2, "snapshot", 5, 15, None)?;
        assert_eq!(reused.pin("snapshot"), Some(HistoryPinState { time: Timestamp(5), expires: Timestamp(15), at: Some(2), after: None, cursor_started: None }));

        let cleaned = release(&expired, "other")?;
        assert!(cleaned.retention().pins.is_empty());
        Ok(())
    }

    #[test]
    fn a_pin_is_inert_once_a_fetched_witness_passes_its_expiry_with_nothing_folded() -> Result<()> {
        let meta = pin(&DbHead::genesis([1; 16]), "nightly", 0, 10)?;
        assert_eq!(meta.live_pins(None).count(), 1);
        assert_eq!(meta.live_pins(Some(Timestamp(9))).count(), 1);
        assert_eq!(meta.live_pins(Some(Timestamp(10))).count(), 0);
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
        use rtdb_value::error::{ConflictKind, Kind};

        assert_eq!(HeadLimits::default().pins, 64);
        let limits = HeadLimits { pins: 1, ..HeadLimits::default() };
        let meta = pin(&DbHead::genesis([1; 16]).with_limits(limits), "first", 1, 100)?;
        let error = pin(&meta, "second", 2, 100).unwrap_err();
        assert_eq!(error.kind, Kind::Conflict(ConflictKind::CapacityExceeded));
        assert!(error.context.is_empty());
        let renewed = pin(&meta, "first", 1, 125)?;
        assert_eq!(renewed.pin("first").unwrap().expires, Timestamp(125));
        assert!(pin(&renewed.witnessed(Timestamp(124)), "second", 2, 200).is_err());
        assert!(pin(&renewed.witnessed(Timestamp(125)), "second", 2, 200)?.pin("second").is_some());
        assert!(pin(&release(&renewed, "first")?, "second", 2, 200)?.pin("second").is_some());
        Ok(())
    }

    #[test]
    fn a_cursor_pin_moves_only_its_live_generation_without_renewing_the_shared_slot() -> Result<()> {
        use rtdb_history::history_pin::CursorPinWindow;
        use rtdb_value::{coord::Version, error::{ConflictKind, Kind}};

        let limits = HeadLimits { pins: 1, ..HeadLimits::default() };
        let head = DbHead::genesis([1; 16]).with_limits(limits).witnessed(Timestamp(20));
        let expires = CursorPinWindow::starting(Timestamp(20), Some(Timestamp(10)))?.expires;
        let initial = HistoryPin {
            name: "cursor".into(), time: 10, expires: expires.0, after: Some(Version(2)),
            original_at: None, cursor_started: Some(20),
        };
        let record = |head: &DbHead, at, pin: &HistoryPin| head.fold_control(&control_section(pin), at);
        let held = record(&head, 4, &initial)?;
        assert_eq!(held.oldest_pin(), Some(Timestamp(10)));
        assert_eq!(pin(&held, "another", 20, 100).unwrap_err().kind, Kind::Conflict(ConflictKind::CapacityExceeded));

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
        use rtdb_value::coord::Version;

        let head = DbHead::genesis([1; 16]).witnessed(Timestamp(20));
        let first = CursorPinWindow::starting(Timestamp(20), Some(Timestamp(10)))?.expires;
        let enroll = |at: u64, after: u64, time: i64, started: i64, expires: Timestamp| HistoryPin {
            name: "cursor".into(), time, expires: expires.0, after: Some(Version(after)), original_at: None, cursor_started: Some(started),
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
}
