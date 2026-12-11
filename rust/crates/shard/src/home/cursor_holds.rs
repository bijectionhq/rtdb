//! The retention a change-feed cursor holds across every owner of the database (SHARD-v2 R62).
//!
//! A cursor pin keeps exact history at and above the commit its consumer acknowledged until the consumer advances, and always ends at
//! a **fixed deadline** the writer fixed when it enrolled, which acknowledging does not renew. The pin itself is the writer's ordered
//! record; the shards are covered **here**, by home, beside its read leases (A21):
//!
//! - **Every owner, every history.** The hold clamps the retention floor of every shard of the database, home included, at its cut:
//!   the owners the cursor's position had when it was enrolled and every owner it has had or will have since, so a split, a merge or a
//!   failover never leaves a part of the held history uncovered. Home's seated trim ([`Home::read_floor`](super::Home::read_floor)),
//!   the history floor raise clamp ([`Home::read_floors`](super::Home::read_floors)) and the evidence of what each shard collected
//!   ([`Home::cursor_floor`](super::Home::cursor_floor)) all read it, so `collected_before` never claims more than the cut.
//! - **Monotone.** [`CursorHolds::advance`] moves the cut up and never down; a repeat of an acknowledgement changes nothing.
//! - **Fixed deadline, judged on keeper time.** A hold is live while the keepers' witnessed lower bound is below its expiry. It never
//!   renews, so the deadline is authoritative whether or not the feed is idle: [`CursorHolds::standing`] answers the typed pre-lapse
//!   signal ([`Standing::Warn`]) from the same clock, with no feed event to carry it.
//! - **A lapsed hold holds nothing**, and acknowledging it is refused [`CUT_RETIRED`](rtdb_writer::errors::CUT_RETIRED): the consumer
//!   learns it may no longer rely on the history.

use std::collections::BTreeMap;

use rtdb_history::history_pin::{CursorPinWindow, HistoryPinState};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};

/// One enrollment: the commit the pin was recorded at, the cut it holds from, and its fixed window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Hold {
    enrollment: Version,
    after: Version,
    window: CursorPinWindow,
}

/// Where a cursor's hold stands on keeper time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// Live, and not yet near its deadline.
    Held,
    /// Live, and its deadline is near: the consumer is warned before the hold lapses, and gets the deadline.
    Warn { expires: Timestamp },
    /// Past its deadline, or never held here: it holds nothing.
    Lapsed,
}

/// The cursor holds home keeps, by the pin's name.
#[derive(Debug, Default)]
pub(super) struct CursorHolds {
    held: BTreeMap<String, Hold>,
}

impl CursorHolds {
    /// The holds the head's pin register already holds when home starts or takes over (R62): every live cursor pin, at the cut its
    /// last acknowledgement moved it to, ending at the deadline its enrollment fixed. A lapsed one holds nothing and is dropped by
    /// the first call that reads keeper time.
    pub(super) fn resumed<'a>(pins: impl Iterator<Item = (&'a String, HistoryPinState)>) -> Self {
        let held = pins.filter_map(|(name, pin)| {
            let (enrollment, after, _) = (pin.at?, pin.after?, pin.cursor_started?);
            Some((name.clone(), Hold {
                enrollment: Version(enrollment), after: Version(after), window: CursorPinWindow::from_expiry(pin.expires),
            }))
        }).collect();
        Self { held }
    }

    /// Holds `after` under `name` from the enrollment at `enrollment`, until `window` ends. A repeat of the same enrollment changes
    /// nothing, so a replay of the writer's record is harmless. A later enrollment under a name still live **supersedes** it when its
    /// cut is no lower and its window ends no sooner (R62): the consumer re-enrolls at its current cursor before the old hold
    /// lapses, the floor never moves down and no gap opens. The old hold's deadline is dropped with it, never extended. Any other
    /// enrollment under a live name is refused, and under one that lapsed it replaces it.
    pub(super) fn hold(&mut self, name: &str, enrollment: Version, after: Version, window: CursorPinWindow, lo: Timestamp) -> Result<()> {
        self.purge(lo);
        match self.held.get(name) {
            Some(held) if held.enrollment == enrollment => Ok(()),
            Some(held) if enrollment > held.enrollment && after >= held.after && window.expires >= held.window.expires => {
                self.held.insert(name.to_owned(), Hold { enrollment, after, window });
                Ok(())
            }
            Some(_) => Err(Anomaly::from_code(crate::errors::CURSOR_CONFLICT, "The name holds another enrollment that has not lapsed")),
            None => {
                self.held.insert(name.to_owned(), Hold { enrollment, after, window });
                Ok(())
            }
        }
    }

    /// Moves the hold of `name`'s enrollment up to `after`, never down, and answers the cut it holds. Refused
    /// [`CUT_RETIRED`](rtdb_writer::errors::CUT_RETIRED) where the hold lapsed or is not this enrollment's: the window is not renewed.
    pub(super) fn advance(&mut self, name: &str, enrollment: Version, after: Version, lo: Timestamp) -> Result<Version> {
        self.purge(lo);
        let hold = self.held.get_mut(name).filter(|hold| hold.enrollment == enrollment)
            .ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED, "The cursor pin has lapsed"))?;
        hold.after = hold.after.max(after);
        Ok(hold.after)
    }

    /// Ends the hold of `name`; one not held changes nothing.
    pub(super) fn release(&mut self, name: &str) { self.held.remove(name); }

    /// The lowest cut a live hold keeps on every shard as of the keepers' witnessed lower bound `lo`, `None` while none is live.
    pub(super) fn floor(&self, lo: Timestamp) -> Option<Version> {
        self.held.values().filter(|hold| lo < hold.window.expires).map(|hold| hold.after).min()
    }

    /// Where `name`'s hold stands at `lo`.
    pub(super) fn standing(&self, name: &str, lo: Timestamp) -> Standing {
        match self.held.get(name) {
            Some(hold) if lo >= hold.window.expires => Standing::Lapsed,
            Some(hold) if lo >= hold.window.warn_at => Standing::Warn { expires: hold.window.expires },
            Some(_) => Standing::Held,
            None => Standing::Lapsed,
        }
    }

    fn purge(&mut self, lo: Timestamp) { self.held.retain(|_, hold| lo < hold.window.expires); }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn window(warn: i64, expires: i64) -> CursorPinWindow { CursorPinWindow { warn_at: Timestamp(warn), expires: Timestamp(expires) } }

    // Fixtures are guesses (unrun): enrolled at version 5 holding from 7, warning at keeper time 90, ending at 100.
    fn held() -> CursorHolds {
        let mut holds = CursorHolds::default();
        holds.hold("feed", Version(5), Version(7), window(90, 100), Timestamp(10)).unwrap();
        holds
    }

    #[test]
    fn a_hold_clamps_every_shard_at_its_cut_until_its_fixed_deadline() {
        let holds = held();
        assert_eq!(holds.floor(Timestamp(99)), Some(Version(7)));
        assert_eq!(holds.floor(Timestamp(100)), None, "at the deadline it holds nothing");
    }

    #[test]
    fn an_advance_moves_the_cut_up_only_and_never_renews_the_deadline() {
        let mut holds = held();
        assert_eq!(holds.advance("feed", Version(5), Version(12), Timestamp(50)).unwrap(), Version(12));
        assert_eq!(holds.advance("feed", Version(5), Version(9), Timestamp(50)).unwrap(), Version(12), "a lower acknowledgement does not move it down");
        assert_eq!(holds.floor(Timestamp(99)), Some(Version(12)));
        assert_eq!(holds.floor(Timestamp(100)), None, "advancing renewed nothing");
    }

    #[test]
    fn acknowledging_a_lapsed_or_foreign_enrollment_is_refused_cut_retired() {
        let mut holds = held();
        let late = holds.advance("feed", Version(5), Version(12), Timestamp(100)).unwrap_err();
        assert_eq!(late.code.name, rtdb_writer::errors::CUT_RETIRED.name);
        let mut holds = held();
        let foreign = holds.advance("feed", Version(6), Version(12), Timestamp(50)).unwrap_err();
        assert_eq!(foreign.code.name, rtdb_writer::errors::CUT_RETIRED.name);
        assert_eq!(holds.floor(Timestamp(50)), Some(Version(7)), "a refused acknowledgement changed nothing");
    }

    #[test]
    fn the_pre_lapse_signal_comes_from_keeper_time_alone_so_an_idle_feed_still_warns() {
        let holds = held();
        assert_eq!(holds.standing("feed", Timestamp(89)), Standing::Held);
        assert_eq!(holds.standing("feed", Timestamp(90)), Standing::Warn { expires: Timestamp(100) });
        assert_eq!(holds.standing("feed", Timestamp(100)), Standing::Lapsed);
        assert_eq!(holds.standing("other", Timestamp(0)), Standing::Lapsed);
    }

    #[test]
    fn a_repeat_of_an_enrollment_is_a_no_op_and_another_enrollment_under_a_live_name_is_refused() {
        let mut holds = held();
        holds.hold("feed", Version(5), Version(7), window(90, 100), Timestamp(20)).unwrap();
        let conflict = holds.hold("feed", Version(6), Version(3), window(90, 100), Timestamp(20)).unwrap_err();
        assert_eq!(conflict.code.name, crate::errors::CURSOR_CONFLICT.name);
        holds.hold("feed", Version(6), Version(8), window(190, 200), Timestamp(100)).unwrap();
        assert_eq!(holds.floor(Timestamp(150)), Some(Version(8)), "a lapsed name takes the next enrollment");
    }

    // R62 (unrun; fixture times are guesses): a consumer re-enrolls at its current cursor before its hold lapses.
    #[test]
    fn a_re_enrollment_before_the_lapse_supersedes_the_hold_and_never_moves_the_floor_down_or_extends_the_old_deadline() {
        let mut holds = held();
        assert_eq!(holds.advance("feed", Version(5), Version(12), Timestamp(50)).unwrap(), Version(12));
        assert_eq!(holds.standing("feed", Timestamp(95)), Standing::Warn { expires: Timestamp(100) });
        let lower = holds.hold("feed", Version(9), Version(10), window(190, 200), Timestamp(95)).unwrap_err();
        assert_eq!(lower.code.name, crate::errors::CURSOR_CONFLICT.name, "a re-enrollment below the held cut would move the floor down");
        let shorter = holds.hold("feed", Version(9), Version(12), window(80, 99), Timestamp(95)).unwrap_err();
        assert_eq!(shorter.code.name, crate::errors::CURSOR_CONFLICT.name, "and one ending sooner would open a gap");
        assert_eq!(holds.floor(Timestamp(99)), Some(Version(12)), "a refused re-enrollment changed nothing");
        holds.hold("feed", Version(9), Version(12), window(190, 200), Timestamp(95)).unwrap();
        assert_eq!(holds.floor(Timestamp(99)), Some(Version(12)));
        assert_eq!(holds.floor(Timestamp(100)), Some(Version(12)), "the old deadline passed with no gap: the new hold carries the floor");
        assert_eq!(holds.floor(Timestamp(200)), None);
        let old = holds.advance("feed", Version(5), Version(13), Timestamp(96)).unwrap_err();
        assert_eq!(old.code.name, rtdb_writer::errors::CUT_RETIRED.name, "the superseded enrollment holds and renews nothing");
        assert_eq!(holds.advance("feed", Version(9), Version(13), Timestamp(96)).unwrap(), Version(13));
        holds.hold("feed", Version(9), Version(12), window(190, 200), Timestamp(97)).unwrap();
        assert_eq!(holds.floor(Timestamp(150)), Some(Version(13)), "a replay of the enrollment keeps the acknowledged cut");
    }

    #[test]
    fn home_resumes_the_live_cursor_pins_of_its_head_with_their_cut_and_fixed_deadline() {
        use rtdb_history::history_pin::HistoryPinState;
        let cursor = HistoryPinState { time: Timestamp(1), expires: Timestamp(100), at: Some(5), after: Some(9), cursor_started: Some(Timestamp(10)) };
        let named = HistoryPinState { cursor_started: None, ..cursor };
        let (feed, ordinary) = ("feed".to_owned(), "named".to_owned());
        let holds = CursorHolds::resumed([(&feed, cursor), (&ordinary, named)].into_iter());
        assert_eq!(holds.floor(Timestamp(50)), Some(Version(9)));
        assert_eq!(holds.standing("feed", Timestamp(95)), Standing::Warn { expires: Timestamp(100) });
        assert_eq!(holds.standing("named", Timestamp(0)), Standing::Lapsed, "only a cursor pin is a cursor hold");
    }

    #[test]
    fn the_floor_is_the_lowest_live_hold_and_a_release_ends_one() {
        let mut holds = held();
        holds.hold("other", Version(6), Version(3), window(90, 100), Timestamp(10)).unwrap();
        assert_eq!(holds.floor(Timestamp(50)), Some(Version(3)));
        holds.release("other");
        assert_eq!(holds.floor(Timestamp(50)), Some(Version(7)));
        holds.release("other");
        holds.release("feed");
        assert_eq!(holds.floor(Timestamp(50)), None);
    }
}
