//! What a line can name of its changes by their signed addresses, and why it can name no more.
//!
//! The firing gate and the keyed feed read the same rule here. So the loss that a page states is the one that a firing over
//! the same range has to give up.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod judged_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod named_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unwoken_step;

use rtdb_typed::changes::{LeftOut, LossReason, LostHistory, WriterChangeCursor, lanes::{Lane, LaneWork}};
use rtdb_value::{coord::Version, id::TableRef};

use super::{DbHead, signed_line};
use crate::meta::BranchTable;
use judged_step::Judged;
use named_step::{Line, Unnamed};
use unwoken_step::{Defined, Unwoken};

/// Where a line can name every change from, and why it cannot below that.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NamedLine {
    /// The raised history floor, zero while none is raised. For an instant series, the floor of its retained edits.
    floor: Version,
    /// The last version taken from a parent, zero for none.
    inherited: Version,
    /// The start of the signed line. None names no change at all.
    signed_from: Option<Version>,
}

impl DbHead {
    pub fn named_line(&self) -> NamedLine {
        NamedLine {
            floor: self.floor_version(),
            inherited: self.inherited_through(),
            signed_from: self.index().addresses_signed_from(),
        }
    }

    /// The line of an instant series. Its changes are named by the edits that the head retains, and the read floor takes
    /// those without an ordered raise.
    pub fn series_line(&self) -> NamedLine {
        let line = self.named_line();
        let floor = signed_line::trimmed(line.floor.0, self.instant_series().retained_floor().0);
        NamedLine { floor: Version(floor), ..line }
    }
}

impl DbHead {
    /// The version that a lane of `table` goes on from when a commit at `at` wakes it, where it stood at `after` and owed nothing.
    /// `None` leaves it at `after`, and its page then says what it can no longer name.
    ///
    /// Each change and each erase of a row wakes its lanes in its own commit, so none lies between. A restore
    /// wakes for none of the changes that it undoes, and a definition wakes nobody. The lane passes a definition that owes it the same rows as the one before, and stops at any
    /// other. The oldest definition that the head still holds has no known one before it, so the lane stops there too.
    pub fn idle_lane_goes_on_from(&self, table: &TableRef, after: Version, at: Version) -> Option<Version> {
        let through = at.previous()?.min(self.index().cut().basis.version());
        if through <= after { return None; }
        let mut before = None::<&BranchTable>;
        let mut events = Vec::from_iter(self.last_restore_marker().map(|marker| marker.0));
        for (defined, next) in self.index().definition_history(table) {
            let state = |table: &BranchTable| Defined { generation: table.generation, dropped: table.dropped };
            if !before.is_some_and(|before| state(before).owes_alike(state(next), before.visibility == next.visibility)) {
                events.push(defined.0);
            }
            before = Some(next);
        }
        Unwoken { events: &events }.lets_on(after.0, through.0).then_some(through)
    }
}

/// Why a firing over a range does not go on: it does not state exactly what the range lost.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Misstated {
    /// It gives up history, and the line can name all of it.
    NothingLost,
    /// This is lost, and the caller states nothing or something else.
    Owed(LostHistory),
}

/// A loss as the step of the line tells it.
fn told((last, why): (u64, Unnamed)) -> LostHistory {
    LostHistory {
        through: Version(last),
        reason: match why {
            Unnamed::BelowFloor => LossReason::BelowFloor,
            Unnamed::Inherited => LossReason::Inherited,
            Unnamed::Unsigned => LossReason::Unsigned,
        },
    }
}

/// What a caller states, as the step of the line reads it. No line loses a version to an erase.
fn read(stated: LostHistory) -> Option<(u64, Unnamed)> {
    let why = match stated.reason {
        LossReason::BelowFloor => Unnamed::BelowFloor,
        LossReason::Inherited => Unnamed::Inherited,
        LossReason::Unsigned => Unnamed::Unsigned,
        LossReason::Erased => return None,
    };
    Some((stated.through.0, why))
}

impl NamedLine {
    fn line(self) -> Line {
        Line { floor: self.floor.0, inherited: self.inherited.0, signed_from: self.signed_from.map(|from| from.0) }
    }

    /// What the range `(after, through]` holds at its start that nobody can name: exactly what its firing gives up.
    pub fn lost(self, after: WriterChangeCursor, through: Version) -> Option<LostHistory> {
        self.line().lost(after.first_version().0, through.0).map(told)
    }

    /// What `lane` still has to hear of although no change after its frontier is named: the loss up to `observed`, the newest
    /// commit that its wake has observed. Without it the wake would end, and the next commit would move the lane past the loss.
    pub fn lost_work(self, lane: &Lane<WriterChangeCursor>, observed: Version) -> Option<LaneWork<WriterChangeCursor>> {
        self.lost(lane.retained_after(), observed).map(|lost| LaneWork::Lost(lost.through))
    }

    /// Where the judged part of the range `(after, through]` starts, if `stated` is exactly what the range lost. A loss that
    /// nobody states, one stated short, long or for another reason, and one stated where nothing is lost do not pass.
    pub fn judged(
        self, after: WriterChangeCursor, through: Version, stated: Option<LostHistory>,
    ) -> Result<WriterChangeCursor, Misstated> {
        let read = stated.map(read);
        if read == Some(None) { return Err(self.lost(after, through).map_or(Misstated::NothingLost, Misstated::Owed)); }
        match self.line().judged(after.first_version().0, through.0, read.flatten()) {
            Judged::Whole => Ok(after),
            Judged::After(last) => Ok(WriterChangeCursor::commit(Version(last))),
            Judged::NothingLost => Err(Misstated::NothingLost),
            Judged::Owed(last, why) => Err(Misstated::Owed(told((last, why)))),
        }
    }

    /// What a page over `(after, through]` that lists changes by their signed addresses leaves out. A line that records no
    /// start names no end of the loss either, and the page says so.
    pub fn left_out(self, after: WriterChangeCursor, through: Version) -> LeftOut {
        match self.lost(after, through) {
            None => LeftOut::Nothing,
            Some(_) if self.signed_from.is_none() => LeftOut::Unrecorded,
            Some(lost) => LeftOut::Lost(lost),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(version: u64) -> WriterChangeCursor { WriterChangeCursor::commit(Version(version)) }

    #[test]
    fn a_series_names_signed_edits_only_from_both_floors_on() {
        for (history, edits, signed, first) in [(7, 4, 3, 7), (3, 7, 4, 7), (3, 4, 7, 7), (7, 7, 7, 7)] {
            let line = NamedLine {
                floor: Version(signed_line::trimmed(history, edits)),
                inherited: Version(0),
                signed_from: Some(Version(signed)),
            };
            assert_eq!(line.lost(at(0), Version(10)).unwrap().through, Version(first - 1));
            assert_eq!(line.lost(at(first - 1), Version(10)), None);
        }
    }

    #[test]
    fn a_woken_lane_owes_the_loss_that_its_wake_has_seen_until_it_passes_it() {
        let line = NamedLine { floor: Version(0), inherited: Version(5), signed_from: Some(Version(6)) };
        let lane = |after| Lane::uniform(rtdb_typed::changes::lanes::LaneCount::ONE.covering(0), after, Version(5));
        for (after, observed, expected) in [
            (at(1), 4, Some(LaneWork::Lost(Version(4)))),
            (at(1), 9, Some(LaneWork::Lost(Version(5)))),
            (WriterChangeCursor::event(Version(5), [1; 32]), 5, Some(LaneWork::Lost(Version(5)))),
            (at(4), 4, None),
            (at(5), 9, None),
            // No wake is pending.
            (at(1), 0, None),
        ] {
            let work = line.lost_work(&lane(after), Version(observed));
            assert_eq!(work, expected, "after {after:?} with a wake that saw {observed}");
            assert!(work.is_none_or(|work| work.is_owed(&lane(after), Version(9))));
        }
    }

    fn lost(through: u64, reason: LossReason) -> Option<LostHistory> { Some(LostHistory { through: Version(through), reason }) }

    #[test]
    fn a_range_loses_exactly_what_nobody_can_name_and_for_one_reason() {
        use LossReason::{BelowFloor, Inherited, Unsigned};
        let line = |floor, inherited, signed_from: Option<u64>| NamedLine {
            floor: Version(floor), inherited: Version(inherited), signed_from: signed_from.map(Version),
        };
        let within = WriterChangeCursor::event(Version(5), [1; 32]);
        for (line, after, through, expected) in [
            (line(0, 0, Some(1)), at(0), 9, None),
            // A raised floor, which the signed line follows.
            (line(6, 0, Some(6)), at(1), 9, lost(5, BelowFloor)),
            (line(6, 0, Some(6)), at(1), 4, lost(4, BelowFloor)),
            (line(6, 0, Some(6)), at(5), 9, None),
            (line(6, 0, Some(6)), within, 9, lost(5, BelowFloor)),
            // A fork, signed from the version after its cut.
            (line(0, 5, Some(6)), at(1), 9, lost(5, Inherited)),
            (line(0, 5, Some(6)), at(1), 3, lost(3, Inherited)),
            (line(0, 5, Some(6)), at(5), 9, None),
            // A line that signed late, or never.
            (line(0, 0, Some(6)), at(1), 9, lost(5, Unsigned)),
            (line(0, 0, None), at(1), 9, lost(9, Unsigned)),
            // The last version given up decides between two reasons.
            (line(4, 5, Some(6)), at(1), 9, lost(5, Inherited)),
            (line(4, 5, Some(6)), at(1), 3, lost(3, BelowFloor)),
            (line(0, 3, Some(6)), at(1), 9, lost(5, Unsigned)),
            // An empty range loses nothing.
            (line(6, 0, Some(6)), at(3), 3, None),
        ] {
            assert_eq!(line.lost(after, Version(through)), expected, "after {after:?} through {through}");
            let stated = match expected {
                None => LeftOut::Nothing,
                Some(_) if line.signed_from.is_none() => LeftOut::Unrecorded,
                Some(lost) => LeftOut::Lost(lost),
            };
            assert_eq!(line.left_out(after, Version(through)), stated, "a page states the loss that its firing gives up");
        }
    }

    #[test]
    fn a_lane_goes_on_only_over_versions_without_an_event_that_wakes_nobody() {
        let head = Unwoken { events: &[7, 3] };
        for (after, through, passes) in [(3, 6, true), (2, 3, false), (2, 2, true), (6, 7, false), (7, 9, true), (4, 9, false)] {
            assert_eq!(head.lets_on(after, through), passes, "({after}, {through}]");
        }
    }

    /// The definitions of versions 2 to 9 follow each other, so each case defines the state that its last version changes.
    #[test]
    fn an_idle_lane_passes_the_definitions_that_owe_it_the_same_rows() {
        use rtdb_value::{coord::{Cut, TimedCut}, scope::ScopeTagColumn, timestamp::Timestamp};

        let table = TableRef::new("app", "jobs");
        let cut = |at: u64| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(at as i64 * 10) };
        let live = BranchTable { generation: 1, ..BranchTable::default() };
        let labelled = |column: &str| BranchTable { visibility: Some(ScopeTagColumn { column: column.into() }), ..live.clone() };
        let head = |definitions: &[(u64, BranchTable)]| {
            let defined = definitions.iter().fold(DbHead::genesis([1; 16]), |head, (at, definition)| {
                head.advance(cut(*at)).unwrap().define(table.clone(), definition.clone(), Timestamp::MIN).unwrap()
            });
            defined.advance(cut(20)).unwrap()
        };
        let goes_on = |head: &DbHead, after, at| head.idle_lane_goes_on_from(&table, Version(after), Version(at)).map(|at| at.0);
        for (next, passes) in [
            (BranchTable { ttl_micros: Some(5), ..live.clone() }, true),
            (BranchTable { generation: 2, ..live.clone() }, false),
            (BranchTable { dropped: true, ..live.clone() }, false),
            (labelled("owner"), false),
        ] {
            let head = head(&[(2, live.clone()), (9, next.clone())]);
            assert_eq!(goes_on(&head, 5, 21), passes.then_some(20), "{next:?}");
            assert_eq!(goes_on(&head, 9, 21), Some(20), "the lane read past the definition: {next:?}");
        }
        let head = head(&[(2, labelled("owner")), (9, labelled("owner"))]);
        assert_eq!(goes_on(&head, 2, 21), Some(20));
        assert_eq!(goes_on(&head, 1, 21), None, "the head holds no definition from before the oldest one");
        assert_eq!(goes_on(&head, 2, 12), Some(11), "never past the commit before the waking one");
        assert_eq!(goes_on(&head, 2, 40), Some(20), "nor past the head before its group");
        assert_eq!(goes_on(&head, 20, 21), None, "a lane at the head has nowhere to go");
        assert_eq!(head.idle_lane_goes_on_from(&TableRef::new("app", "other"), Version(0), Version(21)), Some(Version(20)));
    }

    #[test]
    fn a_page_of_several_scans_leaves_out_what_any_of_them_does() {
        let (short, long) = (
            LeftOut::Lost(lost(3, LossReason::BelowFloor).unwrap()), LeftOut::Lost(lost(5, LossReason::Inherited).unwrap()),
        );
        for (left, right, both) in [
            (LeftOut::Nothing, LeftOut::Nothing, LeftOut::Nothing), (LeftOut::Nothing, short, short), (short, long, long),
            (long, LeftOut::Unrecorded, LeftOut::Unrecorded), (LeftOut::Nothing, LeftOut::Unrecorded, LeftOut::Unrecorded),
        ] {
            assert_eq!((left.with(right), right.with(left)), (both, both));
        }
    }
}
