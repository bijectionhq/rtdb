//! What a line can name of its changes by their signed addresses, and why it can name no more.
//!
//! The firing gate and the keyed feed read the same rule here. So the loss that a page states is the one that a firing over
//! the same range has to give up.

use rtdb_typed::changes::{LeftOut, LossReason, LostHistory, WriterChangeCursor};
use rtdb_value::coord::Version;

use super::DbHead;

/// Where a line can name every change from, and why it cannot below that.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NamedLine {
    /// The raised history floor, zero while none is raised.
    floor: Version,
    /// The last version taken from a parent, zero for none.
    inherited: Version,
    /// The start of the signed line. None names no change at all.
    signed_from: Option<Version>,
}

impl DbHead {
    pub fn named_line(&self) -> NamedLine {
        NamedLine {
            floor: Version(self.raised_floor().map_or(0, |floor| floor.position)),
            inherited: self.inherited_through(),
            signed_from: self.index().addresses_signed_from(),
        }
    }
}

impl NamedLine {
    /// What the range `(after, through]` holds at its start that nobody can name: exactly what its firing gives up.
    pub fn lost(self, after: WriterChangeCursor, through: Version) -> Option<LostHistory> {
        let first = after.first_version();
        let from = self.signed_from.map(|signed| signed.max(self.floor));
        if first > through || from.is_some_and(|from| from <= first) { return None; }
        let last = from.map_or(through, |from| Version(from.0 - 1).min(through));
        let reason = if last < self.floor {
            LossReason::BelowFloor
        } else if last <= self.inherited {
            LossReason::Inherited
        } else {
            LossReason::Unsigned
        };
        Some(LostHistory { through: last, reason })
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
