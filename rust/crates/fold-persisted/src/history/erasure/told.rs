//! Whether the erases that a head still names are all the erases above the position that a held read stands at.
//!
//! A held read that misses one erase shows what it removed. So the list is whole or it is refused. Verus area
//! `told_erases`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One entry of the open erases: the erase at `start`, or every erase from `start` through `through`, of which some have
/// lost their name.
#[derive(Clone, Copy)]
pub(super) struct Span {
    pub(super) start: u64,
    pub(super) through: u64,
    /// The entry is one erase.
    pub(super) single: bool,
}

/// What an entry holds for a reader at a position.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Above {
    /// Nothing that the reader has not seen.
    Nothing,
    /// This one erase.
    One(u64),
    /// Erases that the entry cannot name.
    Unnamed,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Span {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Nothing <==> self.through <= position,
        out matches Above::One(erase) ==> erase == self.start && self.single,
        out is Unnamed <==> position < self.through && !self.single,
    ))]
    pub(super) fn above(self, position: u64) -> Above {
        if self.through <= position { return Above::Nothing; }
        if self.single { Above::One(self.start) } else { Above::Unnamed }
    }
}

/// Whether an erase above `position` is closed and no longer among the entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (closed matches Some(closed) && position < closed)))]
pub(super) fn is_closed_above(closed: Option<u64>, position: u64) -> bool {
    match closed { Some(closed) => position < closed, None => false }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_reader_inside_a_joined_entry_gets_no_list() {
        let joined = Span { start: 4, through: 9, single: false };
        assert_eq!(joined.above(3), Above::Unnamed);
        assert_eq!(joined.above(8), Above::Unnamed);
        assert_eq!(joined.above(9), Above::Nothing);
        let one = Span { start: 4, through: 4, single: true };
        assert_eq!((one.above(3), one.above(4)), (Above::One(4), Above::Nothing));
        assert!(is_closed_above(Some(4), 3) && !is_closed_above(Some(4), 4) && !is_closed_above(None, 0));
    }
}
