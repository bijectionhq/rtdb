//! Whether a page of a feed opens at a cursor.
//!
//! The history behind a cursor can have lost a version that the page would have to show. An erase can have taken the name of a
//! row, a restore can have undone the cursor, and an older head can lack what the reader has seen. Each of them is asked here,
//! in one order, so that no feed opens past one. Verus area `page_chain`.

#![allow(unexpected_cfgs)]

use super::page_start::PageStart;
#[cfg(verus_keep_ghost)]
use rtdb_typed::changes::is_within;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the heads say at the cursor of a page. `M` is what the caller knows of a restore.
pub(crate) struct Cursor<M> {
    pub(crate) start: PageStart,
    /// The head at which the feed opened, for a reader who held nothing then.
    pub(crate) opened: Option<u64>,
    /// The last version that the page can show.
    pub(crate) seen: u64,
    /// The first version whose history is whole ([`floor_of`]).
    pub(crate) floor: u64,
    /// The last version whose erases name no row any more.
    pub(crate) named: Option<u64>,
    /// The record after the cursor that showed copies which no change names.
    pub(crate) shown: Option<u64>,
    /// The restore that undid the cursor, or went back to it, with the version that it went back to.
    pub(crate) restore: Option<(u64, M)>,
}

/// What the page does at its cursor.
pub(crate) enum Opening<M> {
    /// The head is older than the one that the feed opened at.
    Behind,
    /// The history has lost a version after the cursor.
    Unread,
    /// No change tells of the copies that the record at this version showed.
    Untold(u64),
    Restored(M),
    /// The cursor lies after the last version.
    Ahead,
    Open {
        /// The page ends with the commit that the cursor lies in, because a restore went back to it.
        ends_here: bool,
    },
}

#[cfg(verus_keep_ghost)]
verus! {

impl<M> Cursor<M> {
    pub(crate) open spec fn is_behind(self) -> bool { self.opened matches Some(opened) && opened > self.seen }

    /// An erase after the cursor, or in the commit that the cursor lies in, can have no name left.
    pub(crate) open spec fn is_unread(self) -> bool {
        self.start.after < self.floor || (self.start.inside && self.named == Some(self.start.after))
    }

    pub(crate) open spec fn is_undone(self) -> bool {
        self.restore matches Some(restore) && !(self.start.inside && restore.0 == self.start.after)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<M> Cursor<M> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Open <==> !self.is_behind() && !self.is_unread() && self.shown is None && !self.is_undone()
            && self.start.after <= self.seen,
        out matches Opening::Open { ends_here } ==> ends_here == (self.restore is Some),
        out is Behind <==> self.is_behind(),
        out is Unread <==> !self.is_behind() && self.is_unread(),
        out matches Opening::Untold(shown) ==> self.shown == Some(shown) && !self.is_unread(),
        out matches Opening::Restored(mark) ==> self.is_undone() && self.restore->Some_0.1 == mark && !self.is_unread() && self.shown is None,
        out is Ahead ==> self.start.after > self.seen && !self.is_undone(),
    ))]
    pub(super) fn opening(self) -> Opening<M> {
        if let Some(opened) = self.opened {
            if opened > self.seen { return Opening::Behind; }
        }
        let after = self.start.after;
        let unnamed = match self.named { Some(named) => self.start.inside && named == after, None => false };
        if after < self.floor || unnamed { return Opening::Unread; }
        if let Some(shown) = self.shown { return Opening::Untold(shown); }
        let ends_here = match self.restore {
            Some((cap, mark)) => {
                if !self.start.finishes(Some(cap)) { return Opening::Restored(mark); }
                true
            }
            None => false,
        };
        if after > self.seen { Opening::Ahead } else { Opening::Open { ends_here } }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out >= one, other matches Some(other) ==> out >= other, out == one || other == Some(out)))]
fn later(one: u64, other: Option<u64>) -> u64 {
    match other { Some(other) if other > one => other, _ => one }
}

/// The first version from which every history that the feed reads is whole: that of the `owner` of its rows, that of `home`,
/// and that of a `series`. `named` is the last version whose erases name no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= least, out >= owner, out >= home,
    series matches Some(at) ==> out >= at,
    named matches Some(at) ==> out >= at,
    out == least || out == owner || out == home || series == Some(out) || named == Some(out),
))]
pub(super) fn floor_of(least: u64, series: Option<u64>, owner: u64, home: u64, named: Option<u64>) -> u64 {
    later(later(later(later(least, series), Some(owner)), Some(home)), named)
}

/// Whether a page from `start` can show a version up to `last`, on a head that shows none after `seen`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> exists|at: u64| at <= seen && #[trigger] is_within(at, start.after, last, start.inside),
))]
pub(super) fn shows(start: PageStart, last: u64, seen: u64) -> bool {
    let end = if last < seen { last } else { seen };
    let out = if start.inside { start.after <= end } else { start.after < end };
    #[cfg(verus_keep_ghost)]
    proof! { if out { assert(is_within(end, start.after, last, start.inside)); } }
    out
}

/// The last version that the time floor has passed. `later` is the first version whose time lies after the floor. Without one
/// the floor has passed the whole line up to `head`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    later matches Some(first) ==> forall|at: u64| at < first ==> at <= out,
    later matches Some(first) ==> out < first || first == 0,
    later is None ==> out == head,
))]
pub(super) fn last_passed(later: Option<u64>, head: u64) -> u64 {
    match later {
        Some(first) => if first == 0 { 0 } else { first - 1 },
        None => head,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn at(after: u64, inside: bool) -> Cursor<char> {
        Cursor { start: PageStart { after, inside }, opened: None, seen: 9, floor: 0, named: None, shown: None, restore: None }
    }

    /// Unrun.
    #[test]
    fn a_page_opens_only_where_nothing_after_its_cursor_is_lost() {
        assert!(matches!(at(5, false).opening(), Opening::Open { ends_here: false }));
        assert!(matches!(Cursor { opened: Some(10), floor: 6, ..at(5, false) }.opening(), Opening::Behind));
        assert!(matches!(Cursor { floor: 6, shown: Some(7), ..at(5, false) }.opening(), Opening::Unread));
        assert!(matches!(Cursor { floor: 5, named: Some(5), ..at(5, true) }.opening(), Opening::Unread));
        assert!(matches!(Cursor { floor: 5, named: Some(5), ..at(5, false) }.opening(), Opening::Open { .. }));
        assert!(matches!(Cursor { shown: Some(7), restore: Some((4, 'r')), ..at(5, false) }.opening(), Opening::Untold(7)));
        assert!(matches!(Cursor { restore: Some((4, 'r')), ..at(12, false) }.opening(), Opening::Restored('r')));
        assert!(matches!(Cursor { restore: Some((5, 'r')), ..at(5, false) }.opening(), Opening::Restored('r')));
        assert!(matches!(Cursor { restore: Some((5, 'r')), ..at(5, true) }.opening(), Opening::Open { ends_here: true }));
        assert!(matches!(at(10, false).opening(), Opening::Ahead));
    }

    /// Unrun.
    #[test]
    fn a_floor_is_the_latest_of_all_histories() {
        assert_eq!([floor_of(3, None, 1, 2, None), floor_of(1, Some(7), 5, 6, Some(4)), floor_of(0, None, 0, 0, Some(8))], [3, 7, 8]);
        let start = PageStart { after: 5, inside: false };
        assert!(!shows(start, 5, 9) && shows(start, 6, 9) && !shows(start, 9, 5) && shows(PageStart { inside: true, ..start }, 5, 9));
        assert_eq!([last_passed(Some(4), 9), last_passed(Some(0), 9), last_passed(None, 9)], [3, 0, 9]);
    }
}
