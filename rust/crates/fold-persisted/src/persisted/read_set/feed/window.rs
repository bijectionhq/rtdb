//! Which versions of a row a page of a feed holds, by the commits that wrote them.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The commits that one page of a feed tells of, `(since, through]`. Of an older commit the page needs what stood at `since`:
/// the images that its changes replaced, and what an erase in the window left.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct FeedWindow {
    pub since: u64,
    pub through: u64,
}

/// What a page does with one version of a row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Part {
    /// It is held: the page tells of it, or it is an erase, which hides older versions wherever it lies.
    Told,
    /// It is held while it stands at the start of the window.
    Older,
    /// It is left, and at most names the row.
    Newer,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FeedWindow {
    /// The part of a version recorded `at`. One that records no position may lie in the window, so it is held.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Told <==> (at is None || (at matches Some(n) && self.since < n && (n <= self.through || erases))),
        out is Newer ==> !erases && (at matches Some(at) && self.through < at),
        out is Older ==> (at matches Some(at) && at <= self.since),
        at matches Some(at) ==> self.since < at <= self.through ==> out is Told,
        at matches Some(at) ==> at <= self.since ==> out is Older,
        at matches Some(at) ==> self.since < at && self.through < at && !erases ==> out is Newer,
    ))]
    pub(super) fn part(self, at: Option<u64>, erases: bool) -> Part {
        match at {
            Some(at) => if at <= self.since {
                Part::Older
            } else if at > self.through && !erases {
                Part::Newer
            } else {
                Part::Told
            },
            None => Part::Told,
        }
    }
}

/// What a page does with an older version that no longer stands at the start of its window.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fallen {
    /// It is held as the put that the reader of labels could read.
    Read,
    /// It is held as the put that names the row.
    Named,
    /// It is let go.
    Gone,
}

/// Where such a version goes. `reads` says that the reader of labels could read it and `put` that it is a put. A reader hears
/// of a later erase only by a put that he could read, and no page can tell a row that nothing names, so the first of each kind
/// stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Gone ==> (reads ==> holds_read) && (put ==> holds_named),
    out is Read <==> reads && !holds_read,
    out is Named <==> (holds_read || !reads) && put && !holds_named,
))]
pub(super) fn fallen(holds_read: bool, reads: bool, holds_named: bool, put: bool) -> Fallen {
    if !holds_read && reads {
        Fallen::Read
    } else if !holds_named && put {
        Fallen::Named
    } else {
        Fallen::Gone
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_version_goes_only_where_another_one_names_the_row() {
        assert_eq!((fallen(false, true, false, true), fallen(true, true, false, true)), (Fallen::Read, Fallen::Named));
        assert_eq!((fallen(true, true, true, true), fallen(false, false, false, false)), (Fallen::Gone, Fallen::Gone));
    }

    #[test]
    fn a_page_tells_of_its_own_commits_and_of_every_later_erase() {
        let window = FeedWindow { since: 4, through: 6 };
        let parts = |erases| [Some(4), Some(5), Some(6), Some(7), None].map(|at| window.part(at, erases));
        assert_eq!(parts(false), [Part::Older, Part::Told, Part::Told, Part::Newer, Part::Told]);
        assert_eq!(parts(true), [Part::Older, Part::Told, Part::Told, Part::Told, Part::Told]);
    }
}
