//! What a pool-wide listing of row deadlines does with an entry that it cannot list: whether the entry goes, whether its
//! database is named as not judged, and when a page ends.
//!
//! A page that leaves out a deadline that stands says so. It has a position to go on from, it names the database, or it is
//! refused. One database that cannot be read never ends the page of the others.
//!
//! `verification/verus/deadline_listing` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the head of a database does not hold an entry of the fired index as fired and pending.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum EntrySeen {
    /// A move brings the database into the pool, and its route is not published yet.
    Incoming,
    NoHead,
    /// The head lies in another pool. `routed_away` says that the route does too.
    Elsewhere { routed_away: bool },
    /// The database takes no claim of a deadline any more.
    Ended,
    /// The slot is armed: a fire recorded the entry and has not published its head.
    Armed,
    /// No slot of the head has the entry's name.
    NoSlot,
}

/// What becomes of an entry that is not listed.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum EntryLeft {
    /// No fired deadline stands behind it yet. The entry stays.
    NotYet,
    /// One may stand that cannot be told now. The entry stays, and the page names its database.
    Unjudged,
    /// None stands behind it, here or later. The entry goes.
    Forget,
}

/// What becomes of an entry whose database was seen as `seen`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Forget <==> (seen is Ended || seen is NoSlot || (seen is Elsewhere && seen->routed_away)),
        out is NotYet <==> seen is Armed,
))]
pub fn entry_left(seen: EntrySeen) -> EntryLeft {
    match seen {
        EntrySeen::Ended | EntrySeen::NoSlot => EntryLeft::Forget,
        EntrySeen::Elsewhere { routed_away } => if routed_away { EntryLeft::Forget } else { EntryLeft::Unjudged },
        EntrySeen::Armed => EntryLeft::NotYet,
        EntrySeen::Incoming | EntrySeen::NoHead => EntryLeft::Unjudged,
    }
}

/// What a listing does after a read of one database was refused.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum AfterRefusal {
    /// Reads the database again from its head, and may do so `left` times more.
    ReadAgain { left: u32 },
    /// Names the database as not judged and goes on with the others.
    Names,
    /// Ends the page with the refusal, which says nothing of one database.
    EndsPage,
}

/// What follows a refused read of one database. `damaged` says that this build cannot decode what is stored of it, and
/// `moved` that its head moved on during the read, which may be repeated `tries` times.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is EndsPage <==> !damaged && !moved,
        out is ReadAgain <==> moved && tries > 0,
        out is ReadAgain ==> out->left < tries,
))]
pub fn after_refusal(damaged: bool, moved: bool, tries: u32) -> AfterRefusal {
    if moved && tries > 0 { return AfterRefusal::ReadAgain { left: tries - 1 }; }
    if damaged || moved { AfterRefusal::Names } else { AfterRefusal::EndsPage }
}

/// Whether a page ends after it listed `listed` deadlines of at most `limit` and examined `examined` entries of at most `scan`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !out ==> listed < limit && examined < scan,
        out ==> listed >= limit || examined >= scan,
))]
pub fn page_ends(listed: usize, limit: usize, examined: usize, scan: usize) -> bool {
    listed >= limit || examined >= scan
}

#[test]
fn an_entry_goes_only_where_no_deadline_can_stand() {
    for seen in [EntrySeen::Ended, EntrySeen::NoSlot, EntrySeen::Elsewhere { routed_away: true }] {
        assert_eq!(entry_left(seen), EntryLeft::Forget);
    }
    for seen in [EntrySeen::Incoming, EntrySeen::NoHead, EntrySeen::Elsewhere { routed_away: false }] {
        assert_eq!(entry_left(seen), EntryLeft::Unjudged);
    }
    assert_eq!(entry_left(EntrySeen::Armed), EntryLeft::NotYet);
}

#[test]
fn a_damaged_database_is_named_and_an_unavailable_store_ends_the_page() {
    assert_eq!(after_refusal(true, false, 3), AfterRefusal::Names);
    assert_eq!(after_refusal(false, true, 3), AfterRefusal::ReadAgain { left: 2 });
    assert_eq!(after_refusal(false, true, 0), AfterRefusal::Names);
    assert_eq!(after_refusal(false, false, 3), AfterRefusal::EndsPage);
}

#[test]
fn a_page_ends_at_its_limit_or_its_scan() {
    assert!(!page_ends(1, 2, 3, 4));
    assert!(page_ends(2, 2, 3, 4));
    assert!(page_ends(0, 2, 4, 4));
}
