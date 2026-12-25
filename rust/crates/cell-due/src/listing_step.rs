//! What a pool-wide listing of row deadlines does with an entry that it cannot list: whether the entry goes, whether its
//! database is named as not judged, and when a page ends.
//!
//! A page that leaves out a deadline that stands says so. It has a position to go on from, it names the database, it counts a key
//! that names no database, or it is refused. One database or one key that cannot be read never ends the page of the others.
//!
//! `verification/verus/deadline_listing` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the head of a database does not hold an entry of the fired index as fired and pending.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
        out is Forget <==> (seen is Ended || seen is NoSlot || seen == (EntrySeen::Elsewhere { routed_away: true })),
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

/// How many databases in a row may give no answer before a listing reads no other one. A store or a keeper that is down is
/// silent for all of them, and each silence costs its whole time limit.
pub const SILENT_DATABASES: usize = 4;

/// What a refused read of one database says.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Refused {
    /// Its head moved on during the read.
    Moved,
    /// The database cannot be judged: its bytes do not decode, it ended meanwhile, or the read is larger than it may be.
    OfDatabase,
    /// No answer, or no room for one now. It may be this database alone or every one.
    Silent,
    /// No database of the pool is answered here, as in a region that another one replaced.
    OfPool,
}

/// What a listing does after a read of one database was refused.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AfterRefusal {
    /// Reads the database again from its head, and may do so `left` times more.
    ReadAgain { left: u32 },
    /// Names the database as not judged and goes on with the others, of which `silent` more may give no answer.
    Names { silent: usize },
    /// Ends the page with the refusal, which says nothing of one database.
    EndsPage,
}

/// What follows a refused read of one database. The read of a head that moved may be repeated `tries` times, and `silent` more
/// databases may give no answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is EndsPage <==> refused is OfPool || (refused is Silent && silent == 0),
        out is ReadAgain <==> refused is Moved && tries > 0,
        out matches AfterRefusal::ReadAgain { left } ==> left < tries,
        out matches AfterRefusal::Names { silent: s } ==> s == (if refused is Silent { silent - 1 } else { silent as int }),
))]
pub fn after_refusal(refused: Refused, tries: u32, silent: usize) -> AfterRefusal {
    match refused {
        Refused::Moved => if tries > 0 { AfterRefusal::ReadAgain { left: tries - 1 } } else { AfterRefusal::Names { silent } },
        Refused::OfDatabase => AfterRefusal::Names { silent },
        Refused::Silent => if silent > 0 { AfterRefusal::Names { silent: silent - 1 } } else { AfterRefusal::EndsPage },
        Refused::OfPool => AfterRefusal::EndsPage,
    }
}

/// What a key of the due queue says of the due behind it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum KeyNames {
    /// The due that it was written for.
    Due,
    /// Only that it is no row deadline.
    OtherKind,
    /// Nothing. A row deadline may stand behind it, so the page counts it.
    Nothing,
}

/// What a key names. `reads` says that this build reads it, and `other_kind` that it carries the kind of another due.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Due <==> reads,
        out is Nothing <==> !reads && !other_kind,
))]
pub fn key_names(reads: bool, other_kind: bool) -> KeyNames {
    if reads { return KeyNames::Due; }
    if other_kind { KeyNames::OtherKind } else { KeyNames::Nothing }
}

/// Whether a page ends after it listed `listed` deadlines of at most `limit` and examined `examined` entries of at most `scan`,
/// where `silent` more databases may give no answer. It ends with a position, so the next page goes on behind the silent ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !out ==> listed < limit && examined < scan && silent > 0,
        out ==> listed >= limit || examined >= scan || silent == 0,
))]
pub fn page_ends(listed: usize, limit: usize, examined: usize, scan: usize, silent: usize) -> bool {
    listed >= limit || examined >= scan || silent == 0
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
fn one_database_is_named_and_only_the_pool_ends_the_page() {
    assert_eq!(after_refusal(Refused::OfDatabase, 3, 0), AfterRefusal::Names { silent: 0 });
    assert_eq!(after_refusal(Refused::Moved, 3, 4), AfterRefusal::ReadAgain { left: 2 });
    assert_eq!(after_refusal(Refused::Moved, 0, 4), AfterRefusal::Names { silent: 4 });
    assert_eq!(after_refusal(Refused::Silent, 3, 2), AfterRefusal::Names { silent: 1 });
    assert_eq!(after_refusal(Refused::Silent, 3, 0), AfterRefusal::EndsPage);
    assert_eq!(after_refusal(Refused::OfPool, 3, 4), AfterRefusal::EndsPage);
}

#[test]
fn a_key_is_passed_in_silence_only_if_it_carries_another_kind() {
    assert_eq!(key_names(true, false), KeyNames::Due);
    assert_eq!(key_names(true, true), KeyNames::Due);
    assert_eq!(key_names(false, true), KeyNames::OtherKind);
    assert_eq!(key_names(false, false), KeyNames::Nothing);
}

#[test]
fn a_page_ends_at_its_limit_at_its_scan_or_at_too_many_silent_databases() {
    assert!(!page_ends(1, 2, 3, 4, 1));
    assert!(page_ends(2, 2, 3, 4, 1));
    assert!(page_ends(0, 2, 4, 4, 1));
    assert!(page_ends(0, 2, 0, 4, 0));
}
