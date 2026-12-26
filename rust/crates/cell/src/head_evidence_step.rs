//! What the End of a head is to a feed, a census and a reader, and where the evidence that the head lacks is looked for.
//!
//! `verification/verus/w18_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an End states as its cause.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Cause {
    /// A terminal seal. `readable`: its memo has a known layout.
    Terminal { readable: bool },
    Split,
    /// `named`: it names the successor.
    Lost { named: bool },
}

/// How the End was read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum How {
    Silent,
    Dropped,
    /// Other databases carry the data on.
    Carried,
    Lost,
    Unexplained,
}

/// What the pool feed tells of an End.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Fed {
    Dropped,
    Continued,
    Split,
    Lost,
    /// Nothing says that another database carries the data on, and it is no drop either.
    Unreadable,
}

/// How a member of a census ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Member {
    Dropped,
    Split,
    TerminalSeal,
    Lost,
}

/// Where the birth of a database is looked for next.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BirthLook {
    /// It was found.
    Found,
    /// The head would have stated it.
    Nowhere,
    Seals,
    Log,
}

/// What the name of a routed database says of it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Standing {
    Serves,
    /// The route does not name the pool yet, and the caller asks again.
    Moving,
    Gone,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A terminal seal without a readable memo tells nothing.
pub(crate) open spec fn told_of(cause: Cause) -> Fed {
    match cause {
        Cause::Terminal { readable } => if readable { Fed::Continued } else { Fed::Unreadable },
        Cause::Split => Fed::Split,
        Cause::Lost { named } => Fed::Lost,
    }
}

}

/// What the cause alone tells the feed, once the End is known to be no drop.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told_of(cause), !(out is Dropped)))]
fn fed_cause(cause: Cause) -> Fed {
    match cause {
        Cause::Terminal { readable } => if readable { Fed::Continued } else { Fed::Unreadable },
        Cause::Split => Fed::Split,
        Cause::Lost { .. } => Fed::Lost,
    }
}

/// A subscriber takes a drop for the proof that the data goes, so only a drop is told as one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Dropped <==> how is Dropped,
        !(how is Dropped) ==> out == told_of(cause),
))]
pub(crate) fn fed(how: How, cause: Cause) -> Fed {
    match how {
        How::Dropped => Fed::Dropped,
        How::Silent | How::Carried | How::Lost | How::Unexplained => fed_cause(cause),
    }
}

/// Which End carried the data on: a split, or else a terminal seal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Split <==> cause is Split,
        out is TerminalSeal <==> !(cause is Split),
))]
fn carried_member(cause: Cause) -> Member {
    match cause {
        Cause::Split => Member::Split,
        Cause::Terminal { .. } | Cause::Lost { .. } => Member::TerminalSeal,
    }
}

/// Whether the End names the database that took over.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> cause == (Cause::Lost { named: true })))]
fn names_successor(cause: Cause) -> bool {
    match cause {
        Cause::Lost { named } => named,
        Cause::Terminal { .. } | Cause::Split => false,
    }
}

/// How a member of a census ended. None for a head without an End, and for a loss that names no successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(Member::Dropped) <==> how is Dropped,
        out == Some(Member::Split) <==> how is Carried && cause is Split,
        out == Some(Member::TerminalSeal) <==> how is Carried && !(cause is Split),
        out == Some(Member::Lost) <==> how is Lost && cause == (Cause::Lost { named: true }),
))]
pub(crate) fn member(how: How, cause: Cause) -> Option<Member> {
    match how {
        How::Dropped => Some(Member::Dropped),
        How::Carried => Some(carried_member(cause)),
        How::Lost => if names_successor(cause) { Some(Member::Lost) } else { None },
        How::Silent | How::Unexplained => None,
    }
}

/// Whether the head has an End that a reader can be told of.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> how is Silent))]
pub(crate) fn tells_end(how: How) -> bool {
    match how {
        How::Silent => false,
        How::Dropped | How::Carried | How::Lost | How::Unexplained => true,
    }
}

/// Whether disposal recorded a drop. `drop` is none where it recorded no end, and else says that the end is a drop.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> drop == Some(true)))]
pub(crate) fn is_recorded_drop(drop: Option<bool>) -> bool {
    match drop {
        Some(drop) => drop,
        None => false,
    }
}

/// Where the birth is looked for once the head was read. A scoped head states its birth, so what it lacks is nowhere else.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Found <==> stated,
        out is Nowhere <==> !stated && scoped,
        out is Seals <==> !stated && !scoped && seals,
        out is Log <==> !stated && !scoped && !seals,
))]
pub(crate) fn after_head(stated: bool, scoped: bool, seals: bool) -> BirthLook {
    if stated {
        BirthLook::Found
    } else if scoped {
        BirthLook::Nowhere
    } else if seals {
        BirthLook::Seals
    } else {
        BirthLook::Log
    }
}

/// The log is read where the seals do not hold the birth, so their silence never says that there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Found <==> found, out is Log <==> !found))]
pub(crate) fn after_seals(found: bool) -> BirthLook {
    if found { BirthLook::Found } else { BirthLook::Log }
}

/// `own` is none where the name serves no database, and else says that it serves this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Moving <==> moving,
        out is Serves <==> !moving && own == Some(true),
        out is Gone <==> !moving && own != Some(true),
))]
pub(crate) fn name_standing(moving: bool, own: Option<bool>) -> Standing {
    if moving {
        return Standing::Moving;
    }
    match own {
        Some(true) => Standing::Serves,
        Some(false) | None => Standing::Gone,
    }
}
