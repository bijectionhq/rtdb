//! Which databases of a fork family a scan reads, and whether a member may be read without its writer.
//!
//! The walk over a family follows the edges from each parent to its children. The Verus area `family_walk` proves these steps.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the walk found of a member.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Met {
    /// The database that the scan was asked for.
    Root,
    /// Its disposal is over.
    Disposed,
    /// Its disposal was admitted. Its roots can be swept already, and children of it can still live.
    Disposing,
    Live,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Takes {
    Nothing,
    /// Its children are looked at, and it is not read itself.
    Children,
    /// It is read, and its children are looked at.
    Both,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> met is Disposed,
        out is Both <==> met is Root || met is Live,
))]
pub(super) fn takes(met: Met) -> Takes {
    match met {
        Met::Root | Met::Live => Takes::Both,
        Met::Disposing => Takes::Children,
        Met::Disposed => Takes::Nothing,
    }
}

/// What the head register names, and what a quorum round after that read answered.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Rest {
    Awake,
    /// Parked with everything through `recorded`. `answered` is what the round names, and `None` where it names no parked root.
    Parked { recorded: u64, answered: Option<u64> },
    Ended,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum ReadBy {
    /// Its writer answers for it.
    Writer,
    /// The prefix that the register names, on any node.
    Prefix,
    /// Nobody yet: the head moves.
    Nobody,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Writer <==> rest is Awake,
        out is Prefix ==> (rest matches Rest::Parked { recorded, answered } ==> answered == Some(recorded)),
        rest is Ended ==> out is Prefix,
        rest matches Rest::Parked { recorded, answered } ==> (answered == Some(recorded) ==> out is Prefix),
))]
pub(super) fn read_by(rest: Rest) -> ReadBy {
    match rest {
        Rest::Awake => ReadBy::Writer,
        Rest::Ended => ReadBy::Prefix,
        Rest::Parked { recorded, answered: Some(answered) } => if answered == recorded { ReadBy::Prefix } else { ReadBy::Nobody },
        Rest::Parked { answered: None, .. } => ReadBy::Nobody,
    }
}
