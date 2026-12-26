//! What the birth of a fork says of its path, its parent and its time.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which root of the parent a birth inherits.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Inherited {
    /// The files of the birth are not those of one root of the parent.
    Nothing,
    /// The birth names itself as its parent, or its image does not rest on a fork.
    Refused,
    Parent,
}

/// What a fork cut says of the losses on the path to its parent.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Losses { Declared { admitted: bool }, Undeclared }

#[cfg(verus_keep_ghost)]
verus! {

/// The image of a birth holds other rows than the root that it was read from.
pub(super) open spec fn differs(filtered: bool, shared: bool) -> bool { filtered || shared }

/// The path of a birth stands: its declared losses are the admitted ones, or it has none and ends as the birth states.
pub(super) open spec fn path_stands(losses: Losses, found: int, stated: bool) -> bool {
    match losses {
        Losses::Declared { admitted } => admitted,
        Losses::Undeclared => found == 0 && stated,
    }
}

}

/// The time that a root records, or `None` where it holds the least one, which no commit has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> through == least,
    out matches Some(time) ==> time == through,
))]
pub(super) fn recorded_time(through: i64, least: i64) -> Option<i64> {
    if through == least { None } else { Some(through) }
}

/// Whether the path ends in a birth that reads as of `time`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> as_of == Some(time)))]
pub(super) fn reads_as_of(as_of: Option<i64>, time: i64) -> bool {
    match as_of {
        Some(read) => read == time,
        None => false,
    }
}

/// Whether the path that the manifests name is the one that the birth states. `found` counts the losses on it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == path_stands(losses, found as int, stated)))]
pub(super) fn path_admitted(losses: Losses, found: usize, stated: bool) -> bool {
    match losses {
        Losses::Declared { admitted } => admitted,
        Losses::Undeclared => found == 0 && stated,
    }
}

/// Whether the image of a birth is a projection of its parent's root, by a filter or by shared files.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == differs(filtered, shared)))]
pub(super) fn is_projected(filtered: bool, shared: bool) -> bool {
    filtered || shared
}

/// Which root of `parent` the birth of `child` inherits. `forked` says that its image rests on a fork.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Nothing <==> projected,
    out is Parent <==> !projected && parent != child && forked,
))]
pub(super) fn inherited(projected: bool, parent: u128, child: u128, forked: bool) -> Inherited {
    if projected {
        Inherited::Nothing
    } else if parent != child && forked {
        Inherited::Parent
    } else {
        Inherited::Refused
    }
}
