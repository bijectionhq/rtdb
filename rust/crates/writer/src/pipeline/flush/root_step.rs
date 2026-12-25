//! When a writer may cut a root, what a root still owes, and what certifies it. `verification/verus/root_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What certifies the checkpoint of a root.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Certificate {
    /// The fence of the sealed segment that ends at the root.
    Sealed,
    /// The writer's own segment.
    Open,
    /// Nothing. The root covers another position than the boundary its cut names.
    Elsewhere,
}

/// Whether the writer at `writer` holds the seat at `seat` over a prefix that no later writer appended to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (seat == writer && prefix <= writer)))]
pub(super) fn holds_prefix(writer: u64, seat: u64, prefix: u64) -> bool { seat == writer && prefix <= writer }

/// Whether the writer at `asked` may cut a root now. `settled` is the epoch of the writer that serves, if all it decided is
/// applied. `None` says that another writer serves.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(true) <==> settled == Some(asked),
    out == Some(false) <==> settled is None,
))]
pub(super) fn may_cut(settled: Option<u64>, asked: u64) -> Option<bool> {
    match settled {
        None => Some(false),
        Some(serving) => if serving == asked { Some(true) } else { None },
    }
}

/// Whether an erase job is still owed to the files that this writer's next root names: `unrooted` for versions masked under
/// an older mark, `sketches` for sketch pages cut after a drop.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (unrooted || sketches)))]
pub(super) fn owes_jobs(unrooted: bool, sketches: bool) -> bool { unrooted || sketches }

/// Whether a park may publish the newest root as it is. It may not while that root is `withheld`, because the parked head
/// would name the files that its erase jobs did not reach.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(unrooted || sketches || withheld)))]
pub(super) fn parks_as_it_is(unrooted: bool, sketches: bool, withheld: bool) -> bool { !owes_jobs(unrooted, sketches) && !withheld }

/// What certifies a root that covers `through`, where a boundary cut names `boundary`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Open <==> boundary is None,
    out is Sealed <==> boundary == Some(through),
))]
pub(super) fn certificate(boundary: Option<u64>, through: u64) -> Certificate {
    match boundary {
        None => Certificate::Open,
        Some(end) => if end == through { Certificate::Sealed } else { Certificate::Elsewhere },
    }
}
