//! Where a page of forks ends, which ended database can still be forked, and in which order the traces of a fork are read.
//!
//! `verification/verus/w20_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a database ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Ending {
    Dropped,
    Sealed,
    Split,
    Lost,
}

/// A place that can tell of a fork.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Trace {
    /// The birth record in the cell.
    Birth,
    /// The disposition in this pool.
    Disposition,
    /// A lineage register. It keeps what the other two lose with a disposal.
    Register,
}

#[cfg(verus_keep_ghost)]
verus! {

/// How many places were read once `last` was.
pub(super) open spec fn traces_read(last: Option<Trace>) -> int {
    match last {
        None => 0,
        Some(Trace::Birth) => 1,
        Some(Trace::Disposition) => 2,
        Some(Trace::Register) => 3,
    }
}

}

/// Whether a fork is on the page that goes on after the id `after`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (after is Some && child <= after->Some_0)))]
pub(super) fn is_after(child: u128, after: Option<u128>) -> bool {
    match after {
        None => true,
        Some(after) => child > after,
    }
}

/// How many forks are looked at for a page of `limit`: one more, which shows that another page follows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        limit < usize::MAX ==> out == limit + 1,
        limit == usize::MAX ==> out == limit,
))]
pub(super) fn looked_at(limit: usize) -> usize {
    if limit < usize::MAX { limit + 1 } else { limit }
}

/// How many of the `found` forks the page lists.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= limit && out <= found,
        out == limit || out == found,
))]
pub(super) fn listed(found: usize, limit: usize) -> usize {
    if found > limit { limit } else { found }
}

/// The place of the fork after which the next page goes on, `None` where this page is the last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> found > limit && limit > 0,
        out matches Some(last) ==> last + 1 == limit,
))]
pub(super) fn last_listed(found: usize, limit: usize) -> Option<usize> {
    if found > limit && limit > 0 { Some(limit - 1) } else { None }
}

/// Whether the cut at which a database ended can be forked while its forks are retained.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> ending is Dropped || ending is Lost))]
pub(super) fn end_can_be_forked(ending: Ending) -> bool {
    match ending {
        Ending::Sealed | Ending::Split => true,
        Ending::Dropped | Ending::Lost => false,
    }
}

/// The place to read after `last`, `None` once `told` says that this one told of the fork, or once every place was read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> last is Some && (told || last == Some(Trace::Register)),
        out is Some ==> traces_read(out) == traces_read(last) + 1,
))]
pub(super) fn next_trace(last: Option<Trace>, told: bool) -> Option<Trace> {
    match last {
        None => Some(Trace::Birth),
        Some(read) => {
            if told {
                return None;
            }
            match read {
                Trace::Birth => Some(Trace::Disposition),
                Trace::Disposition => Some(Trace::Register),
                Trace::Register => None,
            }
        }
    }
}
