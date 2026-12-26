//! What a family subject scan admits and spends, and what its caller hears of a member that failed.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a Read names beside its family query. A family scan admits none of them.
#[derive(Clone, Copy)]
pub(crate) struct Scoped {
    pub(crate) selector: bool,
    pub(crate) writer_epoch: bool,
    pub(crate) cut_evidence: bool,
    pub(crate) signed_cut: bool,
    pub(crate) staged: bool,
    pub(crate) section: bool,
}

/// Why a member gave no page.
#[derive(Clone, Copy)]
pub(crate) enum Failure {
    CutRetired,
    NotFound,
    Forbidden,
    ReplicationDiffers,
    Unavailable,
    Route,
    Other,
}

/// What the caller of the scan hears of it.
#[derive(Clone, Copy)]
pub(crate) enum Told {
    BasisRetired,
    Protected,
    /// The scan may be tried again.
    Busy,
    /// The reason of the failure itself.
    Own,
}

/// The root database that a routed query names.
#[derive(Clone, Copy)]
pub(crate) enum RootNamed {
    Nowhere,
    Route,
    Another,
    Unreadable,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn least(a: int, b: int) -> int { if a <= b { a } else { b } }
}

/// Whether a Read is an unscoped one of the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!read.selector && !read.writer_epoch && !read.cut_evidence && !read.signed_cut && !read.staged
        && !read.section),
))]
pub(crate) fn unscoped_head(read: Scoped) -> bool {
    !(read.selector || read.writer_epoch || read.cut_evidence || read.signed_cut || read.staged || read.section)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (visits > 0 && rows > 0)))]
pub(crate) fn work_positive(visits: u32, rows: u32) -> bool {
    visits != 0 && rows != 0
}

/// The part of an asked budget that one page may spend.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == least(asked as int, most as int)))]
pub(crate) fn page_budget(asked: u32, most: u32) -> u32 {
    if asked < most { asked } else { most }
}

/// The rows left after a member page. None is left to a page that read more than it was given.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> scanned <= rows,
    out matches Some(left) ==> left + scanned == rows,
))]
pub(crate) fn rows_left(rows: u32, scanned: u32) -> Option<u32> {
    if scanned <= rows { Some(rows - scanned) } else { None }
}

/// The nanoseconds that the member reads of a call may take. A call without a deadline has the most.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= most,
    left is None ==> out == most,
    left matches Some(left) ==> out == least(left as int, most as int),
))]
pub(crate) fn read_nanos(left: Option<u128>, most: u64) -> u64 {
    match left {
        Some(left) => if left < most as u128 { left as u64 } else { most },
        None => most,
    }
}

/// An admitted clock skew in signed microseconds, unless they cannot hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> micros <= i64::MAX,
    out matches Some(skew) ==> skew >= 0 && skew == micros,
))]
pub(crate) fn skew_micros(micros: u128) -> Option<i64> {
    if micros <= i64::MAX as u128 { Some(micros as i64) } else { None }
}

/// A later try may read a member that is missing, moved or not reached, and no other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is BasisRetired <==> failure is CutRetired,
    out is Protected <==> failure is Forbidden,
    out is Busy <==> failure is NotFound || failure is Route || failure is Unavailable,
))]
pub(crate) fn told(failure: Failure) -> Told {
    match failure {
        Failure::CutRetired => Told::BasisRetired,
        Failure::Forbidden => Told::Protected,
        Failure::NotFound | Failure::Route | Failure::Unavailable => Told::Busy,
        Failure::ReplicationDiffers | Failure::Other => Told::Own,
    }
}

/// Whether a routed query names no other root than its route.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (named is Nowhere || named is Route)))]
pub(crate) fn root_agrees(named: RootNamed) -> bool {
    match named {
        RootNamed::Nowhere | RootNamed::Route => true,
        RootNamed::Another | RootNamed::Unreadable => false,
    }
}

/// Whether a peer gave no answer of its own, so that the member counts as incomplete.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (unavailable || unknown)))]
pub(crate) fn peer_lost(unavailable: bool, unknown: bool) -> bool {
    if unknown { true } else { unavailable }
}

/// Whether two databases are the same one.
#[allow(clippy::indexing_slicing, reason = "The loop reads below the fixed length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (served@ =~= asked@)))]
pub(crate) fn member_served(served: &[u8; 16], asked: &[u8; 16]) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= 16,
            forall|at: int| 0 <= at < next ==> #[trigger] served@[at] == asked@[at],
        decreases 16 - next,
    ))]
    while next < 16 {
        if served[next] != asked[next] { return false; }
        next += 1;
    }
    true
}
