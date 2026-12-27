//! How long a member read may take, which member answers it, and what its caller hears of one that failed.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a member gave no answer.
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

/// What the caller of the read hears of it.
#[derive(Clone, Copy)]
pub(crate) enum Told {
    BasisRetired,
    Protected,
    /// The read may be tried again.
    Busy,
    /// The reason of the failure itself.
    Own,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn least(a: int, b: int) -> int { if a <= b { a } else { b } }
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
