//! A reservation lookup names the complete fork and consumes only its own directory reply.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> parent is Some,
    out matches Some(fields) ==> parent == Some(fields.0) && fields.1 == child && fields.2 == feed,
))]
pub(super) fn query<P, C, F>(parent: Option<P>, child: C, feed: F) -> Option<(P, C, F)> {
    match parent {
        Some(cut) => Some((cut, child, feed)),
        None => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Reply<P, R> {
    Reservation { exact: bool, pool: P },
    Parent { generation: u64, pool: P },
    Refused(R),
    Missing,
}

/// A parent fallback names a destination only when the parent route has a generation.
/// A different database cannot supply even a refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !same_database ==> out is None,
    same_database ==> out == (match reply {
        Reply::Reservation { exact, pool } => if exact { Some(Ok(pool)) } else { None },
        Reply::Parent { generation, pool } => if generation > 0 { Some(Ok(pool)) } else { None },
        Reply::Refused(reason) => Some(Err(reason)),
        Reply::Missing => None,
    }),
))]
pub(super) fn destination<P, R>(same_database: bool, reply: Reply<P, R>) -> Option<Result<P, R>> {
    if !same_database { return None; }
    match reply {
        Reply::Reservation { exact: true, pool } => Some(Ok(pool)),
        Reply::Parent { generation, pool } => if generation == 0 { None } else { Some(Ok(pool)) },
        Reply::Refused(reason) => Some(Err(reason)),
        Reply::Reservation { exact: false, .. } | Reply::Missing => None,
    }
}

/// A matched route with no name is malformed, independently of its source.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> length == 0,
    out matches Some(name) ==> name == pool,
))]
pub(super) fn named<P>(length: usize, pool: P) -> Option<P> {
    if length == 0 { None } else { Some(pool) }
}
