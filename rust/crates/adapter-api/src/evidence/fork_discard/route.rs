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

/// Only a replay of the named nonzero child may consume a terminal reply.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (replay && matches_child && width == 16 && !zero && !current_scope),
))]
pub(super) fn replay_child(replay: bool, matches_child: bool, width: usize, zero: bool, current_scope: bool) -> bool {
    replay && matches_child && width == 16 && !zero && !current_scope
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Cause {
    Dropped,
    Ended,
    Lost,
    Rebound,
    Unspecified,
}

/// Both kinds of spent reply exclude a target. A loss must name one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Ok::<Option<T>, ()>(None) <==> ((cause is Dropped || cause is Ended) && target is None),
    out matches Ok(Some(destination)) ==> cause is Lost && target == Some(destination),
    cause is Lost && target is Some ==> out == Ok::<Option<T>, ()>(target),
))]
pub(super) fn ending<T>(cause: Cause, target: Option<T>) -> Result<Option<T>, ()> {
    match (cause, target) {
        (Cause::Dropped | Cause::Ended, None) => Ok(None),
        (Cause::Lost, Some(destination)) => Ok(Some(destination)),
        _ => Err(()),
    }
}

/// A loss may have no shared prefix yet. A surviving prefix carries a time exactly at nonzero positions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!zero && !same_child && !certificate && (match prefix {
        None => true,
        Some((original, position, timed)) => original && position is Some && (timed == (position != Some(0u64))),
    })),
))]
pub(super) fn successor(
    zero: bool, same_child: bool, certificate: bool, prefix: Option<(bool, Option<u64>, bool)>,
) -> bool {
    if zero || same_child || certificate { return false; }
    match prefix {
        None => true,
        Some((true, Some(position), timed)) => timed == (position != 0),
        Some(_) => false,
    }
}

/// Bind both identities and both commitments before interpreting a retirement fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !empty.0 && !empty.1 && home.0 && home.1 && child_feed.0 && child_feed.1 && digests.0 && digests.1,
))]
pub(super) fn receipt_matches(
    empty: (bool, bool), home: (bool, bool), child_feed: (bool, bool), digests: (bool, bool),
) -> bool {
    let (no_cell, no_pool) = empty;
    let (cell, pool) = home;
    let (child, feed) = child_feed;
    let (reservation, decision) = digests;
    !no_cell && !no_pool && cell && pool && child && feed && reservation && decision
}
