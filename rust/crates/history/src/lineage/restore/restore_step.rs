//! Which fields a restore section and its scope must state, and in which order an absent one is refused.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Two fields that a record states together.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Stated<A, B> {
    Both(A, B),
    FirstAbsent,
    SecondAbsent,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn stated<A, B>(first: Option<A>, second: Option<B>) -> Stated<A, B> {
    match first {
        None => Stated::FirstAbsent,
        Some(first) => match second {
            None => Stated::SecondAbsent,
            Some(second) => Stated::Both(first, second),
        },
    }
}

/// Whether so many bytes are the frame of an exact cut.
pub open spec fn frames(bytes: int) -> bool {
    bytes > 0
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stated(first, second),
))]
pub(super) fn both<A, B>(first: Option<A>, second: Option<B>) -> Stated<A, B> {
    match first {
        None => Stated::FirstAbsent,
        Some(first) => match second {
            None => Stated::SecondAbsent,
            Some(second) => Stated::Both(first, second),
        },
    }
}

/// A scope names both parts of its place and advances an existing writer epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 0 < predecessor < successor && pool@.len() > 0 && cell@.len() > 0,
))]
pub(super) fn advances_scope(predecessor: u64, successor: u64, pool: &str, cell: &str) -> bool {
    predecessor != 0 && successor > predecessor && !pool.is_empty() && !cell.is_empty()
}

/// The marker must follow its cap and leave the reserved upper bound unused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> cap < commit < i64::MAX,
))]
pub(super) fn marker_time(cap: i64, commit: i64) -> bool {
    commit > cap && commit != i64::MAX
}

/// Whether the writer may record an exact cut with a frame of so many bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> frames(bytes as int),
))]
pub(super) fn records_frame(bytes: usize) -> bool {
    bytes != 0
}

/// The frame of an exact cut as it is read: an empty one is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (recorded matches Some(frame) && frames(frame@.len() as int)),
        out is Some ==> out == recorded,
))]
pub(super) fn read_frame(recorded: Option<Vec<u8>>) -> Option<Vec<u8>> {
    match recorded {
        Some(frame) => if frame.len() > 0 { Some(frame) } else { None },
        None => None,
    }
}

/// The epochs and the place of a scope, which it states whole or not at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> predecessor is Some && successor is Some && pool is Some && cell is Some,
        out matches Some(scope) ==> predecessor == Some(scope.0) && successor == Some(scope.1)
            && pool == Some(scope.2) && cell == Some(scope.3),
))]
pub(super) fn whole_scope<N>(
    predecessor: Option<u64>, successor: Option<u64>, pool: Option<N>, cell: Option<N>,
) -> Option<(u64, u64, N, N)> {
    match (predecessor, successor, pool, cell) {
        (Some(predecessor), Some(successor), Some(pool), Some(cell)) => Some((predecessor, successor, pool, cell)),
        _ => None,
    }
}

/// The database of a scope and the digest of the retry that it answers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> database is Some && retry is Some,
        out matches Some(identity) ==> database == Some(identity.0) && retry == Some(identity.1),
))]
pub(super) fn whole_identity<D, R>(database: Option<D>, retry: Option<R>) -> Option<(D, R)> {
    match (database, retry) {
        (Some(database), Some(retry)) => Some((database, retry)),
        _ => None,
    }
}

/// An exact cut stands on its digest, its seal and its frame together.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> digest is Some && sealed is Some && frame is Some,
        out matches Some(cut) ==> digest == Some(cut.0) && sealed == Some(cut.1) && frame == Some(cut.2),
))]
pub(super) fn exact_cut<D, S, F>(digest: Option<D>, sealed: Option<S>, frame: Option<F>) -> Option<(D, S, F)> {
    match (digest, sealed, frame) {
        (Some(digest), Some(sealed), Some(frame)) => Some((digest, sealed, frame)),
        _ => None,
    }
}
