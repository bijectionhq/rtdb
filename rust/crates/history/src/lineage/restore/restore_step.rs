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

pub open spec fn kept_as<D>(recorded: bool, decoded: Option<D>) -> Option<Option<D>> {
    if !recorded {
        Some(None)
    } else {
        match decoded { Some(database) => Some(Some(database)), None => None }
    }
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

/// The control plane binds a kept fork by its name, so it has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes > 0,
))]
pub(super) fn names_fork(bytes: usize) -> bool {
    bytes > 0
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

/// The database that keeps what was undone. None in it says that nothing is kept, and no answer that the record is malformed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == kept_as(recorded, decoded),
))]
pub(super) fn kept_database<D>(recorded: bool, decoded: Option<D>) -> Option<Option<D>> {
    if !recorded {
        Some(None)
    } else {
        match decoded {
            Some(database) => Some(Some(database)),
            None => None,
        }
    }
}
