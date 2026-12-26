//! The feed key of a birth and the refusal of an unanswered read.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Lookup<T, D, E> {
    Birth(T),
    Identity(D),
    Refused(E),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refusal<D> {
    Denied(D),
    Ambiguous,
    Busy,
    Failed,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: control_words = RTDB.Cell.Settlement.useDatabaseId
pub(super) open spec fn use_database_id(read: Option<bool>) -> bool {
    match read {
        None => false,
        Some(present) => !present,
    }
}

// lean-link: control_words = RTDB.Cell.Settlement.busyRead
pub(super) open spec fn busy_read(denied: bool, unknown: bool, busy: bool) -> bool {
    !denied && !unknown && busy
}
}

/// Only a successful read of an absent birth selects the database id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Identity <==> use_database_id(match read { Ok(row) => Some(row is Some), Err(_) => None }),
    read matches Ok(Some(key)) ==> out == Lookup::<T, D, E>::Birth(key),
    read matches Ok(None) ==> out == Lookup::<T, D, E>::Identity(id),
    read matches Err(error) ==> out == Lookup::<T, D, E>::Refused(error),
))]
pub(super) fn lookup<T, D, E>(read: Result<Option<T>, E>, id: D) -> Lookup<T, D, E> {
    match read {
        Ok(Some(key)) => Lookup::Birth(key),
        Ok(None) => Lookup::Identity(id),
        Err(error) => Lookup::Refused(error),
    }
}

/// A typed storage denial keeps the object and operation of the read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Busy <==> busy_read(denial is Some, unknown, busy),
    out is Denied <==> denial is Some,
    denial matches Some(detail) ==> out == Refusal::<D>::Denied(detail),
    out is Ambiguous <==> denial is None && unknown,
    out is Failed <==> denial is None && !unknown && !busy,
))]
pub(super) fn refusal<D>(denial: Option<D>, unknown: bool, busy: bool) -> Refusal<D> {
    match denial {
        Some(detail) => Refusal::Denied(detail),
        None => if unknown { Refusal::Ambiguous } else if busy { Refusal::Busy } else { Refusal::Failed },
    }
}
