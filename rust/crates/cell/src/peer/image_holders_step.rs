//! Recovery lookup budgets, shipment replies and the park refresh retry policy.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Shipment<C, E> {
    Shipped(C),
    Refused(E),
    Unexpected,
}

pub(crate) enum Refresh<E> {
    Done,
    Stop(E),
    Next(E),
    Unexpected,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn terminal(peer: bool, moved: bool) -> bool { peer && moved }

pub(crate) open spec fn after_error<E>(error: E, peer: bool, moved: bool) -> Refresh<E> {
    if terminal(peer, moved) { Refresh::Stop(error) } else { Refresh::Next(error) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match lookup { Some(found) => found, None => Ok(unknown) },
))]
pub(crate) fn holder_or_unknown<T, E>(lookup: Option<Result<T, E>>, unknown: T) -> Result<T, E> {
    match lookup {
        Some(found) => found,
        None => Ok(unknown),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match lookup {
        Some(found) => out == found,
        None => match out { Ok(peers) => peers@.len() == 0, Err(_) => false },
    },
))]
pub(crate) fn candidates<T, E>(lookup: Option<Result<Vec<T>, E>>) -> Result<Vec<T>, E> {
    match lookup {
        Some(answer) => answer,
        None => Ok(Vec::new()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match reply {
        Shipment::Shipped(cut) => Some(Ok(cut)),
        Shipment::Refused(error) => Some(Err(error)),
        Shipment::Unexpected => None,
    },
))]
pub(crate) fn shipment<C, E>(reply: Shipment<C, E>) -> Option<Result<C, E>> {
    match reply {
        Shipment::Shipped(cut) => Some(Ok(cut)),
        Shipment::Refused(error) => Some(Err(error)),
        Shipment::Unexpected => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == terminal(peer, moved),
))]
pub(crate) fn stop_refresh(peer: bool, moved: bool) -> bool {
    peer && moved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == after_error(error, peer, moved),
))]
pub(crate) fn failure<E>(error: E, peer: bool, moved: bool) -> Refresh<E> {
    if stop_refresh(peer, moved) { Refresh::Stop(error) } else { Refresh::Next(error) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if moved { Refresh::Stop(error) } else { Refresh::Next(error) },
))]
pub(crate) fn peer_refusal<E>(error: E, moved: bool) -> Refresh<E> {
    failure(error, true, moved)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Refresh::Next(error),
))]
pub(crate) fn transport_failure<E>(error: E) -> Refresh<E> {
    failure(error, false, false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if done { Refresh::<E>::Done } else { Refresh::<E>::Unexpected },
))]
pub(crate) fn acknowledgement<E>(done: bool) -> Refresh<E> {
    if done { Refresh::Done } else { Refresh::Unexpected }
}
