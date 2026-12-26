//! A vacant slot, an expired weak reference and a live shared probe.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Slot<T> {
    Vacant,
    Expired,
    Live(T),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn observed<T>(upgrade: Option<T>) -> Slot<T> {
    match upgrade { Some(probe) => Slot::Live(probe), None => Slot::Expired }
}

pub(super) open spec fn found<T>(entry: Option<Option<T>>) -> Slot<T> {
    match entry { Some(upgrade) => observed(upgrade), None => Slot::Vacant }
}

pub(super) open spec fn shared<T>(slot: Slot<T>) -> Option<T> {
    match slot {
        Slot::Live(probe) => Some(probe),
        Slot::Vacant | Slot::Expired => None,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 0,
))]
#[inline]
pub(super) fn initial_capacity() -> usize {
    0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Slot::<T>::Vacant,
))]
#[inline]
pub(super) fn vacant<T>() -> Slot<T> {
    Slot::Vacant
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Slot::<T>::Expired,
))]
#[inline]
pub(super) fn expired<T>() -> Slot<T> {
    Slot::Expired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Slot::Live(probe),
))]
#[inline]
pub(super) fn live<T>(probe: T) -> Slot<T> {
    Slot::Live(probe)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == observed(upgrade),
))]
#[inline]
pub(super) fn upgraded<T>(upgrade: Option<T>) -> Slot<T> {
    match upgrade {
        Some(probe) => live(probe),
        None => expired(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == found(entry),
))]
#[inline]
pub(super) fn lookup<T>(entry: Option<Option<T>>) -> Slot<T> {
    match entry {
        Some(upgrade) => upgraded(upgrade),
        None => vacant(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == shared(slot),
))]
#[inline]
pub(super) fn reuse<T>(slot: Slot<T>) -> Option<T> {
    match slot {
        Slot::Vacant | Slot::Expired => None,
        Slot::Live(probe) => Some(probe),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (shared(slot) is Some),
))]
#[inline]
pub(super) fn retained<T>(slot: Slot<T>) -> bool {
    match slot {
        Slot::Live(_) => true,
        Slot::Vacant | Slot::Expired => false,
    }
}
