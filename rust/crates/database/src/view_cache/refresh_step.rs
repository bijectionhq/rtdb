//! Count listeners apart from the monitor and distinguish a lost round from a delivered answer.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Role<R> {
    Lead,
    Join(u64, R),
}

pub(crate) enum Progress<T> {
    Check,
    Return(T),
    Rejoin,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn listeners(receivers: usize) -> int {
    if receivers == 0 { 0 } else { receivers - 1 }
}

pub(crate) open spec fn observed<T>(value: Option<T>) -> Progress<T> {
    match value {
        Some(answer) => Progress::Return(answer),
        None => Progress::Check,
    }
}

pub(crate) open spec fn wake<T>(closed: bool, value: Option<T>) -> Progress<T> {
    if closed { Progress::Rejoin } else { observed(value) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == listeners(receivers),
))]
pub(crate) fn joiners(receivers: usize) -> usize {
    if receivers == 0 { 0 } else { receivers - 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (receivers > 1),
))]
pub(crate) fn heard(receivers: usize) -> bool {
    joiners(receivers) > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match joined { None => Role::Lead, Some((id, rx)) => Role::Join(id, rx) },
))]
pub(crate) fn role<R>(joined: Option<(u64, R)>) -> Role<R> {
    match joined {
        None => Role::Lead,
        Some((id, rx)) => Role::Join(id, rx),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Progress::Return(value),
))]
pub(crate) fn answer<T>(value: T) -> Progress<T> {
    Progress::Return(value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == observed(value),
))]
pub(crate) fn observe<T>(value: Option<T>) -> Progress<T> {
    match value {
        Some(result) => answer(result),
        None => Progress::Check,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (changed is Err),
))]
pub(crate) fn disconnected<E>(changed: Result<(), E>) -> bool {
    match changed {
        Ok(()) => false,
        Err(_) => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Progress::<T>::Rejoin,
))]
pub(crate) fn lost<T>() -> Progress<T> {
    Progress::Rejoin
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == wake(closed, value),
))]
pub(crate) fn after_change<T>(closed: bool, value: Option<T>) -> Progress<T> {
    if closed { lost() } else { observe(value) }
}
