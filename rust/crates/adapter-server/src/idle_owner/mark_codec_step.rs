//! Complete Mark frames are checked before decoding and always yield one item or an error.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn copied(remaining: usize) -> Option<usize> {
    if remaining == 0 { None } else { Some(remaining) }
}

pub open spec fn answer<T, E>(decoded: Result<T, E>) -> Result<Option<T>, E> {
    match decoded {
        Ok(item) => Ok(Some(item)),
        Err(error) => Err(error),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (remaining == 0),
))]
pub(crate) fn empty_frame(remaining: usize) -> bool {
    remaining == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == copied(remaining),
))]
pub(crate) fn copy_length(remaining: usize) -> Option<usize> {
    if empty_frame(remaining) { None } else { Some(remaining) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match checked { Ok(()) => None, Err(fault) => Some(fault) },
))]
pub(crate) fn field_fault<E>(checked: Result<(), E>) -> Option<E> {
    match checked {
        Ok(()) => None,
        Err(fault) => Some(fault),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match checked { Ok(()) => Ok(bytes), Err(fault) => Err(fault) },
))]
pub(crate) fn checked_frame<B, E>(bytes: B, checked: Result<(), E>) -> Result<B, E> {
    match field_fault(checked) {
        Some(fault) => Err(fault),
        None => Ok(bytes),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(message),
))]
pub(crate) fn item<T>(message: T) -> Option<T> {
    Some(message)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Ok(Some(message)),
))]
pub(crate) fn delivered<T, E>(message: T) -> Result<Option<T>, E> {
    Ok(item(message))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Err(error),
))]
pub(crate) fn rejected<T, E>(error: E) -> Result<Option<T>, E> {
    Err(error)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == answer(decoded),
))]
pub(crate) fn finish<T, E>(decoded: Result<T, E>) -> Result<Option<T>, E> {
    match decoded {
        Ok(message) => delivered(message),
        Err(error) => rejected(error),
    }
}
