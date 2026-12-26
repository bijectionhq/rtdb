//! Cache identity recovery, publication and membership defaults.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Lifetime<T> {
    Create,
    Replace,
    Reuse(T),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn recovery<T>(record: Option<Option<T>>) -> Lifetime<T> {
    match record {
        Some(Some(id)) => Lifetime::Reuse(id),
        Some(None) => Lifetime::Replace,
        None => Lifetime::Create,
    }
}

pub open spec fn publication<T, E>(id: T, named: Result<(), E>) -> Result<T, E> {
    match named { Err(error) => Err(error), Ok(()) => Ok(id) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if missing { Ok(()) } else { Err(error) },
))]
pub(crate) fn read_failure<E>(missing: bool, error: E) -> Result<(), E> {
    if missing { Ok(()) } else { Err(error) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match parsed { Ok(id) => Some(id), Err(_) => None },
))]
pub(crate) fn decoded<T, E>(parsed: Result<T, E>) -> Option<T> {
    match parsed { Ok(id) => Some(id), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match checked { Some(Ok(id)) => Some(id), Some(Err(_)) => None, None => None },
))]
pub(crate) fn record_id<T, E>(checked: Option<Result<T, E>>) -> Option<T> {
    match checked { Some(result) => decoded(result), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == recovery(record),
))]
pub(crate) fn lifetime<T>(record: Option<Option<T>>) -> Lifetime<T> {
    match record {
        None => Lifetime::Create,
        Some(None) => Lifetime::Replace,
        Some(Some(id)) => Lifetime::Reuse(id),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == publication(id, named),
))]
pub(crate) fn published<T, E>(id: T, named: Result<(), E>) -> Result<T, E> {
    match named { Ok(()) => Ok(id), Err(error) => Err(error) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> member == Some(true),
))]
pub(crate) fn admitted(member: Option<bool>) -> bool {
    match member { Some(live) => live, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match view { Some(route) => route, None => None },
))]
pub(crate) fn routed<T>(view: Option<Option<T>>) -> Option<T> {
    match view { Some(route) => route, None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == match view { Some(peers) => peers@, None => Seq::empty() },
))]
pub(crate) fn roster<T>(view: Option<Vec<T>>) -> Vec<T> {
    match view { Some(peers) => peers, None => Vec::new() }
}
