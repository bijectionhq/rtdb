//! Receipt disclosure and retry projection after the selected read completes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Row<T> {
    Body(T),
    Redacted(u64),
    Expired(i64),
}

pub(crate) enum Comparison<T> {
    Replay(T),
    Conflict,
}

pub(crate) enum Selection<T, K> {
    Found(T),
    NeedReads(K),
}

pub(crate) enum Denial {
    Unverifiable(u64),
    Expired(i64),
}

pub(crate) enum Publication {
    Release,
    Conflict,
    Expired,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn consumes(intent: bool, refused: bool) -> bool {
    intent && !refused
}

pub(crate) open spec fn blocking(expired: bool) -> Publication {
    if expired { Publication::Expired } else { Publication::Conflict }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        row matches Row::Body(body) ==> out == Ok(body),
        row matches Row::Redacted(at) ==> out == Err(Denial::Unverifiable(at)),
        row matches Row::Expired(time) ==> out == Err(Denial::Expired(time)),
))]
pub(crate) fn disclose<T>(row: Row<T>) -> Result<T, Denial> {
    match row {
        Row::Body(body) => Ok(body),
        Row::Redacted(at) => Err(Denial::Unverifiable(at)),
        Row::Expired(time) => Err(Denial::Expired(time)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        selected matches Err(e) ==> out == Err(e),
        selected matches Ok(row) ==> out == Ok(row is Some),
))]
pub(crate) fn occupied<T, E>(selected: Result<Option<T>, E>) -> Result<bool, E> {
    match selected {
        Ok(row) => Ok(row.is_some()),
        Err(error) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (consumes(intent, refused)),
))]
pub(crate) fn consumed(intent: bool, refused: bool) -> bool {
    intent && !refused
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        row is None ==> out == Ok(None),
        row matches Some(Ok(body)) ==> out == Ok(Some(body)),
        row matches Some(Err(e)) ==> out == Err(e),
))]
pub(crate) fn selected_body<T, E>(row: Option<Result<T, E>>) -> Result<Option<T>, E> {
    match row {
        Some(Ok(body)) => Ok(Some(body)),
        Some(Err(error)) => Err(error),
        None => Ok(None),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires body matches Some(value) ==> call_requires(replay, (value,)),
    ensures
        body is None ==> out is None,
        body matches Some(value) ==> out is Some && call_ensures(replay, (value,), out->Some_0),
))]
pub(crate) fn original_replay<T, R, F: FnOnce(T) -> R>(body: Option<T>, replay: F) -> Option<R> {
    match body {
        Some(value) => Some(replay(value)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if consumed { Some(body) } else { None },
))]
pub(crate) fn consumed_body<T>(body: T, consumed: bool) -> Option<T> {
    if consumed { Some(body) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        expiry is None ==> out is Release,
        expiry matches Some(expired) ==> out == blocking(expired),
))]
pub(crate) fn abandon(expiry: Option<bool>) -> Publication {
    match expiry {
        None => Publication::Release,
        Some(true) => Publication::Expired,
        Some(false) => Publication::Conflict,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        verdict matches Comparison::Replay(receipt) ==> out == Ok(receipt),
        verdict is Conflict ==> out is Err,
))]
pub(crate) fn write_replay<T>(verdict: Comparison<T>) -> Result<T, ()> {
    match verdict {
        Comparison::Replay(receipt) => Ok(receipt),
        Comparison::Conflict => Err(()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        verdict is None ==> out == Ok(None),
        verdict matches Some(Comparison::Replay(receipt)) ==> out == Ok(Some(receipt)),
        verdict matches Some(Comparison::Conflict) ==> out is Err,
))]
pub(crate) fn completed_write<T>(verdict: Option<Comparison<T>>) -> Result<Option<T>, ()> {
    match verdict {
        Some(result) => match write_replay(result) {
            Ok(receipt) => Ok(Some(receipt)),
            Err(()) => Err(()),
        },
        None => Ok(None),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        lookup matches Selection::NeedReads(keys) ==> out == Ok(Selection::NeedReads(keys)),
        lookup matches Selection::Found(None) ==> out == Ok(Selection::Found(None)),
        lookup matches Selection::Found(Some(Comparison::Replay(receipt))) ==> out == Ok(Selection::Found(Some(receipt))),
        lookup matches Selection::Found(Some(Comparison::Conflict)) ==> out is Err,
))]
pub(crate) fn write_lookup<T, K>(lookup: Selection<Option<Comparison<T>>, K>) -> Result<Selection<Option<T>, K>, ()> {
    match lookup {
        Selection::NeedReads(keys) => Ok(Selection::NeedReads(keys)),
        Selection::Found(verdict) => match completed_write(verdict) {
            Ok(answer) => Ok(Selection::Found(answer)),
            Err(()) => Err(()),
        },
    }
}
