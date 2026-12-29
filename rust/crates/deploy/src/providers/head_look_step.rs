//! The bucket and region of a one-key read stay paired through AWS binding.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub struct Target<'a> {
    pub bucket: &'a str,
    pub region: &'a str,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn destination<'a>(bucket: &'a str, region: &'a str) -> Target<'a> {
    Target { bucket: bucket, region }
}

pub open spec fn advanced<'a, T, E>(result: Result<T, E>, target: Target<'a>) -> Result<(T, Target<'a>), E> {
    match result { Ok(value) => Ok((value, target)), Err(error) => Err(error) }
}

pub open spec fn client_for<'a, T, E>(result: Result<T, E>, target: Target<'a>) -> Result<(T, &'a str), E> {
    match result { Ok(scope) => Ok((scope, target.bucket)), Err(error) => Err(error) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == destination(bucket, region),
))]
pub(crate) fn target<'a>(bucket: &'a str, region: &'a str) -> Target<'a> {
    Target { bucket, region }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (destination(bucket, region), asked, version, position),
))]
pub(crate) fn head_request<'a, A>(bucket: &'a str, region: &'a str, asked: A, version: Option<u64>, position: Option<u64>) -> (Target<'a>, A, Option<u64>, Option<u64>) {
    (target(bucket, region), asked, version, position)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (destination(bucket, region), asked),
))]
pub(crate) fn birth_request<'a, A>(bucket: &'a str, region: &'a str, asked: A) -> (Target<'a>, A) {
    (target(bucket, region), asked)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes > 0,
))]
pub(crate) fn has_value(bytes: usize) -> bool {
    bytes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match value { Some(s) => if s.1 > 0 { Some(s.0) } else { None }, None => None },
))]
pub(crate) fn setting(value: Option<(&str, usize)>) -> Option<&str> {
    match value {
        Some(s) => if has_value(s.1) { Some(s.0) } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == advanced(settings, dest),
))]
pub(crate) fn decoded<'a, T, E>(settings: Result<T, E>, dest: Target<'a>) -> Result<(T, Target<'a>), E> {
    match settings {
        Ok(value) => Ok((value, dest)),
        Err(error) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == advanced(binding, dest),
))]
pub(crate) fn bound<'a, T, E>(binding: Result<T, E>, dest: Target<'a>) -> Result<(T, Target<'a>), E> {
    match binding {
        Ok(value) => Ok((value, dest)),
        Err(error) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == client_for(scope, dest),
))]
pub(crate) fn scoped<'a, T, E>(scope: Result<T, E>, dest: Target<'a>) -> Result<(T, &'a str), E> {
    match scope {
        Ok(value) => Ok((value, dest.bucket)),
        Err(error) => Err(error),
    }
}

pub enum ReadError<E> {
    Missing,
    Failed(E),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match read {
        Ok(Some(pair)) => Ok(pair.0),
        Ok(None) => Err(ReadError::Missing),
        Err(error) => Err(ReadError::Failed(error)),
    },
))]
pub(crate) fn record_bytes<B, M, E>(read: Result<Option<(B, M)>, E>) -> Result<B, ReadError<E>> {
    match read {
        Ok(Some((bytes, _))) => Ok(bytes),
        Ok(None) => Err(ReadError::Missing),
        Err(error) => Err(ReadError::Failed(error)),
    }
}

pub enum State<S> {
    Live,
    Unborn,
    Dropped(u64),
    Sealed(u64),
    Lost(u64, S),
}

pub enum End<S> {
    Dropped,
    Decided,
    Lost(S),
}

pub enum Head<S> {
    Unborn,
    Settled { version: u64, position: u64, end: Option<End<S>> },
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match state {
        State::Unborn => Head::Unborn,
        State::Live => Head::Settled { version, position: 0, end: None },
        State::Dropped(p) => Head::Settled { version, position: p, end: Some(End::Dropped) },
        State::Sealed(p) => Head::Settled { version, position: p, end: Some(End::Decided) },
        State::Lost(p, s) => Head::Settled { version, position: p, end: Some(End::Lost(s)) },
    },
))]
pub(crate) fn head_place<S>(version: u64, state: State<S>) -> Head<S> {
    let (position, end) = match state {
        State::Live => (0, None),
        State::Unborn => return Head::Unborn,
        State::Dropped(p) => (p, Some(End::Dropped)),
        State::Sealed(p) => (p, Some(End::Decided)),
        State::Lost(p, successor) => (p, Some(End::Lost(successor))),
    };
    Head::Settled { version, position, end }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match order { None => Ok(None), Some(result) => result },
))]
pub(crate) fn shown_order<T, E>(order: Option<Result<Option<T>, E>>) -> Result<Option<T>, E> {
    match order {
        Some(shown) => shown,
        None => Ok(None),
    }
}

pub enum Birth<T> {
    NeverBorn,
    Signed(T),
    Unsigned,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match state {
        State::Unborn => Birth::NeverBorn,
        _ => match signed { Some(bytes) => Birth::Signed(bytes), None => Birth::Unsigned },
    },
))]
pub(crate) fn birth_evidence<S, T>(state: State<S>, signed: Option<T>) -> Birth<T> {
    match (state, signed) {
        (State::Unborn, _) => Birth::NeverBorn,
        (_, Some(bytes)) => Birth::Signed(bytes),
        (_, None) => Birth::Unsigned,
    }
}
