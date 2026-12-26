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
