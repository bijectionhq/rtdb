//! Ordered walk answers and first-error selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn passed(good: nat, bad: nat) -> nat {
    good + bad
}

pub open spec fn verdict<T, E>(found: T, error: Option<E>) -> Result<T, E> {
    match error { None => Ok(found), Some(e) => Err(e) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == items@, out.1@.len() == 0, out.2@.len() == 0,
))]
pub(crate) fn begin<T, R, E>(items: Vec<T>) -> (Vec<T>, Vec<(T, R)>, Vec<(T, E)>) {
    (items, Vec::new(), Vec::new())
}

#[allow(clippy::indexing_slicing, reason = "The walk cursor is strictly inside the input.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at < items@.len(),
    ensures out == items@[at as int],
))]
pub(crate) fn item_at<T: Copy>(items: &Vec<T>, at: usize) -> T {
    items[at]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at < items@.len(),
    ensures out == match answer {
        Ok(value) => Ok((items@[at as int], value)),
        Err(error) => Err((items@[at as int], error)),
    },
))]
pub(crate) fn tag_answer<T: Copy, R, E>(items: &Vec<T>, at: usize, answer: Result<R, E>) -> Result<(T, R), (T, E)> {
    let item = item_at(items, at);
    match answer {
        Ok(value) => Ok((item, value)),
        Err(error) => Err((item, error)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == done@.push((item, found)),
))]
pub(crate) fn record_success<T, R>(done: Vec<(T, R)>, item: T, found: R) -> Vec<(T, R)> {
    let mut answers = done;
    answers.push((item, found));
    answers
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == done@, out.1@ == failed@,
        out.0@.len() + out.1@.len() == passed(done@.len(), failed@.len()),
))]
pub(crate) fn finish_walk<T, R, E>(done: Vec<(T, R)>, failed: Vec<(T, E)>) -> (Vec<(T, R)>, Vec<(T, E)>) {
    (done, failed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match first { None => None, Some(pair) => Some(pair.1) },
))]
pub(crate) fn first_error<K, E>(first: Option<(K, E)>) -> Option<E> {
    match first { Some((_, error)) => Some(error), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == verdict(found, error),
))]
pub(crate) fn resolve<T, E>(found: T, error: Option<E>) -> Result<T, E> {
    match error { Some(e) => Err(e), None => Ok(found) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match first { None => Ok(found), Some(pair) => Err(pair.1) },
))]
pub(crate) fn all_or_first<K, T, E>(found: T, first: Option<(K, E)>) -> Result<T, E> {
    resolve(found, first_error(first))
}
