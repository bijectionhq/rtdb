//! Cross-join failure visibility, page delivery and left-major expansion.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Failure {
    ReadMore,
    Empty,
    Propagate,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Expansion {
    Each(usize),
    Page(usize),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn witnessed(opposite: Option<bool>) -> bool { opposite == Some(true) }

pub(crate) open spec fn left_major(stride: usize) -> (Expansion, Expansion) {
    (Expansion::Each(stride), Expansion::Page(stride))
}
}

/// A failed left input still needs a witness from the unread right stream.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Propagate <==> witnessed(right),
        out is Empty <==> right is None,
        out is ReadMore <==> right == Some(false),
))]
pub(crate) fn left_failure(right: Option<bool>) -> Failure {
    match right {
        Some(true) => Failure::Propagate,
        Some(false) => Failure::ReadMore,
        None => Failure::Empty,
    }
}

/// All left pages have already been buffered when the right input fails.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if any_left { Err(error) } else { Ok(()) },
))]
pub(crate) fn right_failure<E>(any_left: bool, error: E) -> Result<(), E> {
    if any_left { Err(error) } else { Ok(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (left, right) {
        (Some((l, next)), Some(r)) => Some((l, r, next)),
        _ => None,
    },
))]
pub(crate) fn pair<L, R>(left: Option<(L, usize)>, right: Option<R>) -> Option<(L, R, usize)> {
    match (left, right) {
        (Some((l, next)), Some(r)) => Some((l, r, next)),
        _ => None,
    }
}

/// Only a successful expansion hands the caller the successor page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match result {
        Ok(page) => Ok((page, next)),
        Err(error) => Err(error),
    },
))]
pub(crate) fn delivered<T, E>(result: Result<T, E>, next: usize) -> Result<(T, usize), E> {
    match result {
        Ok(page) => Ok((page, next)),
        Err(error) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Expansion::Each(stride),
))]
pub(crate) fn left_expansion(stride: usize) -> Expansion {
    Expansion::Each(stride)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Expansion::Page(stride),
))]
pub(crate) fn right_expansion(stride: usize) -> Expansion {
    Expansion::Page(stride)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == left_major(stride),
))]
pub(crate) fn expansions(stride: usize) -> (Expansion, Expansion) {
    (left_expansion(stride), right_expansion(stride))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if populated { Some(left_major(stride)) } else { None },
))]
pub(crate) fn product_layout(populated: bool, stride: usize) -> Option<(Expansion, Expansion)> {
    if populated { Some(expansions(stride)) } else { None }
}
