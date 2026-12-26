//! Head decisions for the key walk, including SQL unknown and byte equality.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn length_answer(left: usize, right: usize) -> Option<bool> {
    if left != right { Some(false) } else if left == 0 { Some(true) } else { None }
}

pub open spec fn known(answer: bool) -> Option<Option<bool>> {
    Some(Some(answer))
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at < 2,
    ensures out <==> at == 0,
))]
pub(crate) fn field_name(at: usize) -> bool {
    at == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> *answer != Ok(None),
))]
pub(crate) fn overrides<T, E>(answer: &Result<Option<T>, E>) -> bool {
    match answer {
        Ok(None) => false,
        Ok(Some(_)) | Err(_) => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> *answer is Some,
))]
pub(crate) fn decided<T>(answer: &Option<T>) -> bool {
    match answer { Some(_) => true, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> left == right,
))]
pub(crate) fn same_width(left: usize, right: usize) -> bool {
    left == right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == length_answer(left, right),
))]
pub(crate) fn by_length(left: usize, right: usize) -> Option<bool> {
    if !same_width(left, right) { Some(false) } else if left == 0 { Some(true) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == known(equal),
))]
pub(crate) fn byte_equality(equal: bool) -> Option<Option<bool>> {
    Some(Some(equal))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if both_pairs { None } else { known(false) },
))]
pub(crate) fn pair_equality(both_pairs: bool) -> Option<Option<bool>> {
    if both_pairs { None } else { byte_equality(false) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left && right),
))]
pub(crate) fn pair_heads(left: bool, right: bool) -> bool {
    left && right
}
