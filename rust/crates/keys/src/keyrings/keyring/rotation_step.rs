//! The prefix installed by a successor replacement before its first invalid patch.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::keyring_step;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: keyring_edit = RTDB.Erase.PageSuccessors.validPrefix
pub open spec fn accepted(total: usize, bad: Option<usize>) -> usize {
    match bad { Some(i) => if i < total { i } else { total }, None => total }
}

// lean-link: keyring_edit = RTDB.Erase.PageSuccessors.storedPrefix
pub open spec fn installed(count: usize) -> Option<usize> {
    if count == 0 { None } else { Some(count) }
}

// lean-link: keyring_edit = RTDB.Erase.PageSuccessors.replacement
pub open spec fn replacement_spec(total: usize, bad: Option<usize>) -> (Option<usize>, bool) {
    let count = accepted(total, bad);
    (installed(count), count == total)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (failure == Some(true)),
))]
// lean-link: keyring_edit = RTDB.Erase.PageSuccessors.coverPunctured
pub(super) fn punctured(failure: Option<bool>) -> bool {
    match failure { Some(gone) => gone, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (total != 0),
))]
pub(super) fn needs_leaf(total: usize) -> bool {
    total > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if 1 <= bytes <= u16::MAX { None } else { Some(index) },
))]
pub(super) fn rejected_patch(index: usize, bytes: usize) -> Option<usize> {
    if keyring_step::names_object(bytes) { None } else { Some(index) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepted(total, bad), out <= total,
))]
pub(super) fn prefix_length(total: usize, bad: Option<usize>) -> usize {
    match bad {
        Some(i) => if i < total { i } else { total },
        None => total,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == installed(count),
))]
pub(super) fn stored_count(count: usize) -> Option<usize> {
    if count > 0 { Some(count) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (count == total),
))]
pub(super) fn complete(count: usize, total: usize) -> bool {
    count == total
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == replacement_spec(total, bad),
        out.0 == installed(accepted(total, bad)),
        out.1 == (accepted(total, bad) == total),
))]
pub(super) fn replacement(total: usize, bad: Option<usize>) -> (Option<usize>, bool) {
    let count = prefix_length(total, bad);
    (stored_count(count), complete(count, total))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (1 <= bytes <= u16::MAX),
))]
pub(super) fn admit_one(bytes: usize) -> bool {
    rejected_patch(0, bytes).is_none()
}
