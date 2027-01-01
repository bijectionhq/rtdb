#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn warm_start_spec(head: u64, next: Option<u64>) -> (Option<u64>, u64) {
    match next { None => (Some(head), head), Some(at) => (None, at) }
}

pub(super) open spec fn missing_basis_spec(published: bool, forked: bool, floor: u64) -> bool {
    !(published || forked || floor == 1)
}

pub(super) open spec fn unwritten_birth_spec(rooted: bool, at: u64, floor: u64) -> bool {
    at == floor && !rooted
}

pub(super) closed spec fn keep_opening_spec(rooted: bool, before: bool, opening: bool) -> bool {
    before && opening && !rooted
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == warm_start_spec(head, next),
))]
pub(super) fn warm_start(head: u64, next: Option<u64>) -> (Option<u64>, u64) {
    match next { Some(at) => (None, at), None => (Some(head), head) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == missing_basis_spec(published, forked, floor),
))]
pub(super) fn missing_basis(published: bool, forked: bool, floor: u64) -> bool {
    !published && !forked && floor != 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == unwritten_birth_spec(rooted, at, floor),
))]
pub(super) fn unwritten_birth(rooted: bool, at: u64, floor: u64) -> bool {
    !rooted && at == floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == keep_opening_spec(rooted, before, opening),
))]
pub(super) fn keep_opening(rooted: bool, before: bool, opening: bool) -> bool {
    !rooted && before && opening
}
