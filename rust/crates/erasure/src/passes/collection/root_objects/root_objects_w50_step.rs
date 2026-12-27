#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn is_fenced_spec(is_open: bool, recorded: u64, root: u64) -> bool {
    !(is_open || recorded > root)
}

pub(super) open spec fn replaces_birth_spec(has_edge: bool, inherited: bool) -> bool {
    if has_edge { false } else { inherited }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> is_fenced_spec(is_open, recorded, root)))]
pub(super) fn is_fenced(is_open: bool, recorded: u64, root: u64) -> bool {
    !is_open && recorded <= root
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> replaces_birth_spec(has_edge, inherited)))]
pub(super) fn replaces_birth(has_edge: bool, inherited: bool) -> bool {
    !has_edge && inherited
}
