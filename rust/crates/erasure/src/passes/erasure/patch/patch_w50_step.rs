#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn exact_length_spec(observed: u64, published: u64) -> bool {
    observed <= published && published <= observed
}

pub(super) open spec fn resolve_leaf_spec<K>(base: K, page: u32, overlay: Option<(K, u32)>) -> (K, u32) {
    match overlay { None => (base, page), Some(leaf) => leaf }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> exact_length_spec(observed, published)))]
pub(super) fn exact_length(observed: u64, published: u64) -> bool {
    observed == published
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == resolve_leaf_spec(base, page, overlay)))]
pub(super) fn resolve_leaf<K>(base: K, page: u32, overlay: Option<(K, u32)>) -> (K, u32) {
    match overlay { Some(target) => target, None => (base, page) }
}
