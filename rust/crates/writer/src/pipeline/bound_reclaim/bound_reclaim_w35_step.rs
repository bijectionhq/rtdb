//! Which key of a page of ended bounds the writer walks next.
//!
//! `verification/verus/w35_c05_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `at` is the first live key of the page, or the page has none.
pub open spec fn is_first_live<K>(keys: Seq<(K, bool)>, at: Option<usize>) -> bool {
    match at {
        Some(at) => at < keys.len() && keys[at as int].1 && forall|i: int| 0 <= i < at ==> !(#[trigger] keys[i]).1,
        None => forall|i: int| 0 <= i < keys.len() ==> !(#[trigger] keys[i]).1,
    }
}

}

/// The place of the first key that is live. The keys before it are tombstones, so no work is passed over.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures is_first_live(keys@, out)))]
pub(super) fn first_live<K>(keys: &[(K, bool)]) -> Option<usize> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= keys@.len(),
            forall|i: int| 0 <= i < at ==> !(#[trigger] keys@[i]).1,
        decreases keys@.len() - at,
    ))]
    while at < keys.len() {
        if keys[at].1 {
            return Some(at);
        }
        at += 1;
    }
    None
}
