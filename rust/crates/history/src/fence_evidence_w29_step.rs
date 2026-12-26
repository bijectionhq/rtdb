//! What a fork's resolution and its discard have to match before they say anything about publication.
//!
//! `verification/verus/w29_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a fork names a child and a parent, and they are two databases.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !same && !no_parent && !no_child))]
pub(crate) fn names_fork(same: bool, no_parent: bool, no_child: bool) -> bool {
    !same && !no_parent && !no_child
}

/// Whether a resolution answers the target that was asked about. One for any other target says nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> exact,
    out ==> fork,
    exact && fork ==> out,
))]
pub(crate) fn resolves(exact: bool, fork: bool) -> bool {
    exact && fork
}

/// Whether a discard order names its home and its fork, and the supplied digests are its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !no_cell && !no_pool && fork && own_digests))]
pub(crate) fn order_stands(no_cell: bool, no_pool: bool, fork: bool, own_digests: bool) -> bool {
    !no_cell && !no_pool && fork && own_digests
}

/// Whether a claim of the local directory is the one that the order discards. `own_feed` is `None` for a claim that names no feed,
/// and that one is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> own_key && own_source && own_feed == Some(true)))]
pub(crate) fn claim_answers(own_key: bool, own_source: bool, own_feed: Option<bool>) -> bool {
    match own_feed {
        Some(own_feed) => own_key && own_source && own_feed,
        None => false,
    }
}
