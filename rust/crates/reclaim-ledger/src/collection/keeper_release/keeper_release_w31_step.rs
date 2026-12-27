//! What one pass over the installations of a departing pool does next.
//!
//! `verification/verus/w31_c02_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What follows one page of installations.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PageEnd {
    /// The traversal has a further page.
    NextPage,
    /// Something blocks the pool, and a proof of its retired prefix can release it.
    SeekPrefix,
    /// Something blocks the pool that no proof of this pass releases.
    Wait,
    /// A local pass stops here. It never releases a hold.
    LocalDone,
    /// Nothing is left, so the register fences delayed installations.
    Fence,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn end_of(more: bool, blocked: bool, needs_prefix: bool, local: bool) -> PageEnd {
    if more {
        PageEnd::NextPage
    } else if blocked {
        if needs_prefix { PageEnd::SeekPrefix } else { PageEnd::Wait }
    } else if local {
        PageEnd::LocalDone
    } else {
        PageEnd::Fence
    }
}

}

/// Whether a pass attempts an installation. `candidate` is what a local pass reads off it, and none in a public pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> candidate != Some(false)))]
pub(super) fn attempts(candidate: Option<bool>) -> bool {
    match candidate {
        Some(unresolved) => unresolved,
        None => true,
    }
}

/// Whether a traversal still needs the proof of the retired prefix, once it met an attempt that `walks`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (before || walks)))]
pub(super) fn needs_prefix(before: bool, walks: bool) -> bool {
    before || walks
}

/// Whether anything blocks a traversal, once a page of it was read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (before || page)))]
pub(super) fn stays_blocked(before: bool, page: bool) -> bool {
    if before { true } else { page }
}

/// What a pass does after a page of installations.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == end_of(more, blocked, needs_prefix, local)))]
pub(super) fn page_end(more: bool, blocked: bool, needs_prefix: bool, local: bool) -> PageEnd {
    if more {
        return PageEnd::NextPage;
    }
    if blocked {
        return if needs_prefix { PageEnd::SeekPrefix } else { PageEnd::Wait };
    }
    if local { PageEnd::LocalDone } else { PageEnd::Fence }
}
