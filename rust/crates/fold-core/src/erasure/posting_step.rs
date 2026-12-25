//! Whether a whole erase of a unit posting hides it from the database that reads.
//!
//! A posting stands for every version of its row that carries the unit. The entry of an erase names versions one by one and
//! takes the posting whole. For a member that resolves the erase the two are not the same: it can hold a version that the
//! entry does not name, because it wrote the row again or because a restore in place took the version back in the issuer
//! alone. It finds that version through the posting only.
//!
//! Verus area `resolved_posting`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the reader sees of an erased posting.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Posting {
    /// Nothing, up to the version of the erase.
    Hidden,
    /// All of it. The exact names of the entries leave out what they ended.
    Found,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The erase was decided in the reader's own history. `shared` is the last version that this history takes from the issuer's.
pub(super) open spec fn decided_here(shared: Option<u64>, erased_at: u64) -> bool {
    shared matches Some(through) && erased_at <= through
}

}

/// What the reader sees of a posting that an erase at `erased_at` took. `resolving` says that it reads to resolve an erase of
/// its family.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        resolving && out is Hidden ==> decided_here(shared, erased_at),
        !resolving || decided_here(shared, erased_at) ==> out is Hidden,
))]
pub(super) const fn under_erase(resolving: bool, shared: Option<u64>, erased_at: u64) -> Posting {
    let here = match shared {
        Some(through) => erased_at <= through,
        None => false,
    };
    if resolving && !here { Posting::Found } else { Posting::Hidden }
}
