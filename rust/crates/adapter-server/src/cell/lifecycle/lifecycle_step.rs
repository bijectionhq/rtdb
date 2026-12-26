//! What a request for an installation names, and which limit a refusal names.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a drop names the writer that has to stop. No writer has epoch zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> epoch == 0))]
pub(super) fn names_writer(epoch: u64) -> bool {
    epoch != 0
}

/// Whether two ids are the same, byte for byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> left@ == right@))]
pub(super) fn same_id(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= left@.len(),
            left@.len() == right@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] left@[i] == right@[i],
        decreases left@.len() - next,
    ))]
    while next < left.len() {
        if left[next] != right[next] {
            return false;
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

/// Whether a create made the database that was asked for. A request that names none takes any.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    asked is None ==> out,
    asked is Some ==> (out <==> asked->Some_0@ == created@),
))]
pub(super) fn made_as_asked(asked: Option<&[u8]>, created: &[u8]) -> bool {
    match asked { Some(asked) => same_id(asked, created), None => true }
}

/// Whether the number of a kind of limit names one. Zero is the kind that its sender left out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> kind == 0))]
pub(super) fn names_limit(kind: i32) -> bool {
    kind != 0
}
