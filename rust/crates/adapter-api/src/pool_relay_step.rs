//! Compile-time separation of the owner feed and the probe of a family member.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[allow(clippy::indexing_slicing, reason = "The loop stays inside both equal lengths.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left@ == right@),
))]
pub(crate) const fn same_path(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= left@.len(),
            left@.len() == right@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] left@[j] == right@[j],
        decreases left@.len() - i,
    ))]
    while i < left.len() {
        if left[i] != right[i] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(left@[i as int] != right@[i as int]); }
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}
