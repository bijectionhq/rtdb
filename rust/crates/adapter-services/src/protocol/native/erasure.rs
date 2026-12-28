//! A mixed submit needs Erase even though it cannot wake an erase-only writer.
#![allow(unexpected_cfgs)]

use rtdb_typed_model::submit::Mutation;
#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures out <==> exists|i: int| 0 <= i < ops@.len() && (#[trigger] ops@[i]) is Erase,
))]
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the index.")]
pub(super) fn any_erase(ops: &[Mutation]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        invariant
            at <= ops@.len(),
            forall|i: int| 0 <= i < at ==> !((#[trigger] ops@[i]) is Erase),
        decreases ops@.len() - at,
    ))]
    while at < ops.len() {
        if matches!(ops[at], Mutation::Erase(_)) {
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! { assert(ops@[at as int] is Erase); }
            return true;
        }
        at += 1;
    }
    false
}
