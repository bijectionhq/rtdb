//! Which queries a store may answer apart from the rest of their batch.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> families > 0 || membership,
))]
pub(super) fn independent_query(families: usize, membership: bool) -> bool {
    families == 0 && !membership
}
