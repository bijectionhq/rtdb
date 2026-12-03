use crate::catalog_cut::matches_snapshot_root;
use vstd::prelude::*;

verus! {

pub fn certified_root_binds_loaded_digest(
    chosen: [u8; 32], loaded: Option<[u8; 32]>,
) -> (admitted: bool)
    ensures admitted <==> match loaded {
        Some(observed) => observed@ == chosen@,
        None => false,
    },
{
    matches_snapshot_root(loaded, Some(chosen))
}

}
