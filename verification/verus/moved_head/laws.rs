//! What stays true of a seal that is prepared again.

use crate::change_step::*;
use vstd::prelude::*;

verus! {

/// A seal that is prepared again over a moved head still goes over the head that its writer saw at `expected`: no other seal
/// came between, and the version only grew.
pub(crate) fn a_seal_prepared_again_follows_the_same_seal(
    expected: u64, prepared: (u64, u64), refused: Found, read: Found, sealed_at: u64,
) -> (again: bool)
    requires
        prepared.0 <= expected <= prepared.1,
    ensures
        again <==> (refused.version > prepared.1 && refused.same_pool && refused.annex_only
            && read.version >= refused.version && read.same_pool && read.annex_only && sealed_at == prepared.0),
        again ==> sealed_at <= expected <= read.version && read.version > prepared.1 && read.annex_only && read.same_pool,
{
    if !annex_moved(prepared.1, refused) || !prepares_again(refused.version, prepared.0, sealed_at, read) {
        return false;
    }
    seal_scope(read.same_pool, true) && predecessor_version(expected, sealed_at, read.version) == read.version
}

}
