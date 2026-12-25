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
        again ==> sealed_at <= expected <= read.version && read.version > prepared.1 && read.annex_only && read.same_pool,
{
    if !annex_moved(prepared.1, refused) || !prepares_again(refused.version, prepared.0, sealed_at, read) {
        return false;
    }
    same_seal(expected, sealed_at, read.version)
}

/// A database is told as swept only by a pass that saw no key in either region up to the end of the list.
pub(crate) fn a_swept_database_has_no_key_left(first: Pass, second: Pass) -> (done: bool)
    ensures
        done ==> (first.both_regions && !first.key_seen && !first.follows)
            || (second.both_regions && !second.key_seen && !second.follows),
{
    match swept(first) {
        Swept::Left => false,
        Swept::Done => true,
        Swept::Look => matches!(swept(second), Swept::Done),
    }
}

}
