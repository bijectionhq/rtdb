//! What a later act may do to a restore that it did not start.

use crate::end_step::*;
use vstd::prelude::*;

verus! {

/// Whether a later act may take the mark of this restore away with no answer of its segment. It may only if no segment was
/// ever named, so no record is lost.
pub(crate) fn a_restore_with_a_writer_is_asked(unstarted: bool, working: Working) -> (silently: bool)
    ensures
        silently ==> unstarted,
        !unstarted && working == (Working::Open { decided: false }) ==> !silently,
{
    matches!(standing(unstarted, working), Standing::Withdraw)
}

/// A decision about a head that nobody restores is never carried over to a head that the caller did not read.
pub(crate) fn a_decision_stays_with_its_head(kind: Option<bool>, restoring: bool, moved: bool) -> (parked: bool)
    ensures
        parked && moved && !restoring ==> kind is None,
{
    match parks(kind, restoring) {
        Park::Refused => false,
        Park::Exact => !moved,
        Park::Follows => true,
    }
}

}
