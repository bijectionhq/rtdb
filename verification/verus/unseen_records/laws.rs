// What `undecided_through_head` relies on.
use crate::unseen::*;
use vstd::prelude::*;

verus! {

/// A record above the last decision and the root, through the head, is looked at before a cut is named.
pub(crate) fn a_later_record_is_looked_at(rooted: Option<u64>, decided: u64, head: u64, version: u64) -> (named_unseen: bool)
    requires
        decided < version <= head,
        rooted is Some ==> rooted->0 < version,
    ensures !named_unseen,
{
    proof { assert(!is_answered(rooted, decided, version)); }
    match unseen(rooted, decided, head) {
        Unseen::Above => false,
        Unseen::Nothing => true,
        Unseen::From { first } => version < first,
    }
}

}
