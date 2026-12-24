//! What an unanswered read of an acknowledged frame may lead to.

use crate::frame_step::*;
use vstd::prelude::*;

verus! {

/// A position under a trim never comes back, so nobody waits for it. A frame that is only late is asked for again.
pub fn a_trimmed_frame_is_not_waited_for(ended: bool, base: u64, at: u64) -> (waits: bool)
    ensures
        at < base ==> !waits,
        !ended && base <= at ==> waits,
{
    asks_again(ended, Withheld::Trimmed(base), at)
}

}
