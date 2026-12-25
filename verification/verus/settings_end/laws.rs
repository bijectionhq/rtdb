//! What SET did in a transaction is undone if the transaction does not commit, and a commit of unknown outcome does not count
//! as one.

use crate::end_step::{Ended, stand_after};
use vstd::prelude::*;

verus! {

/// SETTINGS-END-1. A commit first stands as undecided. If its writer then says that it committed, its settings stand, and if
/// nothing is ever heard, the ones of before it.
fn a_commit_keeps_its_settings_only_once_it_is_known<T: Copy>(before: T, now: T) -> (out: (T, T))
    ensures out == (before, now),
{
    let waiting = stand_after(before, now, Ended::Undecided);
    (waiting, stand_after(before, now, Ended::Decided { committed: true }))
}

}
