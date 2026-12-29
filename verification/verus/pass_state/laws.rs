use crate::pass_state::PassState;
use vstd::prelude::*;

verus! {

/// Only an erase that the pass loaded and nothing blocked leaves the list of the owed ones when the pass ends with it.
fn only_a_loaded_erase_is_finished<T, W>(state: PassState<T, W>, position: u64) {
    let ghost read = state is Loaded;
    let ghost gone = state is Complete;
    let mut state = state;
    state.finish();
    let owed = state.outstanding(position);
    assert(owed is None <==> read || gone);
    assert(owed matches Some(owed) ==> owed.0 == position);
}

fn finishing_a_copy_preserves_the_blocker(slot: &PassState<u64, u64>, position: u64)
    requires (*slot) is Blocked,
{
    let mut attempt = *slot;
    attempt.finish();
    let after = attempt.outstanding(position);
    let before = (*slot).outstanding(position);
    assert(after == before && after is Some);
}

}
