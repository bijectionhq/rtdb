//! What a keyring's slot says to its callers.

use crate::{key_state::KeyState, ring_step::{bind, copies, look}, swap_answer::HomeRefusal};
use vstd::prelude::*;

verus! {

/// The fence is live bytes, and never told as a destroyed keyring.
fn a_fence_is_no_tombstone()
{
    let found = look(KeyState::Live, true);
    assert(found is Fenced);
}

/// No refusal but the key home's own answer says that there is no keyring.
fn an_unread_keyring_is_not_absent(refusal: HomeRefusal)
    requires
        refusal is Unanswered || refusal is Busy || refusal is Other,
{
    let told = copies(refusal);
    assert(!(told is Absent));
}

/// A punctured ordinal takes no name that it did not have.
fn a_punctured_ordinal_takes_no_name(held: Option<bool>)
{
    let step = bind(held, true);
    assert(!(step is Name));
}

}
