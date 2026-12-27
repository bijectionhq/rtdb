//! What a keyring's slot says to its callers.

use crate::{key_state::KeyState, ring_step::{bind, copies, created}, swap_answer::HomeRefusal};
use vstd::prelude::*;

verus! {

/// A keyring that stands is never told as a destroyed one, whoever wrote it.
fn a_standing_keyring_is_not_punctured(won: bool)
{
    let found = created(KeyState::Live, won);
    assert(!(found is Punctured));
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
