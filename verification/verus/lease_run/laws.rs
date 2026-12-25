//! What the tombstone of a key says of its use.

use crate::{key_state::KeyState, lease_run::{Refusal, held, true_of}};
use vstd::prelude::*;

verus! {

/// One read shows one state. So a key whose slot held the tombstone is not served by that opening.
proof fn a_destroyed_key_is_not_served<E>(end: Result<(), Refusal<E>>)
    requires
        true_of(end),
        held(KeyState::Destroyed),
        forall|a: KeyState, b: KeyState| #[trigger] held(a) && #[trigger] held(b) ==> a == b,
    ensures
        !(end is Ok),
{
    if end is Ok { assert(held(KeyState::Live)); }
}

}
