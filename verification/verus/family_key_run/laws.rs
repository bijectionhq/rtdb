//! What a destroyed key says to a caller.

use crate::{family_key_run::{Refusal, both, true_of}, key_state::KeyState};
use vstd::prelude::*;

verus! {

/// One name has one state after its tombstone. So where the tombstone stands, no key is told as standing.
proof fn a_destroyed_key_does_not_stand<E>(brought: bool, end: Result<(), Refusal<E>>)
    requires
        true_of(brought, end),
        both(KeyState::Destroyed),
        both(KeyState::Destroyed) ==> !both(KeyState::Live),
    ensures
        !(end is Ok),
{
}

}
