//! What a copy that is left says.

use crate::{end_runs::{Region, held, stands}, key_state::{KeyState, RegionalKey}};
use vstd::prelude::*;

verus! {

/// One read of a slot shows one state. So a copy in the recovery region keeps the generation from being told as destroyed.
proof fn a_copy_that_is_left_is_told<E>(end: Result<RegionalKey, E>)
    requires
        stands(end),
        held(Region::Recovery, KeyState::Live),
        forall|region: Region, a: KeyState, b: KeyState| #[trigger] held(region, a) && #[trigger] held(region, b) ==> a == b,
    ensures
        end != Ok::<RegionalKey, E>(RegionalKey::Destroyed),
{
}

}
