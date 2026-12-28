//! Effects initiated by membership rounds.

use crate::rounds_step::effects;
use vstd::prelude::*;

verus! {

/// A turn starts no second effect.
proof fn a_turn_starts_one_effect_at_most<E>(starts: Option<E>)
    ensures
        effects(starts).len() <= 1,
        effects(starts).len() == 1 <==> starts is Some,
{
}

}
