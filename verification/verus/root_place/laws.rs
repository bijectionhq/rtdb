//! What a placed root says.

use crate::{contract::Law, root_place::*};
use vstd::prelude::*;

verus! {

/// A root that was placed is held by the register since before its object was written, and its floor is in force.
proof fn a_placed_root_was_named_first<W, T, S, E>(stored: S)
    requires <PlaceRun<W> as Law<Ask<W, T>, Told<T, S, E>, Result<Placed<W, S>, Refusal<E>>>>::meets((), Ok(Placed::Stored(stored))),
    ensures guarded(stored), floor_stands(),
{
}

}
