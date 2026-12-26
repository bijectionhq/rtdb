//! Composition laws for the decisions used by the six production callers.

use crate::error_step::{self, WriteEnd};
use crate::mutation_plans_step;
use crate::node_assembly_step::{self, BuiltIn};
use vstd::prelude::*;

verus! {





/// The meridians of neighbouring zones are six degrees apart, so two zones never share one.
proof fn zones_have_their_own_meridians(one: int, other: int)
    ensures
        utm_step::meridian(one + 1) - utm_step::meridian(one) == 6,
        utm_step::meridian(one) == utm_step::meridian(other) ==> one == other,
{
}

/// No bits are those of zero and of a number above it, so the equator and the pole itself lie on no northern side.
proof fn zero_is_not_positive(bits: u64)
    ensures !(utm_step::zero(bits) && utm_step::positive(bits)),
{
}

/// The two polar grids mirror each other.
proof fn the_poles_mirror_each_other(north: bool)
    ensures utm_step::sense(north) == -utm_step::sense(!north),
{
}

/// A failure told as one after the change is always in doubt: it is no denial, or it is a request without an answer.
proof fn a_failure_after_the_change_is_in_doubt()
    ensures
        error_step::open_end(WriteEnd::Local { denied: false }),
        error_step::open_end(WriteEnd::Unanswered),
{
}

/// The halves of a failed upload may be judged in either order, and a refused half takes no doubt away.
proof fn doubt_ignores_the_order_of_the_halves(upload: bool, abort: bool)
    ensures
        error_step::open_end(WriteEnd::Aborted { upload, abort })
            == error_step::open_end(WriteEnd::Aborted { upload: abort, abort: upload }),
        error_step::open_end(WriteEnd::Aborted { upload, abort: false })
            == error_step::open_end(WriteEnd::Judged { may_have_applied: upload }),
{
}

/// No two plug-ins share a place, so none is registered twice.
proof fn plugins_have_their_own_places(one: BuiltIn, other: BuiltIn)
    ensures
        0 <= node_assembly_step::plugin_place(one) < 4,
        node_assembly_step::plugin_place(one) == node_assembly_step::plugin_place(other) ==> one == other,
{
}

/// No two plug-ins share a place among the functions.
proof fn scalars_have_their_own_places(one: BuiltIn, other: BuiltIn)
    requires node_assembly_step::scalars_place(one) is Some,
    ensures node_assembly_step::scalars_place(one) == node_assembly_step::scalars_place(other) ==> one == other,
{
}

/// A cache within its limit is within it after every new plan, when one makes way exactly where `makes_way` says so.
proof fn the_cache_keeps_its_limit(held: int, maximum: int, present: bool)
    requires 0 <= held <= maximum, 0 < maximum,
    ensures mutation_plans_step::held_after(held, present, held >= maximum && !present) <= maximum,
{
}

}
