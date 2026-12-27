//! Composition laws for the calls of a hosted database, the classes of a storage request and the debt of derived copies.

use crate::{
    custody_w37_step::{self as custody, Debt},
    lifecycle_w37_step::{self as lifecycle, Shape}, storage_step as storage,
};
use vstd::prelude::*;

verus! {

/// No cause, stated or not, settles a request that may have applied.
proof fn no_cause_settles_an_open_effect<C>(unknown: C, fact: Option<C>, kind: C)
    ensures storage::settled(true, unknown, storage::stated(fact, kind)) == unknown,
{
}

/// The live head has the turn after a cleanup that is still owed, and never twice in a row.
proof fn the_turns_alternate(owed: bool, live: bool)
    ensures
        lifecycle::cleaning(owed, live) ==> lifecycle::alternates(owed, lifecycle::cleaning(owed, live)),
        live ==> !lifecycle::alternates(owed, lifecycle::cleaning(owed, live)),
{
}

/// A prepared publication that staged nothing owes no cleanup, so its obligation holds no private object.
proof fn an_atomic_publication_holds_no_object(same_generation: bool, staged: usize, live_turn: bool, rejected: bool)
    requires
        lifecycle::accounted(custody::owed(Debt::Prepared { staged: false }, same_generation), staged, live_turn, rejected),
    ensures staged == 0, !live_turn, !rejected,
{
}

/// A visit leaves a time that the stored form of a retired obligation takes, and a deferral leaves none.
proof fn a_retired_obligation_keeps_its_visit(generation: u64, at: u64)
    ensures
        lifecycle::coherent(Shape::Retired, generation, 0, lifecycle::visited(true, false, at) is Some),
        !lifecycle::coherent(Shape::Retired, generation, 0, lifecycle::visited(true, true, at) is Some),
{
}

/// An obligation that was visited under a populated destination cannot be stored as one that was never published.
proof fn a_visited_obligation_is_not_bound(generation: u64, progress: usize, at: u64)
    ensures !lifecycle::coherent(Shape::Bound, generation, progress, lifecycle::visited(true, false, at) is Some),
{
}

}
