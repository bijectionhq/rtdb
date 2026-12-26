//! Composition laws for the decisions used by the production callers.

use crate::{
    collection_step::{self, MemberAsks},
    places::Classification,
    scalar_order::scale_positive,
    stepping::{Stepping, SteppingSource},
    whole_float,
};
use vstd::prelude::*;

verus! {

/// Once a member settles the answer, no boundary is traced, however many members before it were uncertain.
proof fn a_settled_union_is_not_traced(one: Classification, uncertain: int)
    requires collection_step::asking(one) is Settles,
    ensures !collection_step::traces(one, uncertain),
{
}

/// A union with one uncertain member keeps the answer of its members.
proof fn one_uncertain_member_is_not_traced(found: Classification)
    ensures !collection_step::traces(found, 1),
{
}

/// No two classifications ask the same of the collection.
proof fn each_classification_asks_its_own(one: Classification, other: Classification)
    requires collection_step::asking(one) == collection_step::asking(other),
    ensures one == other,
{
}

/// The driver hears the sources of a state in one order.
proof fn no_two_sources_share_a_place(state: Stepping, one: SteppingSource, other: SteppingSource)
    requires state.place(one) is Some, state.place(one) == state.place(other),
    ensures one == other,
{
}

/// A close hears nothing but the end of its time.
proof fn a_close_hears_only_its_deadline(state: Stepping, source: SteppingSource)
    requires state.closes(),
    ensures state.place(source) is Some <==> source is Deadline,
{
}

/// The exporter can be closed exactly while it rests, so no act of a step is cut off by a close.
proof fn a_close_is_heard_at_rest(state: Stepping)
    ensures state.place(SteppingSource::Close) is Some <==> state.stance() is Resting,
{
}

/// An exporter that has ended hears nothing.
proof fn an_ended_exporter_hears_nothing(state: Stepping, source: SteppingSource)
    requires state.stance() is Ended,
    ensures state.place(source) is None,
{
}

proof fn no_less(a: int, b: int, unit: int)
    requires a <= b, unit >= 0,
    ensures a * unit <= b * unit,
{
    assert(a * unit <= b * unit) by (nonlinear_arith) requires a <= b, unit >= 0;
}

/// A float has one integer without its fraction.
proof fn a_float_is_cut_to_one_integer(scaled: int, a: int, b: int)
    requires whole_float::truncates(scaled, a), whole_float::truncates(scaled, b),
    ensures a == b,
{
    scale_positive(1074);
    let unit = whole_float::one();
    if a < b {
        no_less(a + 1, b, unit);
        no_less(a, b - 1, unit);
    }
    if b < a {
        no_less(b + 1, a, unit);
        no_less(b, a - 1, unit);
    }
}

}
