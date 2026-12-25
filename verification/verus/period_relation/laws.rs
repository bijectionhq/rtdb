use vstd::prelude::*;

use crate::production::{Relation, covers, holds, related, spans};

verus! {

/// A period precedes another exactly where each of its instants is before each of the other's.
pub proof fn preceding_is_earlier_at_every_instant(left: (int, int), right: (int, int))
    requires
        spans(left.0, left.1),
        spans(right.0, right.1),
    ensures
        related(Relation::Precedes, left, right) <==> forall|at: int, other: int|
            #[trigger] holds(left.0, left.1, at) && #[trigger] holds(right.0, right.1, other) ==> at < other,
{
    assert(holds(left.0, left.1, left.1 - 1));
    assert(holds(right.0, right.1, right.0));
}

/// A period strictly overlaps another exactly where the two share an instant and are not the same.
pub proof fn overlapping_is_a_shared_instant(left: (int, int), right: (int, int))
    requires
        spans(left.0, left.1),
        spans(right.0, right.1),
    ensures
        related(Relation::StrictlyOverlaps, left, right) <==> left != right && exists|at: int|
            #[trigger] holds(left.0, left.1, at) && holds(right.0, right.1, at),
{
    let latest = if left.0 >= right.0 { left.0 } else { right.0 };
    if related(Relation::StrictlyOverlaps, left, right) {
        assert(holds(left.0, left.1, latest) && holds(right.0, right.1, latest));
    }
}

/// A period strictly contains another exactly where it covers it and holds the instant before it and the one after it.
pub proof fn strict_containment_leaves_an_instant_on_each_side(left: (int, int), right: (int, int))
    requires
        spans(right.0, right.1),
    ensures
        related(Relation::StrictlyContains, left, right) <==> covers(left.0, left.1, right.0, right.1)
            && holds(left.0, left.1, right.0 - 1) && holds(left.0, left.1, right.1),
{
}

/// The relation that holds from the right to the left.
pub open spec fn mirrored(relation: Relation) -> Option<Relation> {
    match relation {
        Relation::Equals => Some(Relation::Equals),
        Relation::StrictlyContains => None,
        Relation::StrictlyOverlaps => Some(Relation::StrictlyOverlaps),
        Relation::Precedes => Some(Relation::Succeeds),
        Relation::StrictlyPrecedes => Some(Relation::StrictlySucceeds),
        Relation::ImmediatelyPrecedes => Some(Relation::ImmediatelySucceeds),
        Relation::Succeeds => Some(Relation::Precedes),
        Relation::StrictlySucceeds => Some(Relation::StrictlyPrecedes),
        Relation::ImmediatelySucceeds => Some(Relation::ImmediatelyPrecedes),
        Relation::Lags => Some(Relation::Leads),
        Relation::StrictlyLags => Some(Relation::StrictlyLeads),
        Relation::ImmediatelyLags => None,
        Relation::Leads => Some(Relation::Lags),
        Relation::StrictlyLeads => Some(Relation::StrictlyLags),
        Relation::ImmediatelyLeads => None,
    }
}

pub proof fn a_mirrored_relation_holds_the_other_way(relation: Relation, left: (int, int), right: (int, int))
    ensures
        mirrored(relation) matches Some(other) ==> related(relation, left, right) == related(other, right, left),
{
}

/// A period precedes another either with time between them or without.
pub proof fn preceding_is_strict_or_immediate(left: (int, int), right: (int, int))
    ensures
        related(Relation::Precedes, left, right) <==> related(Relation::StrictlyPrecedes, left, right)
            || related(Relation::ImmediatelyPrecedes, left, right),
        !(related(Relation::StrictlyPrecedes, left, right) && related(Relation::ImmediatelyPrecedes, left, right)),
{
}

}
