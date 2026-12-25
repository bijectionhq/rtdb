use vstd::prelude::*;

use crate::production::{Relation, covers, end_of, holds, related, spans, start_of};

verus! {

/// The period from `from` up to `to` holds an instant exactly where it is not before the start that is given and before the end
/// that is given. The greatest number is no instant, because an open end is written with it.
pub proof fn a_period_holds_the_instants_from_its_start_up_to_its_end(from: Option<i64>, to: Option<i64>, at: i64)
    requires
        at < i64::MAX,
    ensures
        holds(start_of(from), end_of(to), at as int)
            <==> (from matches Some(from) ==> from <= at) && (to matches Some(to) ==> at < to),
{
}

/// Bounds are refused exactly where no instant lies between them.
pub proof fn what_is_no_period_holds_no_instant(from: Option<i64>, to: Option<i64>)
    ensures
        !spans(start_of(from), end_of(to)) <==> forall|at: int| !#[trigger] holds(start_of(from), end_of(to), at),
{
    if spans(start_of(from), end_of(to)) {
        assert(holds(start_of(from), end_of(to), start_of(from)));
    }
}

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

/// A period strictly overlaps another exactly where the other covers it and holds the instant before it and the one after it.
pub proof fn a_strict_overlap_lies_inside(left: (int, int), right: (int, int))
    requires
        spans(left.0, left.1),
    ensures
        related(Relation::StrictlyOverlaps, left, right) <==> covers(right.0, right.1, left.0, left.1)
            && holds(right.0, right.1, left.0 - 1) && holds(right.0, right.1, left.1),
{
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
        Relation::StrictlyContains => Some(Relation::StrictlyOverlaps),
        Relation::StrictlyOverlaps => Some(Relation::StrictlyContains),
        Relation::Precedes => Some(Relation::Succeeds),
        Relation::StrictlyPrecedes => Some(Relation::StrictlySucceeds),
        Relation::ImmediatelyPrecedes => Some(Relation::ImmediatelySucceeds),
        Relation::Succeeds => Some(Relation::Precedes),
        Relation::StrictlySucceeds => Some(Relation::StrictlyPrecedes),
        Relation::ImmediatelySucceeds => Some(Relation::ImmediatelyPrecedes),
        Relation::Lags => None,
        Relation::StrictlyLags => Some(Relation::StrictlyLeads),
        Relation::ImmediatelyLags => None,
        Relation::Leads => None,
        Relation::StrictlyLeads => Some(Relation::StrictlyLags),
        Relation::ImmediatelyLeads => None,
    }
}

pub proof fn a_mirrored_relation_holds_the_other_way(relation: Relation, left: (int, int), right: (int, int))
    ensures
        mirrored(relation) matches Some(other) ==> related(relation, left, right) == related(other, right, left),
{
}

/// A period lags or leads another either strictly or immediately, and never itself.
pub proof fn a_lag_or_a_lead_is_strict_or_immediate(left: (int, int), right: (int, int))
    ensures
        related(Relation::Lags, left, right) <==> related(Relation::StrictlyLags, left, right)
            || related(Relation::ImmediatelyLags, left, right),
        related(Relation::Leads, left, right) <==> related(Relation::StrictlyLeads, left, right)
            || related(Relation::ImmediatelyLeads, left, right),
        !related(Relation::Lags, left, left),
        !related(Relation::Leads, left, left),
{
}

/// A period immediately lags another that is a period exactly where it covers it from the same start on and goes on after it.
/// It immediately leads one that it covers to the same end and that it starts before.
pub proof fn an_immediate_lag_or_lead_shares_one_end(left: (int, int), right: (int, int))
    requires
        spans(right.0, right.1),
    ensures
        related(Relation::ImmediatelyLags, left, right) <==> covers(left.0, left.1, right.0, right.1)
            && !holds(left.0, left.1, right.0 - 1) && holds(left.0, left.1, right.1),
        related(Relation::ImmediatelyLeads, left, right) <==> covers(left.0, left.1, right.0, right.1)
            && holds(left.0, left.1, right.0 - 1) && !holds(left.0, left.1, right.1),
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
