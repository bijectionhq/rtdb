//! Composition of the production steps at admission, delivery and recovery boundaries.

use crate::{histories_step, ingress_step, physical_step, revocations_step, spans_step};
use vstd::prelude::*;

verus! {

proof fn the_first_decoded_root_establishes_a_nonempty_set(roots: Seq<u64>, root: u64)
    ensures ingress_step::can_build(roots.push(root).len() as int),
{
}

proof fn parking_invalidates_a_bound_reader(epoch: u64, configured: bool)
    ensures
        !revocations_step::enabled(configured, true),
        revocations_step::changed(Some(epoch), None),
{
}


proof fn a_covered_source_advances_one_row(first: usize, place: int, reaches: bool)
    requires spans_step::inside(reaches, Some(first)), 0 <= place,
    ensures
        spans_step::offset(Some(first), place + 1) == spans_step::offset(Some(first), place) + 1,
        !spans_step::inside(reaches, None),
{
}

proof fn an_admitted_erase_is_retained_without_a_document(overhead: usize)
    ensures
        histories_step::projects(true, false, true),
        histories_step::retained(false, true) == Some(false),
        histories_step::capped(overhead + 0) == overhead,
{
}

proof fn a_late_incident_requires_a_strict_lower_bound(deadline: i64, lower: i64, upper: i64)
    ensures
        physical_step::report(physical_step::judgment(deadline, Some((lower, upper))), true, false)
            == Some(true) <==> lower > deadline,
{
}

proof fn missing_and_straddling_witnesses_owe_the_same_incident(deadline: i64, lower: i64, upper: i64)
    requires lower <= deadline < upper,
    ensures
        physical_step::report(physical_step::judgment(deadline, None), true, false) == Some(false),
        physical_step::judgment(deadline, Some((lower, upper))) == physical_step::judgment(deadline, None),
{
}


}
