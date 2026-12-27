//! Composition laws for local writer keys, listed changes and route steps.

use crate::{
    local_step,
    phase_step::{self, Act, Phase},
    transition_w33_step::{self, Asked},
    transitions_step,
};
use vstd::prelude::*;

verus! {

/// Two databases never derive a seed from one message.
proof fn a_domain_names_one_database(purpose: Seq<u8>, one: Seq<u8>, other: Seq<u8>)
    requires local_step::domain(purpose, one) == local_step::domain(purpose, other),
    ensures one == other,
{
    let whole = local_step::domain(purpose, one);
    assert(one =~= whole.subrange(purpose.len() as int, whole.len() as int));
    assert(other =~= whole.subrange(purpose.len() as int, whole.len() as int));
}

/// A change is compared with the position right before it, so the changes of adjoining positions leave no gap.
proof fn adjoining_changes_leave_no_gap(position: u64)
    requires position < u64::MAX,
    ensures transitions_step::before((position + 1) as u64) == Some(position),
{
}

/// An edit that does not name its rows stops the listing, also where its own row lies elsewhere.
proof fn an_unlisted_edit_stops_the_listing_of_each_place(schema: bool, erased: bool, here: bool)
    requires schema || erased,
    ensures transitions_step::told(schema, erased, here) == transitions_step::told(schema, erased, !here),
        transitions_step::told(schema, erased, here) is Unlisted,
{
}

/// Every step that is proposed over a phase has an act that the journal applies to that phase.
proof fn a_proposed_step_applies(asked: Asked, phase: Phase)
    requires transition_w33_step::applies(asked, phase),
    ensures match asked {
        Asked::Birth => phase_step::after(phase, Act::Claim) is Some && phase_step::after(phase, Act::ReserveBirth) is Some
            && phase_step::after(phase, Act::KeepBirth) is Some,
        Asked::PublishBirth => phase_step::after(phase, Act::PublishBirth) is Some,
        Asked::Leave => phase_step::after(phase, Act::Replace) is Some && phase_step::after(phase, Act::Reserve) is Some,
        Asked::Admit => phase_step::after(phase, Act::Admit) is Some && phase_step::after(phase, Act::Cancel) is Some,
        Asked::Settle => phase_step::after(phase, Act::AbortAdmitted) is Some
            && phase_step::after(phase, Act::Finish { settled: true }) is Some
            && phase_step::after(phase, Act::Finish { settled: false }) is Some,
        Asked::Vacate => phase_step::after(phase, Act::Vacate) is Some,
    },
{
}

/// Nothing is proposed over a route whose name is being replaced, nor over a published move.
proof fn a_settling_route_takes_no_step(asked: Asked)
    ensures
        !transition_w33_step::applies(asked, Phase::Replacing),
        !transition_w33_step::applies(asked, Phase::MovePublished),
{
}

}
