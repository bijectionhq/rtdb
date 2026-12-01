#![allow(unexpected_cfgs)]

#[path = "../../../rust/crates/db/src/multi/store_hold/admission.rs"]
mod admission;
#[path = "../../../rust/crates/flight-sql/src/server/egress_gate.rs"]
mod egress_gate;

use admission::HeldReadMode;
use vstd::prelude::*;

verus! {

fn held_read_uses_the_declared_version(retained: u64, requested: Option<u64>, same_incarnation: bool) -> (admitted: bool)
    ensures admitted == (requested == Some(retained) && same_incarnation),
{
    admission::admits_request(HeldReadMode::Exact, retained, requested, same_incarnation)
}

fn retained_window_spans_checked_floor(floor: u64, retained: u64, selected: u64, same_incarnation: bool) -> (admitted: bool)
    ensures admitted == (same_incarnation && floor <= retained && retained <= selected),
{
    admission::admits_retained_span(floor, retained, selected, same_incarnation)
}

fn delivery_requires_same_writer_and_registered_turn(
    basis: bool, epoch: u64, admitted_epoch: u64, generation: u64, admitted_generation: u64,
    fence: Option<u64>, admitted_fence: Option<u64>, ordered: bool, registered: bool,
) -> (admitted: bool)
    ensures admitted == (basis && epoch == admitted_epoch && generation == admitted_generation
        && fence == admitted_fence && ordered && registered),
{
    admission::admits_delivery(basis, epoch, admitted_epoch, generation, admitted_generation,
        fence, admitted_fence, ordered, registered)
}

fn egress_requires_open_socket_live_cutoff_and_grants(
    closed: bool, cutoff_live: bool, grants_live: bool,
) -> (admitted: bool)
    ensures admitted == (!closed && cutoff_live && grants_live),
{
    egress_gate::admits_egress(closed, cutoff_live, grants_live)
}

fn restrict_requires_open_socket_and_live_deadlines(
    closed: bool, new_live: bool, prior_live: bool,
) -> (admitted: bool)
    ensures admitted == (!closed && new_live && prior_live),
{
    egress_gate::admits_restrict(closed, new_live, prior_live)
}

}
