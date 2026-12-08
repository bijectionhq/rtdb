#![allow(unexpected_cfgs)]

#[path = "../../../rust/crates/cell/src/database_handle/delivery/egress/gate.rs"]
mod egress_gate;

use vstd::prelude::*;

verus! {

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
