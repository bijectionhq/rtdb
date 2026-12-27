//! Consequences of the three decisions at their caller boundaries.

use crate::agent_w50_step::load_eligible;
use crate::peer_w50_step::same_writer;
use crate::section_w50_step::{plan, uses_sum};
use vstd::prelude::*;

verus! {

proof fn a_different_byte_excludes_the_source(peer: &[u8], writer: &[u8], at: int)
    requires peer@.len() == 32, writer@.len() == 32, 0 <= at < 32, peer@[at] != writer@[at],
    ensures !same_writer(peer, writer),
{
    if same_writer(peer, writer) {
        assert(peer@[at] == writer@[at]);
    }
}

proof fn waiting_for_entry_suppresses_load(draining: bool, waiting: bool)
    ensures
        load_eligible(Some(draining || waiting)) <==> !draining && !waiting,
        !load_eligible(None),
{
}

proof fn whole_block_requires_admission(whole: bool, unmasked: bool, unrestricted: bool, selected_admitted: bool)
    ensures
        uses_sum(plan(whole, unmasked, unrestricted), selected_admitted)
            <==> whole && ((unmasked && unrestricted) || selected_admitted),
{
}

}
