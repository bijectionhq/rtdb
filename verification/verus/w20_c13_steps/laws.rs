//! Composition of the production decisions at their boundary cases.

use crate::{node_step, request_body_step};
use vstd::prelude::*;

verus! {

proof fn saturation_cannot_fake_a_whole_quantum(from: usize, quantum: usize)
    requires from + quantum > usize::MAX,
    ensures
        request_body_step::charged(from, quantum) == usize::MAX,
        !request_body_step::progress(request_body_step::charged(from, quantum) as usize, from, quantum),
{
}

proof fn inherited_memory_still_fits_a_page(execution: usize, layout: usize)
    requires node_step::fits_page(execution, layout),
    ensures node_step::fits_page(node_step::selected(None, execution as u64) as usize, layout),
{
}

proof fn a_stateless_reader_needs_flight(enabled: bool)
    ensures node_step::reader_ready(true, enabled) == enabled,
{
}

proof fn an_empty_message_finishes_at_its_prefix(prefix: usize)
    requires prefix > 0,
    ensures
        request_body_step::complete(request_body_step::charged(0, prefix) as usize, prefix, 0),
        !request_body_step::waiting(0, true),
        request_body_step::waiting(0, false),
{
}

proof fn a_whole_quantum_renews_the_timer(from: usize, quantum: usize)
    requires from + quantum <= usize::MAX,
    ensures request_body_step::progress(request_body_step::charged(from, quantum) as usize, from, quantum),
{
}

}
