use vstd::prelude::*;

use crate::wake_step::{keeps_writer, refused_step, reseal, wake_step, HeadAt};

verus! {

/// Without evidence for the writer that the head names, a wake answers with that writer and seals nothing.
pub fn a_foreign_writer_is_not_sealed_over_without_evidence() {
    let step = wake_step(HeadAt::OtherWriter, false);
    assert(step is Redirect);
}

/// Neither the first answer nor a refusal sends a request back to the node that asks.
pub fn a_wake_never_redirects_to_its_own_node(reached: bool, not_silent: bool, not_here: bool, hinted: bool, waited: usize, limit: usize) {
    let first = wake_step(HeadAt::Here, reached);
    assert(!(first is Redirect));
    let refused = refused_step(HeadAt::Here, not_silent, not_here, hinted, waited, limit);
    assert(!(refused is Redirect));
}

/// Once the wake waited as often as it may, no refusal makes it wait again.
pub fn the_waits_end(at: HeadAt, not_silent: bool, not_here: bool, hinted: bool, waited: usize, limit: usize)
    requires waited >= limit,
{
    let refused = refused_step(at, not_silent, not_here, hinted, waited, limit);
    assert(!(refused is Wait));
}

/// A writer that its seat no longer holds is never rolled, and a wake that drops such writers does not keep it.
pub fn a_withdrawn_writer_is_never_rolled(needs_reseal: bool) {
    let tick = reseal(needs_reseal, true);
    assert(!(tick is Reseal));
    let kept = keeps_writer(true, true);
    assert(!kept);
}

}
