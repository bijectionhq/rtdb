use vstd::prelude::*;

use crate::wake_step::{keeps_writer, refused_step, wake_step, HeadAt};

verus! {

/// Without evidence for the writer that the head names, a wake answers with that writer and seals nothing.
pub fn a_foreign_writer_is_not_sealed_over_without_evidence() {
    let step = wake_step(HeadAt::OtherWriter, false);
    assert(step is Redirect);
}

/// Neither the first answer nor a refusal sends a request back to the node that asks.
pub fn a_wake_never_redirects_to_its_own_node(reached: bool, not_here: bool) {
    let first = wake_step(HeadAt::Here, reached);
    assert(!(first is Redirect));
    let refused = refused_step(HeadAt::Here, not_here);
    assert(!(refused is Redirect));
}

/// A wake that drops the writers which storage withdrew does not keep one.
pub fn a_withdrawn_writer_is_not_kept() {
    let kept = keeps_writer(true, true);
    assert(!kept);
}

}
