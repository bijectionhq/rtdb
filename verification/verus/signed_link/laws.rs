use vstd::prelude::*;

use crate::link_step::{fields, has_access, statement_counts};

verus! {

/// A link is read with an access exactly where it was written with one, so none is dropped and none is made up.
fn a_link_keeps_its_access(written: bool) {
    let count = fields(written);
    let read = has_access(count);
    assert(read == Some(written));
}

/// A statement of an activation that another one ended counts at no time.
fn an_ended_signer_states_nothing(activation: u64, installed: u64, now: i64, expires_at: i64)
    requires activation != installed,
{
    let counts = statement_counts(activation, installed, now, expires_at);
    assert(!counts);
}

} // verus!
