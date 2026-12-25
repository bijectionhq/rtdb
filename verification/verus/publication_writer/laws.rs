use vstd::prelude::*;

use crate::publication_step::{asks_at, is_asked, Step};

verus! {

/// No writer but the named one stages or abandons a part.
pub(crate) fn a_named_writer_alone_stages(step: Step, named: u64, serving: u64)
    requires !(step is Publish),
{
    let asked = asks_at(step, Some(named));
    let out = is_asked(asked, serving);
    assert(out == (named == serving));
}

/// A decided Publish reaches its receipt after its writer has changed.
pub(crate) fn no_epoch_hides_the_receipt_of_a_publish(named: Option<u64>, serving: u64) {
    let asked = asks_at(Step::Publish, named);
    let out = is_asked(asked, serving);
    assert(out);
}

}
