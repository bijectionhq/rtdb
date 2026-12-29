//! No word that an operator did not give ends a log.
use crate::evidence_step::{Stated, complete, once};
use vstd::prelude::*;

verus! {

/// A loss of contact that nobody confirmed as an end is no loss, whoever is named.
fn silence_is_no_loss(keepers: &[u128], instances: bool, grounds: bool) {
    let out = complete(Stated { confirmed: false, instances, grounds }, keepers);
    assert(!out);
}

/// One keeper that is named twice never counts as two.
fn a_repeated_keeper_is_refused(keepers: &[u128], stated: Stated)
    requires keepers@.len() == 2, keepers@[0] == keepers@[1],
{
    let out = complete(stated, keepers);
    proof {
        assert(!once(keepers@)) by {
            if once(keepers@) { assert(keepers@[0] != keepers@[1]); }
        }
    }
    assert(!out);
}

}
