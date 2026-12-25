//! No word that an operator did not give ends a log.
use crate::evidence_step::{Stated, complete, names_only, once};
use vstd::prelude::*;

verus! {

/// A loss of contact that nobody confirmed as an end is no loss, whoever is named.
fn silence_is_no_loss(keepers: &[u128], replaced: &[u128], instances: bool, grounds: bool) {
    let out = complete(Stated { confirmed: false, instances, grounds }, keepers, replaced);
    assert(!out);
}

/// One keeper that is named twice never counts as two.
fn a_repeated_keeper_is_refused(keepers: &[u128], stated: Stated)
    requires keepers@.len() == 2, keepers@[0] == keepers@[1],
{
    let out = complete(stated, keepers, keepers);
    proof {
        assert(!once(keepers@)) by {
            if once(keepers@) { assert(keepers@[0] != keepers@[1]); }
        }
    }
    assert(!out);
}

/// A segment without members gives up nothing: whoever names a keeper of it is refused.
fn nobody_is_named_of_a_segment_without_members(named: &[u128], members: &[u128])
    requires named@.len() > 0, members@.len() == 0,
{
    let out = names_only(named, members);
    proof { if out { assert(members@.contains(named@[0])); } }
    assert(!out);
}

}
