// What a scan leaves out, and what it never reads.

use vstd::prelude::*;

use crate::family_step::*;

verus! {

/// FAMILY-WALK-1: whatever is not wholly disposed of has its children looked at, so no live descendant hides behind it.
fn no_living_child_is_hidden(met: Met) {
    let taken = takes(met);
    assert(taken is Nothing ==> met is Disposed);
}

/// FAMILY-WALK-2: a parked member that no round confirms is read by nobody.
fn an_unconfirmed_prefix_is_not_read(recorded: u64) {
    let by = read_by(Rest::Parked { recorded, answered: None });
    assert(by is Nobody);
}

}
