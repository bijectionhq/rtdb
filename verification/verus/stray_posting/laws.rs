// What an erase of a unit does with an entry of the unit index that leads to no version.
use crate::carried_step::{Listed, takes};
use crate::stray_posting::goes_alone;
use vstd::prelude::*;

verus! {

/// STRAY-POSTING-1, an order of events: a version has the units v and w. A record named it by v, a pass emptied it, and its entry
/// for w stayed. The erase of w finds no version by that entry, because the version is named already. The entry goes by itself.
fn an_entry_that_leads_nowhere_goes() {
    let carried = takes(Listed::Nothing, true, true);
    let goes = goes_alone(carried, false);
    assert(!carried);
    assert(goes);
}

/// STRAY-POSTING-2: an entry stays with the version that still has its unit, and the entry that an ancestor's erase took is not
/// named by each fork again.
fn no_other_entry_goes_by_itself(taken: bool) {
    let needed = goes_alone(true, taken);
    let again = goes_alone(false, true);
    assert(!needed);
    assert(!again);
}

}
