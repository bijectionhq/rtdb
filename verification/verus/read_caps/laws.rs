//! What a lower cap takes from a read.

use crate::coord::Version;
use crate::read_caps::{Change, ReadCaps};
use vstd::prelude::*;

verus! {

/// READ-CAPS-1: a cut set on a read hides every recorded change above it, shows no change that was hidden before, and hides no
/// erase. Setting two cuts is setting the lower one, in either order.
fn a_cut_hides_what_came_after_it_and_no_erase(caps: ReadCaps, first: Version, second: Version)
{
    let cut = caps.lowered(first);
    let twice = cut.lowered(second);
    let turned = caps.lowered(second).lowered(first);
    assert(forall|change: Change| #[trigger] cut.reaches(change) ==> caps.reaches(change));
    assert(forall|change: Change| !change.erase && change.position is Some && change.position->Some_0 > first.0
        ==> !#[trigger] cut.reaches(change));
    assert(forall|change: Change| change.erase ==> #[trigger] cut.reaches(change));
    assert(forall|change: Change| #[trigger] twice.reaches(change) <==> turned.reaches(change));
}

}
