// What two reads of one table rely on when one question stands for both.

use crate::question::*;
use vstd::prelude::*;

verus! {

/// ZONE-QUESTION-1: a newer version of a row that either read needs is kept by the question that both ask for newer
/// versions, whatever its time, its units and its label. A place is the same for all versions of a row.
fn newer_versions_are_kept_for_both(
    one: &ZoneMapQuery, other: &ZoneMapQuery, needed: Ghost<PlainRow>, newer: Ghost<PlainRow>, places: Ghost<bool>,
)
    requires
        keeps(*one, places@, needed@) || keeps(*other, places@, needed@),
        places@ ==> newer@.label == needed@.label,
{
    let both = one.union(other);
    assert(keeps(both, places@, needed@));
    let covering = both.for_history_resolution();
    assert(keeps(covering, places@, newer@));
}

/// ZONE-QUESTION-2: a third read that joins two others takes no row from them.
fn a_further_read_takes_no_row(
    one: &ZoneMapQuery, other: &ZoneMapQuery, third: &ZoneMapQuery, needed: Ghost<PlainRow>, places: Ghost<bool>,
)
    requires keeps(*one, places@, needed@),
{
    let two = one.union(other);
    assert(keeps(two, places@, needed@));
    let all = two.union(third);
    assert(keeps(all, places@, needed@));
}

}
