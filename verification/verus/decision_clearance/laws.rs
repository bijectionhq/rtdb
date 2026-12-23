// What a cleared decision can tell its caller (spec/trust.allium `DecisionClearance`).

use crate::clearance::*;
use vstd::prelude::*;

verus! {

/// A row that an observation can match.
pub struct Matched<L, K> {
    pub place: L,
    pub label: Option<L>,
    pub key: K,
}

/// What the request says of the observation, true of a row that it matches.
pub open spec fn says_truly<L, K>(
    row: Matched<L, K>, written: bool, by_place: bool, closed: bool, places: Set<L>, writes: Set<K>,
) -> bool {
    &&& written ==> writes.contains(row.key)
    &&& by_place ==> row.label == Some(row.place)
    &&& closed ==> places.contains(row.place)
}

/// A cleared decision matches only rows that its caller reads and rows at keys that its request writes.
pub fn a_cleared_decision_tells_of_no_other_row<L, K>(
    written: bool, by_place: bool, closed: bool, whole: bool, readable: bool, Ghost(row): Ghost<Matched<L, K>>,
    Ghost(places): Ghost<Set<L>>, Ghost(reads): Ghost<Set<L>>, Ghost(writes): Ghost<Set<K>>,
)
    requires
        says_truly(row, written, by_place, closed, places, writes),
        readable ==> forall|place: L| #[trigger] places.contains(place) ==> reads.contains(place),
{
    let out = cleared(basis(written, by_place, closed), whole, readable);
    assert(out ==> whole || writes.contains(row.key) || (row.label matches Some(label) && reads.contains(label)));
}

/// A caller who reads every place that it names decides over them, whatever else it writes.
pub fn a_reader_of_its_places_is_cleared(written: bool, whole: bool)
{
    let out = cleared(basis(written, true, true), whole, true);
    assert(out);
}

}
