// What a cleared decision can tell its caller (spec/trust.allium `DecisionScopeSupport`).

use crate::places::*;
use vstd::prelude::*;

verus! {

/// A row that an observation can match. Its key is its place and its id.
pub struct Matched<L, I> {
    pub place: L,
    pub label: Option<L>,
    pub id: I,
}

/// What the request says of the observation, true of a row that it matches.
pub open spec fn says_truly<L, I>(
    row: Matched<L, I>, written: bool, by_place: bool, closed: bool, places: Seq<L>, writes: Set<(L, I)>,
) -> bool {
    &&& written ==> writes.contains((row.place, row.id))
    &&& by_place ==> row.label == Some(row.place)
    &&& closed ==> places.contains(row.place)
}

/// What a request says is true of every row that its predicate selects. The predicate takes the place of the row, and the
/// row has an id that the filter names (`filter_meaning::a_selected_row_has_a_named_id`). `wrote` answers for the keys that
/// the request writes.
pub(crate) fn a_request_says_truly<L, I, Wrote: Fn(&L, &I) -> bool>(
    places: &[L], ids: &[I], wrote: Wrote, families: bool, members: bool, by_place: bool,
    Ghost(row): Ghost<Matched<L, I>>, Ghost(stands): Ghost<Stands>, Ghost(writes): Ghost<Set<(L, I)>>,
)
    requires
        forall|place: L, id: I| #[trigger] call_requires(wrote, (&place, &id)),
        forall|place: L, id: I| #[trigger] call_ensures(wrote, (&place, &id), true) ==> writes.contains((place, id)),
        stands.listed == places@.contains(row.place),
        taken(named(places@.len() > 0, families, members), stands),
        ids@.contains(row.id),
        by_place ==> row.label == Some(row.place),
{
    let closed = is_closed(naming(places.len() > 0, families, members));
    let written = closed && each_pair(places, ids, wrote);
    proof {
        if written {
            let p = choose|p: int| 0 <= p < places@.len() && places@[p] == row.place;
            let i = choose|i: int| 0 <= i < ids@.len() && ids@[i] == row.id;
            assert(call_ensures(wrote, (&places@[p], &ids@[i]), true));
        }
    }
    assert(says_truly(row, written, by_place, closed, places@, writes));
}

}
