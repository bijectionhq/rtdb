
use vstd::prelude::*;

verus! {

/// `rows` holds each row with the append that sent it. `open` holds the last position of each append in flight.
pub(crate) ghost struct World {
    pub rows: Set<(int, nat)>,
    pub open: Map<int, nat>,
}

/// A settled history: nothing in flight, and no row past its end.
pub(crate) open spec fn ends(w: World, end: nat) -> bool {
    &&& w.open == Map::<int, nat>::empty()
    &&& forall|r: (int, nat)| #[trigger] w.rows.contains(r) ==> r.1 <= end
}

}
