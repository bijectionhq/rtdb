use crate::cell_id::{cell, low, lowest, over, CellId};
use crate::reaching::{listed, reaching, start};
use vstd::prelude::*;

verus! {

// LAW CELLS-REACHING-1. A shape is posted under the first leaf of each cell of its cover. Where a cell shares a leaf with the
// leaves of a read, that posting stands among those leaves or under a key that the read asks for besides.
pub(crate) fn a_cell_that_meets_the_leaves_is_sought(first: CellId, last: u64) -> (out: Vec<u64>)
    requires cell(first.id()), low(first.id()) == 1, first.id() <= last,
    ensures forall|raw: u64, leaf: u64| cell(raw) && #[trigger] over(raw, leaf) && first.id() <= leaf <= last
        ==> first.id() <= start(raw) <= last || listed(out@, start(raw)),
{
    let out = reaching(first);
    proof {
        assert forall|raw: u64, leaf: u64| cell(raw) && #[trigger] over(raw, leaf) && first.id() <= leaf <= last
            implies first.id() <= start(raw) <= last || listed(out@, start(raw)) by {
            lowest(raw);
            if start(raw) < first.id() { assert(over(raw, first.id())); }
        }
    }
    out
}

}
