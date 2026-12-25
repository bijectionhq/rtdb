//! The larger cells that reach a leaf from before it.
//!
//! A shape is posted under the first leaf of each cell of its cover. A read of some leaves finds the cells that start among
//! them, and has to ask by name for a cell that starts before them. A cell left out here hides its shape from the read.
//! The Verus area is `cells_reaching`.

#![allow(unexpected_cfgs)]

use rtdb_geometry::cells::CellId;
#[cfg(verus_keep_ghost)]
use rtdb_geometry::cells::{cell, held_through, low, lowest, next_level, one_of_a_level, over};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The first leaf under a cell.
pub open spec fn start(raw: u64) -> int { raw - (low(raw) - 1) }

pub open spec fn listed(firsts: Seq<u64>, first: int) -> bool {
    exists|i: int| 0 <= i < firsts.len() && #[trigger] firsts[i] == first
}

}

/// The first leaves of the cells above `leaf` that start before it, ascending.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cell(leaf.id()),
    ensures
        forall|i: int| 0 <= i < out@.len() ==> #[trigger] out@[i] < leaf.id(),
        forall|raw: u64| cell(raw) && #[trigger] over(raw, leaf.id()) && low(leaf.id()) < low(raw) && start(raw) < leaf.id()
            ==> listed(out@, start(raw)),
))]
pub fn reaching(leaf: CellId) -> Vec<u64> {
    let own = leaf.raw();
    let mut firsts: Vec<u64> = Vec::new();
    let mut below = leaf;
    let mut last = own;
    #[cfg(verus_keep_ghost)]
    proof! { lowest(leaf.id()); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            own == leaf.id(), cell(leaf.id()), cell(below.id()), over(below.id(), leaf.id()), low(leaf.id()) <= low(below.id()),
            last < own ==> listed(firsts@, last as int),
            forall|i: int| 0 <= i < firsts@.len() ==> #[trigger] firsts@[i] < own,
            forall|raw: u64| cell(raw) && #[trigger] over(raw, leaf.id()) && low(leaf.id()) < low(raw) && low(raw) <= low(below.id())
                && start(raw) < own ==> listed(firsts@, start(raw)),
        ensures low(below.id()) == 0x0040_0000_0000_0000,
        decreases 0x0040_0000_0000_0000 - low(below.id()),
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = firsts@; }
        let Some(above) = below.coarser() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            lowest(above.id());
            held_through(above.id(), below.id(), leaf.id());
        }
        let first = above.range().0;
        if first < own && first != last {
            firsts.insert(0, first);
            last = first;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| #[trigger] listed(before, at) implies listed(firsts@, at) by {
                let i = choose|i: int| 0 <= i < before.len() && #[trigger] before[i] == at;
                if firsts@.len() == before.len() { assert(firsts@[i] == at); } else { assert(firsts@[i + 1] == at); }
            }
            if first < own {
                if firsts@.len() != before.len() { assert(firsts@[0] == first); }
                assert(listed(firsts@, first as int));
            }
            assert forall|raw: u64| cell(raw) && #[trigger] over(raw, leaf.id()) && low(leaf.id()) < low(raw)
                && low(raw) <= low(above.id()) && start(raw) < own implies listed(firsts@, start(raw)) by {
                if low(raw) > low(below.id()) {
                    next_level(below.id(), raw);
                    one_of_a_level(raw, above.id(), leaf.id());
                }
            }
        }
        below = above;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|raw: u64| cell(raw) && #[trigger] over(raw, leaf.id()) && low(leaf.id()) < low(raw) && start(raw) < own
            implies listed(firsts@, start(raw)) by { lowest(raw); }
    }
    firsts
}
