//! Which slot of one instant a read at a cut shows.
//!
//! The slots of an instant are the samples that stood there one after the other, in the order in which their blocks were
//! made. Admission takes a new one only where the one before it is hidden from that creation on, so at most one is open at
//! any cut: the last one made by then, unless its own mask hides it. The Verus area `retraction_cut` mounts this file, and
//! the link area `series_slot` proves `open_slot` equal to Lean `RTDB.Erase.SeriesInstant.Slot.openAt`.

#![allow(unexpected_cfgs)]

use rtdb_value::{algebra::cut, coord::Version};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A block of the series, and a row of it.
pub type Slot = (usize, u32);

#[cfg(verus_keep_ghost)]
verus! {

/// When each block was made.
pub type Births = spec_fn(usize) -> u64;

/// Which slots a mask names.
pub type Hidden = spec_fn(Slot) -> bool;

/// A slot made at `born` is open at `cut`. `hidden` is whether its mask names it by then.
// lean-link: series_slot = RTDB.Erase.SeriesInstant.Slot.openAt
pub open spec fn open_slot(born: u64, hidden: bool, cut: u64) -> bool {
    born <= cut && !hidden
}

/// The slots rise by creation, and each is hidden once a later one is made.
pub open spec fn handed_over(chain: Seq<Slot>, births: spec_fn(usize) -> u64, hidden: spec_fn(Slot) -> bool, cut: u64) -> bool {
    &&& forall|i: int, j: int| 0 <= i < j < chain.len() ==> births((#[trigger] chain[i]).0) <= births((#[trigger] chain[j]).0)
    &&& forall|i: int, j: int| 0 <= i < j < chain.len() && births((#[trigger] chain[j]).0) <= cut
        ==> hidden(#[trigger] chain[i])
}

/// `chain[at]` is open at `cut`, and no other slot is.
pub open spec fn alone(
    chain: Seq<Slot>, births: spec_fn(usize) -> u64, hidden: spec_fn(Slot) -> bool, cut: u64, at: int,
) -> bool {
    &&& 0 <= at < chain.len()
    &&& open_slot(births(chain[at].0), hidden(chain[at]), cut)
    &&& forall|i: int| 0 <= i < chain.len() && i != at ==> !open_slot(births((#[trigger] chain[i]).0), hidden(chain[i]), cut)
}

pub open spec fn total_created<C: Fn(usize) -> Version>(created: C) -> bool {
    &&& forall|block: usize| #[trigger] call_requires(created, (block,))
    &&& forall|block: usize, a: Version, b: Version|
        #[trigger] call_ensures(created, (block,), a) && #[trigger] call_ensures(created, (block,), b) ==> a.0 == b.0
}

pub open spec fn births_of<C: Fn(usize) -> Version>(created: C) -> Births {
    |block: usize| choose|v: u64| exists|at: Version| call_ensures(created, (block,), at) && at.0 == v
}

proof fn total_created_projects<C: Fn(usize) -> Version>(created: C)
    requires total_created(created),
    ensures
        forall|block: usize, at: Version| #[trigger] call_ensures(created, (block,), at) ==> at.0 == births_of(created)(block),
{
    assert forall|block: usize, at: Version| #[trigger] call_ensures(created, (block,), at)
        implies at.0 == births_of(created)(block) by {
        assert(exists|a: Version| call_ensures(created, (block,), a) && a.0 == at.0);
        assert(exists|v: u64| exists|a: Version| call_ensures(created, (block,), a) && a.0 == v);
        let c = births_of(created)(block);
        let a0 = choose|a: Version| call_ensures(created, (block,), a) && a.0 == c;
        assert(call_ensures(created, (block,), a0));
    }
}

pub open spec fn total_masked<M: Fn(Slot) -> bool>(masked: M) -> bool {
    &&& forall|slot: Slot| #[trigger] call_requires(masked, (slot,))
    &&& forall|slot: Slot, a: bool, b: bool|
        #[trigger] call_ensures(masked, (slot,), a) && #[trigger] call_ensures(masked, (slot,), b) ==> a == b
}

pub open spec fn hidden_of<M: Fn(Slot) -> bool>(masked: M) -> Hidden {
    |slot: Slot| choose|held: bool| call_ensures(masked, (slot,), held)
}

proof fn total_masked_projects<M: Fn(Slot) -> bool>(masked: M)
    requires total_masked(masked),
    ensures
        forall|slot: Slot, held: bool| #[trigger] call_ensures(masked, (slot,), held) ==> held == hidden_of(masked)(slot),
{
    assert forall|slot: Slot, held: bool| #[trigger] call_ensures(masked, (slot,), held)
        implies held == hidden_of(masked)(slot) by {
        assert(exists|y: bool| call_ensures(masked, (slot,), y));
        let c = choose|y: bool| call_ensures(masked, (slot,), y);
        assert(call_ensures(masked, (slot,), c));
        assert(hidden_of(masked)(slot) == c);
    }
}

}

/// The slot that a read at `cut` shows, or none. `created` gives the creation of a block, and `masked` whether a slot is
/// hidden at `cut`.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total_created(created), total_masked(masked),
    ensures
        handed_over(chain@, births_of(created), hidden_of(masked), cut.0) ==> {
            &&& out matches Some(slot) ==> exists|at: int| #[trigger] alone(chain@, births_of(created), hidden_of(masked), cut.0, at) && chain@[at] == slot
            &&& out is None ==> forall|i: int| 0 <= i < chain@.len()
                ==> !open_slot(births_of(created)((#[trigger] chain@[i]).0), hidden_of(masked)(chain@[i]), cut.0)
        },
))]
pub fn standing<C: Fn(usize) -> Version, M: Fn(Slot) -> bool>(chain: &[Slot], created: C, masked: M, cut: Version) -> Option<Slot> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost births = births_of(created);
        let ghost hidden = hidden_of(masked);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        total_created_projects(created);
        total_masked_projects(masked);
    }
    let made = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held =>
            ensures held == (births(slot.0) <= cut.0),
        ))]
        |slot: &Slot| -> bool { created(slot.0).0 <= cut.0 }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|slot: Slot| births(slot.0) <= cut.0) }
    let end = cut::partition_point(chain, made);
    #[cfg(verus_keep_ghost)]
    proof! {
        if handed_over(chain@, births, hidden, cut.0) {
            let passes = |slot: Slot| births(slot.0) <= cut.0;
            assert(cut::descends(chain@, passes, 0, chain@.len() as int)) by {
                assert forall|i: int, j: int| 0 <= i < j < chain@.len() && passes(#[trigger] chain@[j])
                    implies passes(#[trigger] chain@[i]) by {
                    assert(births(chain@[i].0) <= births(chain@[j].0));
                }
            }
            assert(cut::cut(chain@, passes, 0, end as int, chain@.len() as int));
            assert forall|i: int| end <= i < chain@.len() implies births((#[trigger] chain@[i]).0) > cut.0 by {
                assert(!passes(chain@[i]));
            }
            if end > 0 {
                assert(passes(chain@[end - 1]));
                assert forall|i: int| 0 <= i < end - 1 implies hidden(#[trigger] chain@[i]) by {
                    assert(births(chain@[end - 1].0) <= cut.0);
                }
            }
        }
    }
    if end == 0 { return None; }
    let slot = chain[end - 1];
    if masked(slot) { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        if handed_over(chain@, births, hidden, cut.0) {
            assert(alone(chain@, births, hidden, cut.0, end - 1));
        }
    }
    Some(slot)
}

#[test]
fn a_read_shows_the_last_slot_made_by_the_cut_unless_a_mask_hides_it() {
    // Three samples at one instant, made at 2, 5 and 8. The first two end where the next begins, and the last one at 9.
    let made = |block: usize| Version([2, 5, 8][block]);
    let ends = |block: usize| [5, 8, 9][block];
    let chain = [(0, 3), (1, 0), (2, 1)];
    let shown = |at: u64| standing(&chain, made, |(block, _)| ends(block) <= at, Version(at));
    assert_eq!((0..=10).map(shown).collect::<Vec<_>>(), [
        None, None, Some((0, 3)), Some((0, 3)), Some((0, 3)), Some((1, 0)), Some((1, 0)), Some((1, 0)), Some((2, 1)), None, None,
    ]);
    assert_eq!(standing(&[], made, |_| false, Version(9)), None);
}
