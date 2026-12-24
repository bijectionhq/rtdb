//! The least few ids among those that a walk meets.
//!
//! A read of a table's first rows meets their ids in live segments and in files whose pages overlap, so they come in no
//! order. Once it holds as many as it wants, an id above the greatest one changes nothing, and neither does one that it
//! holds. Only for these two reasons does the walk leave a page out. The Verus area `first_ids` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The least `wanted` ids met so far, in their order. An id is its big-endian number, which orders as the id does.
pub(crate) struct FirstIds {
    wanted: usize,
    held: Vec<u128>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn rises(ids: Seq<u128>) -> bool {
    forall|i: int, j: int| 0 <= i < j < ids.len() ==> #[trigger] ids[i] < #[trigger] ids[j]
}

/// `ids` are the least `wanted` of the ids in `met`: each stands there, and one that is not among them is above them all.
pub open spec fn least_of(ids: Seq<u128>, wanted: nat, met: Seq<u128>) -> bool {
    &&& rises(ids) && ids.len() <= wanted
    &&& forall|i: int| 0 <= i < ids.len() ==> met.contains(#[trigger] ids[i])
    &&& forall|m: int| 0 <= m < met.len() ==> ids.contains(#[trigger] met[m]) || beyond(ids, wanted, met[m])
}

/// All places are taken, and by ids below `id`.
pub open spec fn beyond(ids: Seq<u128>, wanted: nat, id: u128) -> bool {
    ids.len() == wanted && forall|i: int| 0 <= i < ids.len() ==> #[trigger] ids[i] < id
}

impl FirstIds {
    pub closed spec fn ids(self) -> Seq<u128> { self.held@ }

    pub closed spec fn most(self) -> nat { self.wanted as nat }

    /// `met` are the ids met so far.
    pub open spec fn stands_for(self, met: Seq<u128>) -> bool { least_of(self.ids(), self.most(), met) }
}

/// What a walk leaves out for one of the two reasons changes nothing.
pub proof fn passed_ids_change_nothing(ids: Seq<u128>, wanted: nat, met: Seq<u128>, more: Seq<u128>)
    requires
        least_of(ids, wanted, met),
        forall|m: int| 0 <= m < more.len() ==> ids.contains(#[trigger] more[m]) || beyond(ids, wanted, more[m]),
    ensures least_of(ids, wanted, met + more),
{
    let all = met + more;
    assert forall|i: int| 0 <= i < ids.len() implies all.contains(#[trigger] ids[i]) by {
        let m = choose|m: int| 0 <= m < met.len() && met[m] == ids[i];
        assert(all[m] == ids[i]);
    }
    assert forall|m: int| 0 <= m < all.len() implies ids.contains(#[trigger] all[m]) || beyond(ids, wanted, all[m]) by {
        if m < met.len() { assert(all[m] == met[m]); } else { assert(all[m] == more[m - met.len()]); }
    }
}

/// `after` is `before` with `id` at `place`, and without its last id where `dropped`.
proof fn a_taken_id_leaves_the_least(
    before: Seq<u128>, after: Seq<u128>, wanted: nat, met: Seq<u128>, id: u128, place: int, dropped: bool,
)
    requires
        least_of(before, wanted, met), 0 <= place <= before.len(), place < before.len() || !dropped,
        forall|i: int| 0 <= i < place ==> #[trigger] before[i] < id,
        forall|i: int| place <= i < before.len() ==> id < #[trigger] before[i],
        dropped == (before.len() == wanted),
        after == (if dropped { before.drop_last() } else { before }).insert(place, id),
    ensures least_of(after, wanted, met.push(id)),
{
    let all = met.push(id);
    let kept = if dropped { before.drop_last() } else { before };
    assert(after.len() == kept.len() + 1);
    assert forall|i: int| 0 <= i < after.len() implies
        #[trigger] after[i] == (if i < place { before[i] } else if i == place { id } else { before[i - 1] }) by {}
    assert forall|i: int, j: int| 0 <= i < j < after.len() implies #[trigger] after[i] < #[trigger] after[j] by {
        if i < place && j > place { assert(before[i] < id && id < before[j - 1]); }
    }
    assert(all[met.len() as int] == id);
    assert forall|i: int| 0 <= i < after.len() implies all.contains(#[trigger] after[i]) by {
        if i != place {
            let old = if i < place { i } else { i - 1 };
            assert(met.contains(before[old]));
            let m = choose|m: int| 0 <= m < met.len() && met[m] == before[old];
            assert(all[m] == after[i]);
        }
    }
    assert forall|m: int| 0 <= m < all.len() implies after.contains(#[trigger] all[m]) || beyond(after, wanted, all[m]) by {
        if m == met.len() {
            assert(after[place] == all[m]);
        } else {
            assert(all[m] == met[m]);
            if before.contains(met[m]) {
                let i = choose|i: int| 0 <= i < before.len() && before[i] == met[m];
                if i < kept.len() {
                    assert(after[if i < place { i } else { i + 1 }] == met[m]);
                } else {
                    assert forall|j: int| 0 <= j < after.len() implies #[trigger] after[j] < met[m] by {
                        if j < place { assert(before[j] < id); }
                        if j > place { assert(before[j - 1] < before[i]); }
                        assert(id < before[i]);
                    }
                }
            } else {
                assert(beyond(before, wanted, met[m]));
                assert forall|j: int| 0 <= j < after.len() implies #[trigger] after[j] < met[m] by {
                    if j < place { assert(before[j] < met[m]); }
                    if j == place { assert(before[place] < met[m]); }
                    if j > place { assert(before[j - 1] < met[m]); }
                }
            }
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
impl FirstIds {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.stands_for(Seq::empty()), out.most() == wanted))]
    pub(crate) fn new(wanted: usize) -> Self { Self { wanted, held: Vec::new() } }

    /// How many of the held ids lie below `id`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires rises(self.ids()),
        ensures
            out <= self.ids().len(),
            forall|i: int| 0 <= i < out ==> #[trigger] self.ids()[i] < id,
            forall|i: int| out <= i < self.ids().len() ==> id <= #[trigger] self.ids()[i],
    ))]
    fn below(&self, id: u128) -> usize {
        let (mut low, mut high) = (0, self.held.len());
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                low <= high <= self.held@.len(), rises(self.held@),
                forall|i: int| 0 <= i < low ==> #[trigger] self.held@[i] < id,
                forall|i: int| high <= i < self.held@.len() ==> id <= #[trigger] self.held@[i],
            decreases high - low,
        ))]
        while low < high {
            let middle = low + (high - low) / 2;
            if self.held[middle] < id { low = middle + 1; } else { high = middle; }
        }
        low
    }

    /// Whether `id` and every id above it change nothing any more.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires rises(self.ids()),
        ensures
            out == beyond(self.ids(), self.most(), id),
            out ==> forall|later: u128| id <= later ==> #[trigger] beyond(self.ids(), self.most(), later),
    ))]
    pub(crate) fn passes(&self, id: u128) -> bool {
        let count = self.held.len();
        count == self.wanted && (count == 0 || self.held[count - 1] < id)
    }

    /// Whether `id` was met and is held.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires rises(self.ids()), ensures out == self.ids().contains(id)))]
    pub(crate) fn holds(&self, id: u128) -> bool {
        let place = self.below(id);
        place < self.held.len() && self.held[place] == id
    }

    /// One more id that the walk met.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires rises(old(self).ids()), old(self).ids().len() <= old(self).most(),
        ensures
            final(self).most() == old(self).most(),
            forall|met: Seq<u128>| #[trigger] old(self).stands_for(met) ==> final(self).stands_for(met.push(id)),
            rises(final(self).ids()), final(self).ids().len() <= final(self).most(),
    ))]
    pub(crate) fn take(&mut self, id: u128) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|met: Seq<u128>| #[trigger] old(self).stands_for(met)
                && (old(self).ids().contains(id) || beyond(old(self).ids(), old(self).most(), id))
                implies old(self).stands_for(met.push(id)) by {
                passed_ids_change_nothing(old(self).ids(), old(self).most(), met, seq![id]);
                assert(met + seq![id] =~= met.push(id));
            }
        }
        let place = self.below(id);
        let full = self.held.len() == self.wanted;
        if place == self.held.len() {
            if full { return; }
        } else if self.held[place] == id {
            return;
        }
        if full { self.held.pop(); }
        self.held.insert(place, id);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (before, wanted) = (old(self).ids(), old(self).most());
            assert forall|i: int| place <= i < before.len() implies id < #[trigger] before[i] by {
                if i > place { assert(before[place as int] < before[i]); }
            }
            assert forall|met: Seq<u128>| #[trigger] old(self).stands_for(met) implies self.stands_for(met.push(id)) by {
                a_taken_id_leaves_the_least(before, self.ids(), wanted, met, id, place as int, full);
            }
            let kept = if full { before.drop_last() } else { before };
            assert(self.ids() == kept.insert(place as int, id));
            assert forall|i: int, j: int| 0 <= i < j < self.ids().len() implies #[trigger] self.ids()[i] < #[trigger] self.ids()[j] by {
                assert(self.ids()[i] == (if i < place { before[i] } else if i == place { id } else { before[i - 1] }));
                assert(self.ids()[j] == (if j < place { before[j] } else if j == place { id } else { before[j - 1] }));
            }
        }
    }

    /// The ids, the least one first.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.ids()))]
    pub(crate) fn into_ids(self) -> Vec<u128> { self.held }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_least_ids_stay_in_order_whatever_order_they_come_in() {
        let mut first = FirstIds::new(3);
        for id in [7, 2, 9, 7, 5] {
            assert!(!first.passes(id));
            first.take(id);
        }
        assert!(first.holds(5) && !first.holds(9));
        assert!(first.passes(8) && !first.passes(7));
        first.take(8);
        assert_eq!(first.into_ids(), [2, 5, 7]);
        let mut none = FirstIds::new(0);
        assert!(none.passes(0));
        none.take(1);
        assert!(none.into_ids().is_empty());
    }
}
