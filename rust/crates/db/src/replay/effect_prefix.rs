#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn aligned<G, F: Fn(&G) -> u64>(groups: Seq<G>, positions: Seq<u64>, position: F) -> bool {
        &&& positions.len() == groups.len()
        &&& forall|i: int, j: int| 0 <= i < j < positions.len() ==> #[trigger] positions[i] <= #[trigger] positions[j]
        &&& forall|i: int| 0 <= i < groups.len() ==> #[trigger] position.requires((&groups[i],))
        &&& forall|i: int, at: u64| 0 <= i < groups.len() && #[trigger] position.ensures((&groups[i],), at)
            ==> at == positions[i]
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(positions): Ghost<Seq<u64>>
    requires aligned(groups@, positions, position),
    ensures
        out <= groups@.len(),
        forall|i: int| 0 <= i < positions.len() ==> (i < out) == (#[trigger] positions[i] < first_retained),
))]
pub(super) fn evicted_prefix<G>(groups: &[G], first_retained: u64, position: impl Fn(&G) -> u64) -> usize {
    let mut low = 0usize;
    let mut high = groups.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        low <= high <= groups@.len(),
        aligned(groups@, positions, position),
        forall|i: int| 0 <= i < low ==> #[trigger] positions[i] < first_retained,
        forall|i: int| high <= i < positions.len() ==> #[trigger] positions[i] >= first_retained,
        decreases high - low,
    ))]
    while low < high {
        let mid = low + (high - low) / 2;
        let group = &groups[mid];
        #[cfg(verus_keep_ghost)]
        proof! { assert(*group == groups@[mid as int]); };
        let at = position(group);
        #[cfg(verus_keep_ghost)]
        proof! { assert(at == positions[mid as int]); };
        if at < first_retained {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    low
}

#[test]
fn checkpoint_keeps_equal_and_later_group_positions() {
    assert_eq!(evicted_prefix(&[8u64, 10, 10, 12, u64::MAX], 10, |position| *position), 1);
    assert_eq!(evicted_prefix(&[8u64, 10, 10, 12, u64::MAX], u64::MAX, |position| *position), 4);
    assert_eq!(evicted_prefix(&[], 10, |position: &u64| *position), 0);
}
