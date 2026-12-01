#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/index/src/branches/store/watch/key_index.rs"]
mod key_index;
#[path = "../../../rust/crates/index/src/branches/store/watch/positions.rs"]
mod positions;

use key_index::{KeyPositions, apply_group, key_set, ordered, positions_at, record};
use positions::LaterPositions;
use vstd::prelude::*;

verus! {

fn retiring_a_group_leaves_later_touches_and_other_keys<S: LaterPositions>(
    map: &mut impl KeyPositions<S>, a: &[u8], b: &[u8], other: &[u8],
)
    requires
        ordered(old(map).entries()),
        other@ != a@,
        other@ != b@,
{
    record(map, other, 10);
    let ghost outside = positions_at(map.entries(), other@);
    apply_group(map, vec![a, b, a].into_iter(), 10, true);
    let later = vec![a, b];
    let retire = vec![a, a, b];
    proof {
        let bytes = |key: &[u8]| key@;
        later@.map_values(bytes).to_set_ensures();
        retire@.map_values(bytes).to_set_ensures();
        assert(later@.map_values(bytes)[0] == a@ && later@.map_values(bytes)[1] == b@);
        assert(retire@.map_values(bytes)[0] == a@ && retire@.map_values(bytes)[2] == b@);
        assert(key_set(later@).contains(a@) && key_set(later@).contains(b@));
        assert(key_set(retire@).contains(a@) && key_set(retire@).contains(b@));
    }
    apply_group(map, later.into_iter(), 12, true);
    apply_group(map, retire.into_iter(), 10, false);
    assert(positions_at(map.entries(), a@).contains(12));
    assert(positions_at(map.entries(), b@).contains(12));
    assert(!positions_at(map.entries(), a@).contains(10));
    assert(!positions_at(map.entries(), b@).contains(10));
    assert(positions_at(map.entries(), other@) == outside);
}

}
