//! A witness for one place includes every suffix and excludes adjacent places.

use rtdb_storage_encoding::index_key::{KeyRange, ordered_component, prefix_range};
#[cfg(verus_keep_ghost)]
use crate::cover::{covers, separated};
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::{
    index_key::{below_successor, extends, extension_is_not_before, lies_in, ordered_spec, successor_spec},
    row_key::{is_at, row_key_spec},
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0@ == ordered_spec(place@),
    out.1@ == successor_spec(out.0@),
    separated(seq![out]),
    forall|key: Seq<u8>| #[trigger] covers(seq![out], key) <==> is_at(key, place@),
    forall|key: Seq<u8>| #[trigger] lies_in(out, key) <==> is_at(key, place@),
))]
pub(super) fn place_key_range(place: &[u8]) -> KeyRange {
    let range = prefix_range(ordered_component(place));
    #[cfg(verus_keep_ghost)]
    proof! {
        let head = range.0@;
        assert forall|key: Seq<u8>| #[trigger] lies_in(range, key) <==> is_at(key, place@) by {
            below_successor(key, head);
            if lies_in(range, key) {
                assert(extends(key, head));
                let id = key.skip(head.len() as int);
                assert(key =~= row_key_spec(place@, id)) by {
                    assert forall|j: int| 0 <= j < key.len() implies key[j] == row_key_spec(place@, id)[j] by {
                        if j < head.len() { assert(key[j] == head[j]); }
                    }
                }
            }
            if is_at(key, place@) {
                let id = choose|id: Seq<u8>| key == #[trigger] row_key_spec(place@, id);
                assert forall|j: int| 0 <= j < head.len() implies key[j] == head[j] by {}
                extension_is_not_before(key, head);
            }
        }
        let ranges = seq![range];
        assert(head =~= row_key_spec(place@, Seq::empty()));
        assert(is_at(head, place@));
        assert(lies_in(range, head));
        assert(ranges[0] == range);
        assert(separated(ranges));
        assert forall|key: Seq<u8>| #[trigger] covers(ranges, key) <==> is_at(key, place@) by {
            if covers(ranges, key) {
                let i = choose|i: int| 0 <= i < ranges.len() && lies_in(#[trigger] ranges[i], key);
                assert(i == 0);
            }
            if is_at(key, place@) { assert(lies_in(ranges[0], key)); }
        }
    }
    range
}
