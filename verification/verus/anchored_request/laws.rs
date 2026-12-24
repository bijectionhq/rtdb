// The anchored form of a canonical request (Lean `RTDB.Writer.AnchoredReceipts`): what `bind_place` writes,
// `split_anchor` reads back.
use crate::placed::{anchored, bind, layout, split, split_place};
use vstd::prelude::*;

verus! {

/// A request bound to a place splits back into that place and its encoding.
pub fn a_bound_request_names_its_place(tag: &[u8], place: [u8; 4], payload: &[u8])
    requires tag@.len() + 4 + payload@.len() <= usize::MAX,
{
    let bytes = bind(tag, place, payload);
    let found = split_place(tag, bytes.as_slice());
    proof {
        assert(bytes@.subrange(0, tag@.len() as int) =~= tag@);
        assert(anchored(tag@, bytes@));
        assert(bytes@.subrange(tag@.len() as int, (tag@.len() + 4) as int) =~= place@);
        assert(bytes@.subrange((tag@.len() + 4) as int, bytes@.len() as int) =~= payload@);
        assert(split(tag@, bytes@) == Some((place@, payload@)));
    }
    assert(found matches Some(read) && read.0@ == place@ && read.1@ == payload@);
}

/// A request whose first byte is not the tag's is at Home.
pub fn another_first_byte_is_at_home(tag: &[u8], bytes: &[u8])
    requires tag@.len() > 0, bytes@.len() > 0, tag@[0] != bytes@[0],
{
    let found = split_place(tag, bytes);
    proof {
        if anchored(tag@, bytes@) {
            assert(bytes@.subrange(0, tag@.len() as int)[0] == bytes@[0]);
        }
    }
    assert(found is None);
}

}
