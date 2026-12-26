//! What an IID filter may take for granted of the halves that it marks.

use crate::{filter_frame, filter_step, packed_bits::PackedBits};
use vstd::{bytes::spec_u64_from_le_bytes, prelude::*};

verus! {

spec fn whole_of(halves: (u64, u64)) -> int {
    halves.0 as int + (u64::MAX as int + 1) * halves.1
}

/// The loaded words represent exactly the two little-endian fields used to mark the filter.
fn halves_of_a_stored_iid(id: &[u8; 16]) {
    let words = filter_step::halves(id);
    let ghost stated = (spec_u64_from_le_bytes(id@.take(8)), spec_u64_from_le_bytes(id@.skip(8)));
    proof {
        any_two_halves_are_of_a_number(words);
        assert(whole_of(stated) == whole_of(words));
        halves_tell_every_number_apart(stated, words);
    }
    assert(words == stated);
}

fn allocated_and_stated_bits_agree(entries: usize) {
    let bits = filter_frame::bits_for(entries);
    let marks = PackedBits::new(bits as usize);
    let stated = filter_frame::stated_bits(&marks);
    assert(stated == bits);
}

/// Two IIDs with the same halves are one IID, so a filter mixes no two of them up before it hashes.
proof fn halves_tell_every_number_apart(one: (u64, u64), other: (u64, u64))
    requires whole_of(one) == whole_of(other),
    ensures one == other,
{
    assert(one.1 == other.1);
    assert(one.0 == other.0);
}

/// Any two halves are those of some IID.
proof fn any_two_halves_are_of_a_number(halves: (u64, u64))
    ensures 0 <= whole_of(halves) <= u128::MAX,
{
}

}
