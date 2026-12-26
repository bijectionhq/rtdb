//! Composition laws for the decisions used by the six production callers.

use vstd::prelude::*;

verus! {






/// The first put of a place is the same in whatever order two puts are read.
proof fn the_first_put_ignores_the_order_of_rows(one: i64, other: i64)
    requires one != other,
    ensures selection_step::older(Some(one), other) <==> !selection_step::older(Some(other), one),
{
}

/// A receipt that is taken names an operation of the arm.
proof fn a_named_place_is_in_the_arm(ordinal: u32, count: usize)
    ensures
        recorded_step::place_in(ordinal, count) matches Ok(place) ==> place < count,
        count == 0 ==> recorded_step::place_in(ordinal, count) is Err,
{
}

/// The envelope that a drawn key is stored in opens under the same format.
proof fn a_written_envelope_is_read(format: Seq<u8>, ciphertext: Seq<u8>)
    requires ciphertext.len() > 0,
    ensures pool_keys_step::enveloped(format + ciphertext, format),
{
    let wrapped = format + ciphertext;
    assert forall|i: int| 0 <= i < format.len() implies #[trigger] wrapped[i] == format[i] by {}
}

/// The openings of a batch begin where those of the batch before it end, so none is left out and none is read twice.
proof fn successive_batches_share_one_boundary(start: u64, previous: u64, middle: u64, last: u64)
    requires
        start <= previous <= middle <= last,
        last - start <= usize::MAX,
    ensures
        seal_pack_step::span(start, previous, middle) is Some,
        seal_pack_step::span(start, middle, last) is Some,
        seal_pack_step::span(start, previous, middle).unwrap().1 == seal_pack_step::span(start, middle, last).unwrap().0,
{
}

/// A pack that the writer admits, with a birth only at the base, is one whose segment the reader admits.
proof fn an_admitted_pack_is_based(frames: u64, openings: usize, most: u64, first: u64, base: u64, birth: bool)
    requires
        seal_pack_step::packs(frames, openings, most, first, base),
        birth ==> base == first,
    ensures seal_pack_step::based(birth, base, first), openings > 0,
{
}

}
