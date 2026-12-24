// The writer of a stored batch and its reader agree on the frames.

use crate::field::a_part_is_taken;
use crate::fragment::{frame_end, length_prefix};
use crate::frames::{a_big_endian_number_has_one_form, be_bytes, frame_in, frame_length};
use vstd::prelude::*;

verus! {

/// BATCH-FRAGMENT-1: a frame behind its written length is read back whole, and the bytes behind it begin the next one.
fn a_written_length_is_read(bytes: &[u8], length: usize, frame: Ghost<Seq<u8>>, behind: Ghost<Seq<u8>>)
    requires
        frame@.len() == length,
        bytes@ == be_bytes((length / 0x1_0000_0000) as u32) + be_bytes((length % 0x1_0000_0000) as u32) + frame@ + behind@,
{
    let prefix = length_prefix(length);
    proof {
        let high = (length / 0x1_0000_0000) as u32;
        let low = (length % 0x1_0000_0000) as u32;
        assert(high * 0x1_0000_0000 + low == length);
        a_big_endian_number_has_one_form(high);
        a_big_endian_number_has_one_form(low);
        let at_frame = frame@ + behind@;
        let at_low = be_bytes(low) + at_frame;
        assert(bytes@ =~= be_bytes(high) + at_low);
        a_part_is_taken(frame@, behind@);
        a_part_is_taken(be_bytes(low), at_frame);
        a_part_is_taken(be_bytes(high), at_low);
        assert(frame_in(bytes@) == Some((frame@, behind@)));
        assert(bytes@.take(8) =~= prefix@);
    }
    let read = frame_length(bytes);
    assert(read == Some(length));
}

/// BATCH-FRAGMENT-2: the frames of a batch follow one another from its first row to its last. None is empty, none has more
/// rows than allowed, and a row that begins a new schema begins a frame.
fn every_row_is_in_one_frame(begins: &[bool], most: usize)
    requires 0 < most,
{
    let ghost mut cuts: Seq<int> = seq![0int];
    let mut start = 0usize;
    while start < begins.len()
        invariant
            0 < most, start <= begins@.len(), cuts.len() > 0, cuts[0] == 0, cuts[cuts.len() - 1] == start,
            forall|i: int| 0 <= i < cuts.len() - 1 ==> 0 < #[trigger] cuts[i + 1] - cuts[i] <= most,
            forall|i: int, row: int| 0 <= i < cuts.len() - 1 && #[trigger] cuts[i] < row < cuts[i + 1]
                ==> !#[trigger] begins@[row],
        decreases begins@.len() - start,
    {
        let end = frame_end(begins, start, most);
        proof {
            let before = cuts;
            cuts = before.push(end as int);
            assert forall|i: int| 0 <= i < cuts.len() - 1 implies 0 < #[trigger] cuts[i + 1] - cuts[i] <= most by {
                if i < before.len() - 1 { assert(cuts[i + 1] == before[i + 1] && cuts[i] == before[i]); }
            }
            assert forall|i: int, row: int| 0 <= i < cuts.len() - 1 && #[trigger] cuts[i] < row < cuts[i + 1]
                implies !#[trigger] begins@[row] by {
                if i < before.len() - 1 { assert(cuts[i + 1] == before[i + 1] && cuts[i] == before[i]); }
            }
        }
        start = end;
    }
    assert(cuts[cuts.len() - 1] == begins@.len());
}

}
