// What a page of a series relies on: a group of codes reads back as it was packed.

use crate::bit_lanes::{bit, bits_of, eight, stream, Carry};
use crate::word_bits::{narrow, one, same_value};
use vstd::prelude::*;

verus! {

/// BIT-LANES-1: eight values that fit the width read back.
fn what_is_packed_reads_back(values: &[u64; 8], width: usize)
    requires 1 <= width <= 64, forall|i: int| 0 <= i < 8 ==> narrow(#[trigger] values@[i], width as int),
{
    let mut bytes: Vec<u8> = Vec::new();
    let mut carry = Carry::new();
    let mut i = 0usize;
    proof { assert(stream(bytes@) =~= Seq::<bool>::empty()); }
    while i < 8
        invariant
            i <= 8, 1 <= width <= 64, carry.well(), carry.written(bytes@).len() == i * width,
            forall|j: int, k: int| 0 <= j < i && 0 <= k < width
                ==> carry.written(bytes@)[j * width + k] == #[trigger] one(values@[j], k),
        decreases 8 - i,
    {
        let ghost before = carry.written(bytes@);
        carry.push(&mut bytes, values[i], width as u32);
        proof {
            let after = carry.written(bytes@);
            assert(after == before + bits_of(values@[i as int], width as int));
            assert((i + 1) * width == i * width + width) by (nonlinear_arith);
            assert forall|j: int, k: int| 0 <= j < i + 1 && 0 <= k < width
                implies after[j * width + k] == #[trigger] one(values@[j], k) by {
                if j < i {
                    assert(0 <= j * width + k < i * width) by (nonlinear_arith)
                        requires 0 <= j, j + 1 <= i, 0 <= k < width;
                    assert(after[j * width + k] == before[j * width + k]);
                } else {
                    assert(after[i * width + k] == bits_of(values@[i as int], width as int)[k]);
                }
            }
        }
        i += 1;
    }
    let ghost written = carry.written(bytes@);
    carry.finish(&mut bytes);
    let read = eight(bytes.as_slice(), width);
    proof {
        assert forall|lane: int| 0 <= lane < 8 implies #[trigger] read@[lane] == values@[lane] by {
            assert forall|k: int| 0 <= k < width implies one(read@[lane], k) == one(values@[lane], k) by {
                let at = lane * width + k;
                assert(0 <= at < 8 * width) by (nonlinear_arith)
                    requires 0 <= lane, lane <= 7, 0 <= k < width, at == lane * width + k;
                assert(stream(bytes@).take(written.len() as int)[at] == written[at]);
                assert(bit(bytes@, at) == written[at]);
            }
            same_value(read@[lane], values@[lane], width as int);
        }
        assert(read@ =~= values@);
    }
}

}
