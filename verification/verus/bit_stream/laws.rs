// What a codec over a stream of bits relies on: a read gives back what was written.

use crate::bit_stream::{bit, bits_of, same_value, stream, BitReader, BitWriter};
use crate::word_bits::narrow;
use vstd::prelude::*;

verus! {

/// Two values of any widths read back one after the other. Then no byte is left, and the rest of the last one is clear.
fn what_is_written_reads_back(first: u64, n: u64, second: u64, m: u64)
    requires n <= 64, m <= 64, narrow(first, n as int), narrow(second, m as int),
{
    let mut out = BitWriter::new();
    out.write(first, n);
    out.write(second, m);
    let ghost written = out.written();
    let bytes = out.finish();
    let ghost bits = stream(bytes@);
    proof {
        assert(written.len() == n + m);
        assert forall|k: int| 0 <= k < n + m implies #[trigger] bits[k] == written[k] by {
            assert(bits.take(written.len() as int)[k] == bits[k]);
        }
        assert(bits.subrange(0, n as int) =~= bits_of(first, n as int));
        assert(bits.subrange(n as int, n + m) =~= bits_of(second, m as int));
    }
    let mut input = BitReader::new(bytes.as_slice());
    let a = input.read(n);
    assert(a is Some);
    proof { same_value(a->0, first, n as int); }
    let b = input.read(m);
    assert(b is Some);
    proof { same_value(b->0, second, m as int); }
    let spare = input.has_spare_byte();
    let set = input.has_set_padding();
    assert(a == Some(first) && b == Some(second));
    assert(!spare);
    assert(!set) by {
        assert forall|at: int| n + m <= at < 8 * ((n + m + 7) / 8) implies !#[trigger] bit(bytes@, at) by {
            assert(at < bits.len());
        }
    }
}

}
