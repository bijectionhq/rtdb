use crate::readback;
use vstd::prelude::*;

verus! {
fn full() {
    let count = 0x4000_0000_0000_0000u64;
    let last = 0xbfff_ffff_ffff_ffffu64;
    let fits = readback::valid_count(count);
    let oversize = readback::valid_count(count + 1);
    let final_page = readback::child(last, true, count);
    let unissued = readback::child(last, true, count - 1);
    let inherited = readback::child(last, false, 0);
    assert(fits && !oversize && final_page && !unissued && inherited);
}

// A top reference and a dependency can never address the same slot,
// even when the publication cut is too large to recover from its name.
fn distinct(through: u64, local: bool, next: u64) {
    let seq = readback::sequence(through);
    let child = readback::child(seq, local, next);
    let fresh = readback::fresh(seq, local, 0, next);
    assert(!child && !fresh);
}

// Local names partition into old and newly allocated slots. An
// inherited dependency can be readable but is never a fresh write.
fn delta(seq: u64, local: bool, base: u64, next: u64) {
    let before = readback::child(seq, local, base);
    let after = readback::child(seq, local, next);
    let fresh = readback::fresh(seq, local, base, next);
    assert(fresh == (after && !before));
    assert(!local ==> (!fresh && (before == after)));
    if base <= next {
        assert(after == (before || fresh));
        assert(!(before && fresh));
    }
}

// Composing successive intervals charges each fresh name just once.
fn partition(seq: u64, local: bool, base: u64, middle: u64, next: u64)
    requires base <= middle <= next,
{
    let first = readback::fresh(seq, local, base, middle);
    let second = readback::fresh(seq, local, middle, next);
    let both = readback::fresh(seq, local, base, next);
    assert(both == (first || second));
    assert(!(first && second));
}
}
