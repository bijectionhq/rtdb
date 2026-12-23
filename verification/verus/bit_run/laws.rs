// What a column builder relies on when it appends to a bitmap (`rtdb_columnar::builders::FundedBitmapBuilder`).
use crate::bit_run::{bit, set_flags, set_run, Filled};
use vstd::prelude::*;

verus! {

/// Bits past the last appended one are clear.
pub open spec fn clear_from(bytes: Seq<u8>, from: int) -> bool {
    forall|at: int| from <= at < 8 * bytes.len() ==> !#[trigger] bit(bytes, at)
}

/// An appended run reads back as set, what was there stays, and the space past the run is still clear.
pub fn a_run_reads_back(bytes: &mut [u8], len: usize, count: usize)
    requires
        len + count <= 8 * old(bytes)@.len(), len + count <= usize::MAX, clear_from(old(bytes)@, len as int),
    ensures
        final(bytes)@.len() == old(bytes)@.len(),
        clear_from(final(bytes)@, len + count),
        forall|at: int| len <= at < len + count ==> #[trigger] bit(final(bytes)@, at),
        forall|at: int| 0 <= at < len ==> #[trigger] bit(final(bytes)@, at) == bit(old(bytes)@, at),
{
    set_run(bytes, len, len + count);
}

/// Appended flags read back one for one, and the space past them is still clear.
pub fn flags_read_back(bytes: &mut [u8], len: usize, flags: &[bool])
    requires
        len + flags@.len() <= 8 * old(bytes)@.len(), len + flags@.len() <= usize::MAX,
        clear_from(old(bytes)@, len as int),
    ensures
        final(bytes)@.len() == old(bytes)@.len(),
        clear_from(final(bytes)@, len + flags@.len()),
        forall|at: int| len <= at < len + flags@.len() ==> #[trigger] bit(final(bytes)@, at) == flags@[at - len],
        forall|at: int| 0 <= at < len ==> #[trigger] bit(final(bytes)@, at) == bit(old(bytes)@, at),
{
    let _ = set_flags(bytes, len, flags);
}

/// A builder that only ever appended set bits counts no clear one, so its column needs no validity bitmap.
pub fn set_bits_need_no_validity(first: usize, second: usize)
    requires first + second <= usize::MAX,
{
    let refuse = || -> (out: ()) { () };
    if let Ok(filled) = Filled::none().after(first, 0, refuse) {
        if let Ok(filled) = filled.after(second, 0, refuse) {
            let clear = filled.clear();
            let len = filled.len();
            assert(clear == 0 && len == first + second);
        }
    }
}

}
