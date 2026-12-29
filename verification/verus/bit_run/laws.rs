// What a column builder relies on when it appends to a bitmap (`rtdb_columnar::builders::FundedBitmapBuilder`).
use crate::bit_run::{bit, cleared, set_flags, set_run, Filled};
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

/// Appended flags read back one for one, contribute their clear count, and leave the tail clear.
pub fn flags_read_back(bytes: &mut [u8], len: usize, flags: &[bool]) -> (clear: usize)
    requires
        len + flags@.len() <= 8 * old(bytes)@.len(), len + flags@.len() <= usize::MAX,
        clear_from(old(bytes)@, len as int),
    ensures
        clear == cleared(flags@),
        final(bytes)@.len() == old(bytes)@.len(),
        clear_from(final(bytes)@, len + flags@.len()),
        forall|at: int| len <= at < len + flags@.len() ==> #[trigger] bit(final(bytes)@, at) == flags@[at - len],
        forall|at: int| 0 <= at < len ==> #[trigger] bit(final(bytes)@, at) == bit(old(bytes)@, at),
{
    set_flags(bytes, len, flags)
}

/// Two runs of set bits fit exactly when their combined length fits, and need no validity bitmap.
pub fn set_bits_need_no_validity(first: usize, second: usize) -> (out: Option<(usize, usize)>)
    ensures
        (out is Some) == (first + second <= usize::MAX),
        out matches Some((len, clear)) ==> len == first + second && clear == 0,
{
    let refuse = || -> (out: ()) { () };
    let filled = match Filled::none().after(first, 0, refuse) {
        Ok(filled) => filled,
        Err(()) => return None,
    };
    match filled.after(second, 0, refuse) {
        Ok(both) => Some((both.len(), both.clear())),
        Err(()) => None,
    }
}

}
