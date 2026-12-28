//! Keeper wait expiry and IPC alignment padding.

use crate::lib_w42_step::prefix;
use crate::logkeeper_logs_w42_step::has_time;
use vstd::prelude::*;

verus! {

/// Once a read has reached its bound, a later observation cannot rejoin it.
proof fn expiry_is_final(remaining: u128, later: u128)
    requires later <= remaining, !has_time(remaining),
    ensures !has_time(later),
{
}

/// Asking for a shorter gap from an existing pad yields the original zero prefix.
proof fn shorter_padding(zeros: Seq<u8>, gap: usize, shorter: usize)
    requires shorter <= gap, gap <= zeros.len(),
    ensures prefix(prefix(zeros, gap), shorter) == prefix(zeros, shorter),
{
    assert(prefix(prefix(zeros, gap), shorter) =~= prefix(zeros, shorter));
}

}
