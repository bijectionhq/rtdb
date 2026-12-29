//! IPC alignment padding and its prefix when the gap shrinks.

use crate::lib_w42_step::prefix;
use vstd::prelude::*;

verus! {

/// Asking for a shorter gap from an existing pad yields the original zero prefix.
proof fn shorter_padding(zeros: Seq<u8>, gap: usize, shorter: usize)
    requires shorter <= gap, gap <= zeros.len(),
    ensures prefix(prefix(zeros, gap), shorter) == prefix(zeros, shorter),
{
    assert(prefix(prefix(zeros, gap), shorter) =~= prefix(zeros, shorter));
}

}
