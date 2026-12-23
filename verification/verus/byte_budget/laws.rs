use crate::overdraft::repaid;
use vstd::prelude::*;

verus! {

/// An overdraft holds `funded` bytes of its parent's room and `beyond` bytes more. A release of `bytes` leaves exactly the rest
/// of both, and the parent gets back no byte that it did not give.
fn the_parent_gets_back_what_it_gave(funded: usize, beyond: usize, bytes: usize) -> (out: (usize, usize))
    requires bytes <= funded + beyond,
    ensures
        out.0 <= funded, out.1 <= beyond,
        out.0 + out.1 == funded + beyond - bytes,
{
    let paid = repaid(beyond, bytes);
    (funded - (bytes - paid), beyond - paid)
}

}
