//! What a join charges to its budget as it grows.
//!
//! `verification/verus/w39_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What is still to be charged for a join that holds `peak` bytes at most, after `charged`. `None` where the charge covers it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> peak <= charged,
    out matches Some(more) ==> charged + more == peak,
))]
pub(super) fn uncharged(peak: u64, charged: u64) -> Option<u64> {
    if peak > charged { Some(peak - charged) } else { None }
}

#[cfg(test)]
mod tests {
    use super::uncharged;

    #[test]
    fn a_join_charges_what_it_grew_by_and_nothing_twice() {
        assert_eq!((uncharged(9, 4), uncharged(4, 4), uncharged(3, 4)), (Some(5), None, None));
    }
}
