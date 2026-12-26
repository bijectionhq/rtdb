//! When a page of a global subscription leaves, and what it carries of the witness that came with it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether each of the `named` keys is another one. `kept` counts the set of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named == kept))]
pub(super) fn keys_are_distinct(named: usize, kept: usize) -> bool {
    named == kept
}

/// A page without a change says nothing, so the subscription waits for the next progress instead.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> changes > 0))]
pub(super) fn page_leaves(changes: usize) -> bool {
    changes > 0
}

/// The witness that a page of a peer is judged by. A page whose witness is `missing` is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    missing ==> out is None,
    !missing ==> out == arrived,
))]
pub(super) fn judging_witness<W>(arrived: Option<W>, missing: bool) -> Option<W> {
    if missing { None } else { arrived }
}

/// The witness that a page goes on with. Only another hop gets the one that arrived.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(sent) ==> sent == arrived,
    out is Some <==> forwarded,
))]
pub(super) fn sent_witness<W>(arrived: W, forwarded: bool) -> Option<W> {
    if forwarded { Some(arrived) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_page_goes_on_only_with_the_witness_that_it_was_judged_by() {
        assert_eq!(judging_witness(Some(7), false).and_then(|witness| sent_witness(witness, true)), Some(7));
        assert_eq!(judging_witness(Some(7), true), None);
        assert_eq!(judging_witness(None::<u8>, false), None);
        assert_eq!(sent_witness(7, false), None);
    }
}
