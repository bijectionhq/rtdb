//! What a mark that is read again says to the drain that wrote it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether what stands is what this drain wrote. `compared` is the comparison with it, and `None` where nothing stands or what
/// stands cannot be read. That proves nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (compared == Some(true))))]
// lean-link: control_words = RTDB.Cell.Settlement.ownsDrain
pub(super) fn is_own(compared: Option<bool>) -> bool {
    match compared { Some(same) => same, None => false }
}

#[cfg(test)]
#[test]
fn a_missing_mark_and_an_unreadable_stamp_prove_nothing() {
    assert!(is_own(Some(true)) && !is_own(Some(false)) && !is_own(None));
}
