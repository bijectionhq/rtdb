//! Writer expiry indexes.

use crate::expiry_w35_step;
use vstd::prelude::*;

verus! {

fn any_single_source_keeps_the_index() {
    let live = expiry_w35_step::holds_rows(true, false, false);
    let flushed = expiry_w35_step::holds_rows(false, true, false);
    let tries = expiry_w35_step::holds_rows(false, false, true);
    assert(live && flushed && tries);
}

/// A flush moves rows out of memory, and the index still counts as one with rows.
proof fn a_flush_hides_no_index(live: bool, flushed: bool, tries: bool)
    requires expiry_w35_step::stored(live, flushed, tries),
    ensures expiry_w35_step::stored(false, true, tries),
{
}

}
