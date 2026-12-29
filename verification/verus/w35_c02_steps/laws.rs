//! Writer expiry indexes.

use crate::expiry_w35_step;
use vstd::prelude::*;

verus! {

/// A flush moves rows out of memory, and the index still counts as one with rows.
proof fn a_flush_hides_no_index(live: bool, flushed: bool, tries: bool)
    requires expiry_w35_step::stored(live, flushed, tries),
    ensures expiry_w35_step::stored(false, true, tries),
{
}

}
