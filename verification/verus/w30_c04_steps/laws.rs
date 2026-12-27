//! Composition laws for the restores of a local writer and the withdrawal of an installation.

use crate::recovery_step as recovery;
use vstd::prelude::*;

verus! {

/// A rewind goes on after the head that it displaced, so no position is given twice.
proof fn a_rewind_goes_past_the_displaced_head(cap: u64, source: u64, marker: u64, successor: bool)
    requires recovery::restoration(cap, source, Some((marker, successor))) == recovery::Restored::Rewound(marker),
    ensures source < marker, cap != source, successor,
{
}

/// One history cannot both stand and be rewound.
proof fn an_unchanged_history_has_no_rewind(cap: u64, source: u64, marker: u64, successor: bool)
    requires recovery::restoration(cap, source, None) is Unchanged,
    ensures recovery::restoration(cap, source, Some((marker, successor))) is Refused,
{
}



}
