//! Composition laws for the restores of a local writer and the withdrawal of an installation.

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

/// Until the public head is written again, nothing is proved of a private attempt.
proof fn an_unmoved_head_proves_nothing(abandoned: bool, passed: bool, local: bool)
    ensures keepers::proven(abandoned, passed, local, false) is Unknown,
{
}

/// A cancellation is proved only of an abandoned attempt, and the pool of the head alone says of which kind it is.
proof fn a_cancellation_is_of_one_pool(abandoned: bool, passed: bool)
    ensures
        keepers::proven(abandoned, passed, true, true) is CancelledHere <==> abandoned,
        keepers::proven(abandoned, passed, false, true) is CancelledElsewhere <==> abandoned,
        !(keepers::proven(abandoned, passed, false, true) is Older),
{
}

}
