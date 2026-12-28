//! Decisions shared by the child and scalar column summaries.

#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ScalarSummary {
    Presence,
    Bytes,
    Number,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn selected(tag: i8, leg: i8) -> bool {
    leg == tag
}

pub(super) open spec fn total(left: i64, right: i64) -> int {
    let sum = left as int + right as int;
    if sum > i64::MAX { i64::MAX as int } else { sum }
}

pub(super) open spec fn summary(physical: bool, extension: bool, bytes: bool) -> ScalarSummary {
    if physical || extension { ScalarSummary::Presence }
    else if bytes { ScalarSummary::Bytes }
    else { ScalarSummary::Number }
}

}

/// Only these statistics store places of other summaries in the file.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (name@ == "list"@ || name@ == "set"@ || name@ == "struct"@),
))]
pub(super) fn names_children(name: &str) -> bool {
    name == "list" || name == "set" || name == "struct"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == selected(tag, leg)))]
pub(super) fn selects_leg(tag: i8, leg: i8) -> bool {
    tag == leg
}

// Each stored count is a checked conversion from a number of present cells.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires left >= 0, right >= 0,
    ensures out as int == total(left, right),
))]
pub(super) fn combined_count(left: i64, right: i64) -> i64 {
    if left > i64::MAX - right { i64::MAX } else { left + right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == summary(physical, extension, bytes)))]
pub(super) fn scalar_summary(physical: bool, extension: bool, bytes: bool) -> ScalarSummary {
    if physical || extension {
        ScalarSummary::Presence
    } else if bytes {
        ScalarSummary::Bytes
    } else {
        ScalarSummary::Number
    }
}
