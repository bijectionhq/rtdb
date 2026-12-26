//! What a seek does with the id of a row, and what a reader of labels does with the label of a batch.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Asked {
    Row,
    /// The range leaves the row out.
    Outside,
    /// The id has no place among the keys of the range, so nobody can say that the range leaves it out.
    Unordered,
}

/// `inside` says that the range holds the id, and `ordered` that the order of the keys places it. No row is passed over
/// without an order that says so.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    inside == (out is Row),
    out is Outside ==> ordered,
    (out is Outside) == (!inside && ordered),
    (out is Unordered) == (!inside && !ordered),
))]
pub(super) const fn asked(inside: bool, ordered: bool) -> Asked {
    if inside { Asked::Row } else if ordered { Asked::Outside } else { Asked::Unordered }
}

/// Whether a batch with one label concerns a reader. An `unknown` label may be any, so it concerns whoever reads one at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out ==> !(unknown && reads_some) && (!unknown ==> !reads_it),
    out ==> reads_some || reads_it,
    unknown ==> out == reads_some,
    !unknown ==> out == reads_it,
))]
pub(super) const fn concerns(unknown: bool, reads_some: bool, reads_it: bool) -> bool {
    if unknown { reads_some } else { reads_it }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_unknown_label_keeps_every_nonempty_scope_and_an_unordered_miss_is_no_exclusion() {
    assert_eq!(asked(true, false), Asked::Row);
    assert_eq!(asked(false, false), Asked::Unordered);
    assert_eq!(asked(false, true), Asked::Outside);
    assert!(concerns(true, true, false));
    assert!(!concerns(false, true, false));
    assert!(!concerns(true, false, false));
    assert!(concerns(false, true, true));
}
