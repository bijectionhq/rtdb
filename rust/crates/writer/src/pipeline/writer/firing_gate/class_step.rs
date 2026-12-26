//! What the classes of its sources make of a gated arm. `verification/verus/firing_class` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The authority's class of one recorded source under its one observation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SourceClass {
    Live,
    Retire,
    Withhold,
}

/// The class of an arm that consumes all these sources. One that is withheld withholds the arm, so nothing is retired before
/// every source is known. The arm is live only if each of them is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Withhold <==> exists|i: int| 0 <= i < classes@.len() && (#[trigger] classes@[i]) is Withhold,
    out is Live <==> forall|i: int| 0 <= i < classes@.len() ==> (#[trigger] classes@[i]) is Live,
))]
pub(super) fn arm_class(classes: &[SourceClass]) -> SourceClass {
    let mut arm = SourceClass::Live;
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= classes@.len(),
            !(arm is Withhold),
            forall|i: int| 0 <= i < at ==> !((#[trigger] classes@[i]) is Withhold),
            arm is Live ==> forall|i: int| 0 <= i < at ==> (#[trigger] classes@[i]) is Live,
            arm is Retire ==> exists|i: int| 0 <= i < at && (#[trigger] classes@[i]) is Retire,
        decreases classes@.len() - at,
    ))]
    while at < classes.len() {
        match classes[at] {
            SourceClass::Live => {}
            SourceClass::Withhold => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(classes@[at as int] is Withhold); }
                return SourceClass::Withhold;
            }
            SourceClass::Retire => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(classes@[at as int] is Retire); }
                arm = SourceClass::Retire;
            }
        }
        at += 1;
    }
    arm
}

/// Reject both missing decisions and decisions without a recorded source.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (decided == recorded)))]
pub(super) fn complete(decided: usize, recorded: usize) -> bool {
    decided == recorded
}

/// Within a retiring arm, keep the exact source whose class calls for retirement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> class is Retire,
        out matches Some(kept) ==> kept == source,
))]
pub(super) fn retired_source<T>(source: T, class: SourceClass) -> Option<T> {
    match class {
        SourceClass::Retire => Some(source),
        SourceClass::Live | SourceClass::Withhold => None,
    }
}
