//! What the classes of its sources make of a gated arm. `verification/verus/firing_class` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The authority's class of one recorded source under its one observation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: keyed_wake
pub enum SourceClass {
    Live,
    Retire,
    Withhold,
}

/// What the predecessor alone says about a source. Only Recorded consumes an authority decision.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: keyed_wake
pub(super) enum SourceFact {
    MaskedOrAbsent,
    Owner,
    Recorded,
    Busy,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: keyed_wake = RTDB.Writer.KeyedWake.assignedClass
pub(super) open spec fn assigned_class_spec(fact: SourceFact, next: Option<SourceClass>) -> Option<SourceClass> {
    match fact {
        SourceFact::Recorded => next,
        SourceFact::Owner => Some(SourceClass::Live),
        SourceFact::MaskedOrAbsent => Some(SourceClass::Retire),
        SourceFact::Busy => Some(SourceClass::Withhold),
    }
}

// lean-link: keyed_wake = RTDB.Writer.KeyedWake.retiredSource
pub(super) open spec fn retired_source_spec<T>(source: T, decision: SourceClass) -> Option<T> {
    match decision {
        SourceClass::Withhold => None,
        SourceClass::Live => None,
        SourceClass::Retire => Some(source),
    }
}

}

/// Assign exactly the next observation to a recorded event. A missing decision advances nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == assigned_class_spec(fact, if *old(at) < decisions@.len() {
            Some(decisions@[*old(at) as int])
        } else { None }),
        *final(at) == if fact is Recorded && *old(at) < decisions@.len() { *old(at) + 1 } else { *old(at) as int },
))]
pub(super) fn assigned_class(fact: SourceFact, decisions: &[SourceClass], at: &mut usize) -> Option<SourceClass> {
    match fact {
        SourceFact::MaskedOrAbsent => Some(SourceClass::Retire),
        SourceFact::Owner => Some(SourceClass::Live),
        SourceFact::Busy => Some(SourceClass::Withhold),
        SourceFact::Recorded => {
            if *at >= decisions.len() { return None; }
            let decision = decisions[*at];
            *at += 1;
            Some(decision)
        }
    }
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
        out == retired_source_spec(source, class),
        out is Some <==> class is Retire,
        out matches Some(kept) ==> kept == source,
))]
pub(super) fn retired_source<T>(source: T, class: SourceClass) -> Option<T> {
    match class {
        SourceClass::Retire => Some(source),
        SourceClass::Live | SourceClass::Withhold => None,
    }
}
