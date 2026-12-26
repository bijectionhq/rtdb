//! Same-time calculator transitions and the evidence for a resolved row.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn latched(erased: bool, erase: bool) -> bool { erased || erase }

pub open spec fn evidence(behind: bool, whole: bool, parts: u64) -> (bool, bool, u64) {
    (behind, !behind && whole, if behind || whole { 0 } else { parts })
}
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Cohort {
    pub(crate) time: Option<i64>,
    pub(crate) erased: bool,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.time is None, !out.erased,
))]
pub(crate) fn fresh() -> Cohort {
    Cohort { time: None, erased: false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if reset { Some(at) } else { previous },
))]
pub(crate) fn cohort_time(previous: Option<i64>, at: i64, reset: bool) -> Option<i64> {
    if reset { Some(at) } else { previous }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.1 <==> (!held.erased && changed),
        out.0.time == if out.1 { Some(at) } else { held.time },
        out.0.erased == latched(held.erased, erase),
))]
pub(crate) fn advance(held: Cohort, at: i64, changed: bool, erase: bool) -> (Cohort, bool) {
    let reset = reset_calculator(held.erased, changed);
    let time = cohort_time(held.time, at, reset);
    let erased = after_event(held.erased, erase);
    (Cohort { time, erased }, reset)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ordered && length > 0),
))]
pub(crate) fn inspect_exceptions(ordered: bool, length: usize) -> bool {
    ordered && length != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!erased && changed),
))]
pub(crate) fn reset_calculator(erased: bool, changed: bool) -> bool {
    !erased && changed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> latched(erased, erase),
))]
pub(crate) fn after_event(erased: bool, erase: bool) -> bool {
    erased || erase
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if whole { 0 } else { staying },
))]
pub(crate) fn fragment_count(whole: bool, staying: u64) -> u64 {
    if whole { 0 } else { staying }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == evidence(behind, whole, parts),
))]
pub(crate) fn same_time(behind: bool, whole: bool, parts: u64) -> (bool, bool, u64) {
    if behind { (true, false, 0) } else { (false, whole, fragment_count(whole, parts)) }
}
