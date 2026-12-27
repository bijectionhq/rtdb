//! What a step meter shows once a step is over, and what it goes on counting with.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The value of the step that ended. A step that no poll closed in time has the empty one.
pub open spec fn shown_after<T>(carries: bool, counted: T, empty: T) -> T { if carries { counted } else { empty } }

/// The value that the next step starts from. Only a meter that `keeps` takes a skipped step's count along.
pub open spec fn held_after<T>(carries: bool, keeps: bool, counted: T, empty: T) -> T {
    if keeps && !carries { counted } else { empty }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == shown_after(carries, counted, empty)))]
pub(super) fn ended<T>(carries: bool, counted: T, empty: T) -> T {
    if carries { counted } else { empty }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == held_after(carries, keeps, counted, empty)))]
pub(super) fn going_on<T>(carries: bool, keeps: bool, counted: T, empty: T) -> T {
    if carries || !keeps { empty } else { counted }
}

/// A reader of steps gets the last whole step, and any other reader the total.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if step { previous } else { total }))]
pub(super) fn reading<T>(step: bool, previous: T, total: T) -> T {
    if step { previous } else { total }
}
