//! Where a keyed lane starts in a database that is born on the history of another one.
//!
//! The child cannot name one change of its parent. A lane that owes some of them starts where it stood, so the line tells it
//! what it lost. A lane that owes none starts at the birth. The Verus area `lane_birth` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The version after which a lane that stood after `stands` goes on.
pub open spec fn goes_on_after(stands: int, passed: Option<u64>) -> int {
    match passed {
        Some(through) => if stands < through { through as int } else { stands },
        None => stands,
    }
}

}

/// The version through which a lane passes everything at a birth, or `None` where it stays. `waits` says that a wake of the
/// lane is pending: without one it owes nothing.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(passed => ensures
    waits ==> forall|stands: int| #[trigger] goes_on_after(stands, passed) == stands,
    !waits ==> forall|stands: int| #[trigger] goes_on_after(stands, passed) >= birth,
    !waits ==> forall|stands: int| stands <= birth ==> #[trigger] goes_on_after(stands, passed) == birth,
))]
pub fn passed_at_birth(waits: bool, birth: u64) -> Option<u64> {
    if waits { None } else { Some(birth) }
}
