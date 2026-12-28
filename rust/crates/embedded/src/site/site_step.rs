//! Which directory holds a database, and what its creation and its opening pass over.
//!
//! `verification/verus/w32_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A directory without which a database does not open.
pub(super) enum Part {
    Log,
    Images,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The log is named first, since a database that lost it must not get a new one.
pub(super) open spec fn first_missing(log: bool, images: bool) -> Option<Part> {
    if !log { Some(Part::Log) } else if !images { Some(Part::Images) } else { None }
}

/// A site that exists and whose creation is complete.
pub(super) open spec fn finished(exists: bool, creating: bool) -> bool { exists && !creating }

}

/// Whether a path can hold a database. One whose creation was interrupted holds none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> finished(exists, creating)))]
pub(super) fn may_hold(exists: bool, creating: bool) -> bool {
    exists && !creating
}

/// Whether a step of a creation ends it. `expected` is `None` where the step succeeded, and otherwise says whether it failed
/// only because there was nothing left to do.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> expected == Some(false)))]
pub(super) fn must_stop(expected: Option<bool>) -> bool {
    match expected {
        Some(expected) => !expected,
        None => false,
    }
}

/// Whether the images in memory go to one writer. `exclusive` and `shared` count the live holders of each mark.
#[cfg(any(test, feature = "sim", verus_keep_ghost))]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> exclusive == 0 && shared == 0))]
pub(super) fn may_take(exclusive: usize, shared: usize) -> bool {
    exclusive == 0 && shared == 0
}

/// Whether one more reply shares the images in memory. Other replies never keep it out.
#[cfg(any(test, feature = "sim", verus_keep_ghost))]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> exclusive == 0))]
pub(super) fn may_share(exclusive: usize) -> bool {
    exclusive == 0
}

/// What keeps a site from being opened. `log` and `images` say which of its directories are there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == first_missing(log, images),
        out is None <==> log && images,
))]
pub(super) fn missing_part(log: bool, images: bool) -> Option<Part> {
    if !log {
        Some(Part::Log)
    } else if !images {
        Some(Part::Images)
    } else {
        None
    }
}
