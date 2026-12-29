//! Cold-head admission and move fencing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Refusal {
    WrongDatabase,
    NoWriter,
    Gone,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Floor<W> {
    InForce,
    Project(W),
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: retention_holds = RTDB.Writer.RetentionHolds.rootFor
pub(crate) open spec fn admit_root_spec(named: [u8; 16], requested: [u8; 16]) -> bool {
    named == requested
}

pub(crate) open spec fn permitted<W>(moving: bool, witnessed: W) -> Floor<W> {
    if moving { Floor::InForce } else { Floor::Project(witnessed) }
}
}

/// Only a root of the requested database may supply the cold image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if admit_root_spec(named, requested) { Ok(root) } else { Err(Refusal::WrongDatabase) },
))]
pub(crate) fn admit_root<T>(named: [u8; 16], requested: [u8; 16], root: T) -> Result<T, Refusal> {
    if named == requested {
        #[cfg(verus_keep_ghost)]
        proof! { assert(named =~= requested); }
        Ok(root)
    } else {
        Err(Refusal::WrongDatabase)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match image { Some(value) => Ok(value), None => Err(Refusal::NoWriter) },
))]
pub(crate) fn cold_image<T>(image: Option<T>) -> Result<T, Refusal> {
    match image { None => Err(Refusal::NoWriter), Some(value) => Ok(value) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == permitted(moving, witnessed),
))]
pub(crate) fn floor<W>(moving: bool, witnessed: W) -> Floor<W> {
    if !moving { Floor::Project(witnessed) } else { Floor::InForce }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(witnessed),
))]
pub(crate) fn projection_witness<W>(witnessed: W) -> Option<W> {
    Some(witnessed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match live {
        None => Err(Refusal::Gone),
        Some((fence, moving)) => Ok((fence, permitted(moving, witnessed))),
    },
))]
pub(crate) fn live_floor<F, W>(live: Option<(F, bool)>, witnessed: W) -> Result<(F, Floor<W>), Refusal> {
    match live {
        None => Err(Refusal::Gone),
        Some((fence, moving)) => Ok((fence, floor(moving, witnessed))),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        raised.is_some() ==> Some(out) == raised,
        raised.is_none() ==> out == (0u64, None),
))]
pub(crate) fn in_force(raised: Option<(u64, Option<i64>)>) -> (u64, Option<i64>) {
    match raised {
        Some(boundary) => boundary,
        None => (0, None),
    }
}

#[test]
fn a_foreign_root_is_refused_before_image_lookup() {
    let named = [0; 16];
    let mut other = named;
    other[15] = 1;
    assert!(matches!(admit_root(named, named, 42), Ok(42)));
    assert!(matches!(admit_root(named, other, 42), Err(Refusal::WrongDatabase)));
}
