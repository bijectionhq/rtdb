//! Which listed versions belong to a retirement and which must be deleted last.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Placement {
    Older,
    Current,
    DuplicateCurrent,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn selected(in_prefix: bool, exact: bool, fresh: bool) -> Result<bool, ()> {
    if in_prefix && fresh { Ok(exact) } else { Err(()) }
}

pub(super) open spec fn position_for(latest: Option<bool>, has_current: bool) -> Placement {
    if latest != Some(true) { Placement::Older }
    else if has_current { Placement::DuplicateCurrent }
    else { Placement::Current }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires exact ==> in_prefix,
    ensures out == selected(in_prefix, exact, fresh),
))]
pub(super) fn select_target(in_prefix: bool, exact: bool, fresh: bool) -> Result<bool, ()> {
    if !in_prefix || !fresh { return Err(()); }
    Ok(exact)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == position_for(latest, has_current),
))]
pub(super) fn placement(latest: Option<bool>, has_current: bool) -> Placement {
    match latest {
        Some(true) if has_current => Placement::DuplicateCurrent,
        Some(true) => Placement::Current,
        Some(false) | None => Placement::Older,
    }
}
