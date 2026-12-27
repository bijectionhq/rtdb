//! What a scope permits the planner to read and when a spatial traversal opens sections.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_typed_model::read::reader_reach::ScopeReach;
#[cfg(verus_keep_ghost)]
use rtdb_typed_model::read::reader_reach::may_see;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Scan {
    Region,
    Distance,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn filtered(reach: ScopeReach) -> bool {
    !may_see(reach, false)
}

pub(super) open spec fn clear_fields(reach: ScopeReach) -> bool {
    may_see(reach, true)
}

pub(super) open spec fn finishes_early(recorded: bool, reach: ScopeReach) -> bool {
    recorded && reach is Nothing
}

pub(super) open spec fn opens_sections(spans: usize) -> bool {
    spans > 0
}
}

/// Whether rows need filtering and whether the reader can see fields in the clear.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (filtered(reach), clear_fields(reach)),
))]
pub(super) fn access_flags(reach: ScopeReach) -> (bool, bool) {
    match reach {
        ScopeReach::Every => (false, true),
        ScopeReach::Labelled => (true, true),
        ScopeReach::Nothing => (true, false),
    }
}

/// A hidden replay must finish at its own recorded cut without seeking any section.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_some() <==> finishes_early(recorded.is_some(), reach),
    out.is_some() ==> out == recorded,
))]
pub(super) fn empty_replay<C>(recorded: Option<C>, reach: ScopeReach) -> Option<C> {
    match reach {
        ScopeReach::Nothing => recorded,
        ScopeReach::Every | ScopeReach::Labelled => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_some() <==> opens_sections(spans),
    out == Some(Scan::Region) <==> spans > 0 && region,
    out == Some(Scan::Distance) <==> spans > 0 && !region,
))]
pub(super) fn spatial_scan(spans: usize, region: bool) -> Option<Scan> {
    if spans == 0 {
        None
    } else if region {
        Some(Scan::Region)
    } else {
        Some(Scan::Distance)
    }
}
