//! Exact catalog admissions that select the placed runtime.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Carry { Folded, Versioned, Other }

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn format_of(name: Seq<char>) -> Carry {
    if name == "rtdb.fold.CarriesFolded"@ { Carry::Folded }
    else if name == "rtdb.fold.VersionedCarries"@ { Carry::Versioned }
    else { Carry::Other }
}

pub(super) open spec fn carries(name: Seq<char>) -> bool {
    name == "rtdb.fold.CarriesFolded"@ || name == "rtdb.fold.VersionedCarries"@
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (family@ == expected@),
))]
pub(super) fn same_name(family: &str, expected: &str) -> bool {
    family == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "rtdb.fold.CarriesFolded"@,
))]
pub(super) fn folded_name() -> &'static str {
    "rtdb.fold.CarriesFolded"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "rtdb.fold.VersionedCarries"@,
))]
pub(super) fn versioned_name() -> &'static str {
    "rtdb.fold.VersionedCarries"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (family@ == "rtdb.fold.CarriesFolded"@),
))]
pub(super) fn folded(family: &str) -> bool {
    same_name(family, folded_name())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (family@ == "rtdb.fold.VersionedCarries"@),
))]
pub(super) fn versioned(family: &str) -> bool {
    same_name(family, versioned_name())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == format_of(family@),
))]
pub(super) fn carry_format(family: &str) -> Carry {
    if folded(family) { Carry::Folded }
    else if versioned(family) { Carry::Versioned }
    else { Carry::Other }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (format != Carry::Other),
))]
pub(super) fn selects(format: Carry) -> bool {
    match format {
        Carry::Folded | Carry::Versioned => true,
        Carry::Other => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == carries(family@),
))]
pub(super) fn carry_family(family: &str) -> bool {
    selects(carry_format(family))
}

pub(crate) const RETIRED_RESTORE_CAUSE: &str = "rtdb.history.RestoreCause";

/// The persisted admission vocabulary used to select the runtime before any checkpoint is decoded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> family@ == "rtdb.fold.PlacedHeadSnapshot"@
        || family@ == "rtdb.fold.PlacementTrailSnapshot"@
        || family@ == "rtdb.fold.PurgeLogged"@
        || family@ == "rtdb.fold.PurgeFrontiers"@
        || family@ == "rtdb.history.RestoreCause"@
        || family@ == "rtdb.fold.AnchorAttempts"@
        || carries(family@),
))]
pub fn selects_placed(family: &str) -> bool {
    same_name(family, "rtdb.fold.PlacedHeadSnapshot")
        || same_name(family, "rtdb.fold.PlacementTrailSnapshot")
        || same_name(family, "rtdb.fold.PurgeLogged")
        || same_name(family, "rtdb.fold.PurgeFrontiers")
        || same_name(family, RETIRED_RESTORE_CAUSE)
        || same_name(family, "rtdb.fold.AnchorAttempts")
        || carry_family(family)
}
