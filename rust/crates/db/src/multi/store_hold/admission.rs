#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum HeldReadMode {
    Exact,
    Window,
    Watch,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match requested {
        None => mode is Window,
        Some(at) => same_incarnation && match mode {
            HeldReadMode::Exact => at == retained,
            HeldReadMode::Window | HeldReadMode::Watch => retained <= at,
        },
    },
))]
pub(super) fn admits_request(mode: HeldReadMode, retained: u64, requested: Option<u64>, same_incarnation: bool) -> bool {
    match requested {
        None => matches!(mode, HeldReadMode::Window),
        Some(at) => same_incarnation && match mode {
            HeldReadMode::Exact => at == retained,
            HeldReadMode::Window | HeldReadMode::Watch => retained <= at,
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_incarnation && floor <= retained_from && retained_from <= selected),
))]
pub(super) fn admits_retained_span(floor: u64, retained_from: u64, selected: u64, same_incarnation: bool) -> bool {
    same_incarnation && floor <= retained_from && retained_from <= selected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (basis_matches && epoch == admitted_epoch && generation == admitted_generation
        && fence == admitted_fence && ordered && registered),
))]
pub(super) fn admits_delivery(
    basis_matches: bool, epoch: u64, admitted_epoch: u64, generation: u64, admitted_generation: u64,
    fence: Option<u64>, admitted_fence: Option<u64>, ordered: bool, registered: bool,
) -> bool {
    basis_matches && epoch == admitted_epoch && generation == admitted_generation
        && fence == admitted_fence && ordered && registered
}
