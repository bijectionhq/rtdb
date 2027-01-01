//! Node memory choices, Flight SQL admission and analytical reader settings.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn selected(explicit: Option<u64>, default_bytes: u64) -> u64 {
    match explicit { Some(bytes) => bytes, None => default_bytes }
}

pub open spec fn fits_page(budget: usize, layout: usize) -> bool {
    layout <= budget
}

pub open spec fn reader_ready(stateless: bool, flight: bool) -> bool {
    !stateless || flight
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match explicit { Some(bytes) => bytes, None => ratio_bytes },
))]
pub(crate) fn cache_limit(explicit: Option<usize>, ratio_bytes: usize) -> usize {
    match explicit { Some(bytes) => bytes, None => ratio_bytes }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(explicit, default_bytes),
))]
pub(crate) fn spill_limit(explicit: Option<u64>, default_bytes: u64) -> u64 {
    match explicit { Some(limit) => limit, None => default_bytes }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> reader_ready(stateless, flight),
))]
pub(crate) fn flight_available(stateless: bool, flight: bool) -> bool {
    flight || !stateless
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(explicit, execution as u64),
))]
pub(crate) fn reader_bytes(explicit: Option<u64>, execution: usize) -> u64 {
    match explicit { Some(bytes) => bytes, None => execution as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> (bytes <= usize::MAX),
        out matches Some(value) ==> value as int == bytes as int,
))]
pub(crate) fn addressable(bytes: u64) -> Option<usize> {
    if bytes > usize::MAX as u64 { None } else { Some(bytes as usize) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (selected(explicit, execution as u64) != 0),
))]
pub(crate) fn valid_budget(explicit: Option<u64>, execution: usize) -> bool {
    match explicit { Some(bytes) => bytes > 0, None => execution > 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match stated { Some(count) => count, None => 1u32 },
))]
pub(crate) fn slice_count(stated: Option<u32>) -> u32 {
    match stated { Some(count) => count, None => 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fits_page(budget, layout),
))]
pub(crate) fn admits_page(budget: usize, layout: usize) -> bool {
    budget >= layout
}

#[cfg_attr(not(feature = "flight-sql"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> live && blank,
        out == Some(true) <==> !(live && blank) && !seen,
        out == Some(false) <==> !(live && blank) && seen,
))]
pub(crate) fn endpoint(live: bool, blank: bool, seen: bool) -> Option<bool> {
    if live && blank { None } else { Some(!seen) }
}
