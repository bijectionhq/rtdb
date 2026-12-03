#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAX_PLANNED_MARKERS: usize = 8;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAX_EMITTED_MARKERS: usize = 2 * MAX_PLANNED_MARKERS;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (planned <= MAX_PLANNED_MARKERS && emitted <= MAX_EMITTED_MARKERS && emitted == listed),
))]
pub(super) fn admits_marker_emission(planned: usize, emitted: usize, listed: usize) -> bool {
    planned <= MAX_PLANNED_MARKERS && emitted <= MAX_EMITTED_MARKERS && emitted == listed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (value matches Some(bytes) && (bytes@.len() == 0 || (bytes@.len() == 1 && bytes@[0] == 1))),
))]
pub(super) fn native_marker_value(value: Option<&[u8]>) -> bool {
    let Some(bytes) = value else { return false };
    bytes.is_empty() || (bytes.len() == 1 && bytes[0] == 1)
}
