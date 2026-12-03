#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAX_PLANNED_MARKERS: usize = 8;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAX_EMITTED_MARKERS: usize = 2 * MAX_PLANNED_MARKERS;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAX_MARKER_KEY_BYTES: usize = 4096;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MANIFEST_HEADER_BYTES: usize = 14;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const INVENTORY_FIELD_BYTES: usize = 4;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAX_MARKER_INVENTORY_BYTES: usize =
    INVENTORY_FIELD_BYTES + MAX_EMITTED_MARKERS * (INVENTORY_FIELD_BYTES + MAX_MARKER_KEY_BYTES);

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_some() <==> (INVENTORY_FIELD_BYTES <= bytes <= MAX_MARKER_INVENTORY_BYTES
        && manifest as int >= MANIFEST_HEADER_BYTES as int + bytes as int),
    out matches Some(start) ==> start as int + bytes == manifest,
))]
pub(super) fn marker_inventory_start(manifest: usize, bytes: usize) -> Option<usize> {
    let start = manifest.checked_sub(bytes)?;
    if start < MANIFEST_HEADER_BYTES || bytes < INVENTORY_FIELD_BYTES || bytes > MAX_MARKER_INVENTORY_BYTES {
        return None;
    }
    Some(start)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (0 < key <= MAX_MARKER_KEY_BYTES && key <= remaining),
))]
pub(super) fn marker_key_frame(key: usize, remaining: usize) -> bool {
    key != 0 && key <= MAX_MARKER_KEY_BYTES && key <= remaining
}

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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (delta == -1 || delta == 1),
))]
pub(super) fn admits_native_claim_delta(delta: i64) -> bool {
    delta == -1 || delta == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (permanent && exact_original && live_marker && 0 < enrolled <= written <= close),
))]
pub(super) fn retires_compact_marker(permanent: bool, exact_original: bool, live_marker: bool,
    enrolled: u64, written: u64, close: u64) -> bool
{
    permanent && exact_original && live_marker && enrolled > 0 && enrolled <= written && written <= close
}

pub(super) enum EpochCompactDisposition {
    Retire,
    Keep,
    Pending,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == EpochCompactDisposition::Retire) == (exact_original && live_marker && owns_closed == Some(true)
        && 0 < enrolled <= written <= close),
    (out == EpochCompactDisposition::Keep) == (exact_original && live_marker && owns_closed == Some(false)
        && 0 < enrolled <= written),
))]
pub(super) fn epoch_compact_disposition(exact_original: bool, live_marker: bool, owns_closed: Option<bool>,
    enrolled: u64, written: u64, close: u64) -> EpochCompactDisposition
{
    if !exact_original || !live_marker || enrolled == 0 || written < enrolled {
        return EpochCompactDisposition::Pending;
    }
    match owns_closed {
        Some(false) => EpochCompactDisposition::Keep,
        Some(true) if written <= close => EpochCompactDisposition::Retire,
        _ => EpochCompactDisposition::Pending,
    }
}

pub(super) enum PresenceDisposition {
    Retire,
    Settled,
    Pending,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == PresenceDisposition::Retire) == (live && exact_live && !receipt),
    (out == PresenceDisposition::Settled) == (!live && receipt && exact_receipt),
))]
pub(super) fn presence_disposition(live: bool, exact_live: bool, receipt: bool, exact_receipt: bool) -> PresenceDisposition {
    if live && exact_live && !receipt {
        PresenceDisposition::Retire
    } else if !live && receipt && exact_receipt {
        PresenceDisposition::Settled
    } else {
        PresenceDisposition::Pending
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (occurrences == 1 && exact_put),
))]
pub(super) fn admits_original_event(occurrences: usize, exact_put: bool) -> bool {
    occurrences == 1 && exact_put
}
