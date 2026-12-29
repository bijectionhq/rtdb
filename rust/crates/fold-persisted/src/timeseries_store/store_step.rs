//! Pure verified state-decision and validation steps for `timeseries_store.rs`.
//!
//! Covers block row-count bounds, strict block creation monotonicity, declared
//! extent checks, base-retraction floor rules, history floor bounds, manifest
//! emptiness, transaction-version ordering, erase-mark/feed-event/edit-time
//! decode monotonicity, delta cut stamp validation, table-name non-emptiness,
//! settled-block decode triggers, and instant-series root charges and admission.
//!
//! `verification/verus/w8_ffc_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One contribution to the resident catalog budget.
pub(super) enum RootPart {
    Manifest { times: usize },
    NamedEntry,
    Block { payload: usize },
    Masks { rows: usize },
    Edit,
    SampleField { bytes: usize },
    EraseSpans { count: usize },
}

/// Include the root header even when there are no edit times.
/// Reserve the first four delta slots (128 bytes) and one possible displacement per row.
/// Each can need its own version and bitmap with vector growth (64 bytes),
/// four initial Roaring containers and a singleton store (192 bytes).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match part {
        RootPart::Manifest { times } => out == if 64 + 64 * times > usize::MAX { usize::MAX as int } else { 64 + 64 * times },
        RootPart::NamedEntry => out == 64,
        RootPart::Block { payload } => out == if 256 + payload > usize::MAX { usize::MAX as int } else { 256 + payload },
        RootPart::Masks { rows } => out == if 128 + 256 * rows > usize::MAX { usize::MAX as int } else { 128 + 256 * rows },
        RootPart::Edit => out == 192,
        RootPart::SampleField { bytes } => out == if 16 + bytes > usize::MAX { usize::MAX as int } else { 16 + bytes },
        RootPart::EraseSpans { count } => out == if 32 * count > usize::MAX { usize::MAX as int } else { 32 * count },
    },
))]
pub(super) fn root_charge(part: RootPart) -> usize {
    match part {
        RootPart::Manifest { times } => 64usize.saturating_add(times.saturating_mul(64)),
        RootPart::NamedEntry => 64,
        RootPart::Block { payload } => 256usize.saturating_add(payload),
        RootPart::Masks { rows } => 128usize.saturating_add(rows.saturating_mul(256)),
        RootPart::Edit => 192,
        RootPart::SampleField { bytes } => 16usize.saturating_add(bytes),
        RootPart::EraseSpans { count } => count.saturating_mul(32),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if held + added > usize::MAX { usize::MAX as int } else { held + added },
    out >= held, out >= added,
))]
pub(super) fn root_add(held: usize, added: usize) -> usize {
    held.saturating_add(added)
}

/// No puts means no charge to check. A refusal reports the complete measured size.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match measured {
        None => out is None,
        Some(bytes) => out == if bytes > limit { Some(bytes) } else { None },
    },
))]
pub(super) fn root_excess(measured: Option<usize>, limit: usize) -> Option<usize> {
    match measured {
        Some(bytes) if bytes > limit => Some(bytes),
        _ => None,
    }
}

/// Whether a block's row count fits inside the wire `u32` slot index space.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (row_count <= u32::MAX as usize),
))]
pub fn block_row_count_fits_u32(row_count: usize) -> bool {
    row_count <= u32::MAX as usize
}

/// Whether a new block's creation version strictly follows the prior block's creation version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        prior_created is None ==> out,
        prior_created matches Some(p) ==> (out <==> p < next_created),
))]
pub fn block_strictly_newer(prior_created: Option<u64>, next_created: u64) -> bool {
    match prior_created {
        Some(prior) => prior < next_created,
        None => true,
    }
}

/// Whether decoded block extents agree with the declared row count and required sample columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (extents_rows == entry_rows && has_columns),
))]
pub fn block_extents_match(extents_rows: usize, entry_rows: usize, has_columns: bool) -> bool {
    extents_rows == entry_rows && has_columns
}

/// Whether a block's base retraction bitmap is permitted relative to the retained floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (created_at <= retained_floor || base_is_empty),
))]
pub fn block_base_retraction_allowed(
    created_at: u64,
    retained_floor: u64,
    base_is_empty: bool,
) -> bool {
    created_at <= retained_floor || base_is_empty
}

pub(super) enum Registration {
    InvalidInterval,
    CheckPositions,
    NoDeltas,
}

/// Check displacements only for a valid creation interval with mask deltas.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is InvalidInterval <==> (!origins_fit || (created_at > floor && !base_empty)),
    out is CheckPositions <==> (origins_fit && (created_at <= floor || base_empty) && deltas > 0),
    out is NoDeltas <==> (origins_fit && (created_at <= floor || base_empty) && deltas == 0),
))]
pub(super) fn block_registration_step(
    origins_fit: bool, created_at: u64, floor: u64, base_empty: bool, deltas: usize,
) -> Registration {
    if !origins_fit || !block_base_retraction_allowed(created_at, floor, base_empty) {
        Registration::InvalidInterval
    } else if deltas > 0 {
        Registration::CheckPositions
    } else {
        Registration::NoDeltas
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn registration_checks_the_interval_before_displacements() {
    use Registration::*;
    assert!(matches!(block_registration_step(false, 5, 5, true, 1), InvalidInterval));
    assert!(matches!(block_registration_step(true, 6, 5, false, 1), InvalidInterval));
    assert!(matches!(block_registration_step(true, 5, 5, false, 1), CheckPositions));
    assert!(matches!(block_registration_step(true, 6, 5, true, 0), NoDeltas));
}

/// Whether the manifest's retained floor lies within `[floor, head]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (floor <= retained_floor && retained_floor <= head),
))]
pub fn history_floor_in_bounds(retained_floor: u64, floor: u64, head: u64) -> bool {
    retained_floor >= floor && retained_floor <= head
}

/// Whether every field of an `InstantSeriesManifest` is at its empty initial state.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            retained_floor == 0u64
            && events_empty
            && tables_empty
            && series_empty
            && erased_empty
            && edit_times_empty
        ),
))]
pub fn manifest_is_empty_state(
    retained_floor: u64,
    events_empty: bool,
    tables_empty: bool,
    series_empty: bool,
    erased_empty: bool,
    edit_times_empty: bool,
) -> bool {
    retained_floor == 0
        && events_empty
        && tables_empty
        && series_empty
        && erased_empty
        && edit_times_empty
}

/// Whether an incoming transaction version strictly follows the manifest's retained floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version > retained_floor),
))]
pub fn transaction_follows_floor(version: u64, retained_floor: u64) -> bool {
    version > retained_floor
}

/// Validates a decoded erase mark's oldest version against the retained floor, table registration, and uniqueness.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            oldest > 0u64
            && oldest >= retained_floor
            && !already_present
            && match registered_at {
                Some(reg) => reg <= oldest,
                None => false,
            }
        ),
))]
pub fn erase_mark_valid(
    oldest: u64,
    retained_floor: u64,
    registered_at: Option<u64>,
    already_present: bool,
) -> bool {
    if oldest == 0 || oldest < retained_floor || already_present {
        return false;
    }
    match registered_at {
        Some(reg) => reg <= oldest,
        None => false,
    }
}

/// Validates a decoded feed event's `(version, ordinal)` against the floor, registration, and strict ascending order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            at > 0u64
            && at >= retained_floor
            && match registered_at {
                Some(reg) => reg <= at,
                None => false,
            }
            && match previous {
                Some((p_at, p_ord)) => p_at < at || (p_at == at && p_ord < ordinal),
                None => true,
            }
        ),
))]
pub fn feed_event_position_valid(
    at: u64,
    ordinal: u64,
    retained_floor: u64,
    previous: Option<(u64, u64)>,
    registered_at: Option<u64>,
) -> bool {
    if at == 0 || at < retained_floor {
        return false;
    }
    let reg_ok = match registered_at {
        Some(reg) => reg <= at,
        None => false,
    };
    if !reg_ok {
        return false;
    }
    match previous {
        Some((p_at, p_ord)) => p_at < at || (p_at == at && p_ord < ordinal),
        None => true,
    }
}

/// Validates a decoded `(version, time)` edit-time entry against the floor and monotone version/time order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            at > 0u64
            && at >= retained_floor
            && match last {
                Some((last_at, last_time)) => last_at < at && last_time <= time,
                None => true,
            }
        ),
))]
pub fn edit_time_monotonic(
    at: u64,
    time: i64,
    retained_floor: u64,
    last: Option<(u64, i64)>,
) -> bool {
    if at == 0 || at < retained_floor {
        return false;
    }
    match last {
        Some((last_at, last_time)) => last_at < at && last_time <= time,
        None => true,
    }
}

/// Validates one `Op::Put` sample's cut stamp (`accepted_micros`, absence of relative expiry, and strict future expiry).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            accepted_matches
            && !has_expires_after
            && match expires_micros {
                Some(end) => end > cut_time,
                None => true,
            }
        ),
))]
pub fn delta_put_stamp_valid(
    accepted_matches: bool,
    has_expires_after: bool,
    expires_micros: Option<i64>,
    cut_time: i64,
) -> bool {
    if !accepted_matches || has_expires_after {
        return false;
    }
    match expires_micros {
        Some(end) => end > cut_time,
        None => true,
    }
}

/// Whether both schema and table names are non-empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (schema_len > 0usize && table_len > 0usize),
))]
pub fn table_names_nonempty(schema_len: usize, table_len: usize) -> bool {
    schema_len > 0 && table_len > 0
}

/// Whether a per-series store's retained floor matches its owning manifest's floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (store_floor == manifest_floor),
))]
pub fn series_floor_matches_manifest(store_floor: u64, manifest_floor: u64) -> bool {
    store_floor == manifest_floor
}

/// Whether verifying settled block ends requires decoding the block's samples.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (crossing_undone || created_at == floor),
))]
pub fn settled_sample_decode_needed(crossing_undone: bool, created_at: u64, floor: u64) -> bool {
    crossing_undone || created_at == floor
}

/// Whether a retained feed edit is sound: series-less edits must match the erased sentinel, otherwise `edit.valid()`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        names_no_series ==> (out <==> is_erased_sentinel),
        !names_no_series ==> (out <==> is_valid),
))]
pub fn settled_edit_is_sound(
    names_no_series: bool,
    is_erased_sentinel: bool,
    is_valid: bool,
) -> bool {
    if names_no_series {
        is_erased_sentinel
    } else {
        is_valid
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count > 0))]
pub(super) fn has_registrations(count: usize) -> bool {
    count != 0
}

/// The two zero varints of an empty mask allocate nothing.
/// Each delta has at least nine framing bytes for a 32-byte pair with doubling,
/// plus the initial four slots. Each portable container has a four-byte description
/// and at least two data bytes for a container (at most 40 bytes) and its store.
/// Eight times the wire size covers both, including run storage and spare capacity.
///
/// Scratch covers the 24-byte frames (at most one per nine bytes) and vector
/// relocation. Roaring can request a table or run array before discovering
/// truncation. Allow two 64K tables of four bytes and the 64K-bit run map.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 as int == if wire <= 2 { 0int } else if 128 + 8 * wire > usize::MAX { usize::MAX as int } else { 128 + 8 * wire },
    out.1 as int == if wire <= 2 { inline as int } else if inline + 4 * wire + 532480 > usize::MAX { usize::MAX as int }
        else { inline + 4 * wire + 532480 },
))]
pub(super) fn retraction_charge(wire: usize, inline: usize) -> (usize, usize) {
    if wire <= 2 { return (0, inline); }
    let masks = wire.saturating_mul(8).saturating_add(128);
    let scratch = wire.saturating_mul(4).saturating_add(2 * 65536 * 4 + 8192);
    (masks, inline.saturating_add(scratch))
}

/// Resident slot chains and temporary decode buffers have different lifetimes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 as int == if 1024 * rows + decoded > usize::MAX { usize::MAX as int } else { 1024 * rows + decoded },
    out.1 as int == if 4 * decoded > usize::MAX { usize::MAX as int } else { 4 * decoded },
))]
pub(super) fn block_charge(rows: usize, decoded: usize) -> (usize, usize) {
    (rows.saturating_mul(1024).saturating_add(decoded), decoded.saturating_mul(4))
}

/// Field four is repeated. Charge each occurrence before decoding the set.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if tag == 4 && held < usize::MAX { held + 1 } else { held as int },
))]
pub(super) fn count_unit(held: usize, tag: u32) -> usize {
    if tag == 4 { held.saturating_add(1) } else { held }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 as int == if 128 * units > usize::MAX { usize::MAX as int } else { 128 * units },
    out.1 as int == if 4 * decoded + 512 * units > usize::MAX { usize::MAX as int } else { 4 * decoded + 512 * units },
))]
pub(super) fn unit_charge(units: usize, decoded: usize) -> (usize, usize) {
    (units.saturating_mul(128), decoded.saturating_mul(4).saturating_add(units.saturating_mul(512)))
}

/// Only a newer edit strictly below the time boundary can advance the retained version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (latest matches Some(at) && at > retained),
    out is Some ==> out == latest,
))]
pub(super) fn settlement_target(latest: Option<u64>, retained: u64) -> Option<u64> {
    match latest {
        Some(at) if at > retained => Some(at),
        _ => None,
    }
}

pub(super) enum Release {
    Unchanged,
    Settle(usize),
    Underflow,
}

/// Only a positive release replaces the current scratch reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unchanged <==> bytes == 0,
    out is Underflow <==> bytes > held,
    out is Settle <==> 0 < bytes <= held,
    out matches Release::Settle(next) ==> next + bytes == held,
))]
pub(super) fn release_charge(held: usize, bytes: usize) -> Release {
    if bytes == 0 {
        Release::Unchanged
    } else if bytes > held {
        Release::Underflow
    } else {
        Release::Settle(held - bytes)
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn releasing_the_last_byte_settles_at_zero() {
    assert!(matches!(release_charge(2, 0), Release::Unchanged));
    assert!(matches!(release_charge(2, 1), Release::Settle(1)));
    assert!(matches!(release_charge(2, 2), Release::Settle(0)));
    assert!(matches!(release_charge(2, 3), Release::Underflow));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures last_mask is None ==> out == created,
        last_mask matches Some(at) ==> out == at,
))]
pub(super) fn last_change_at(created: u64, last_mask: Option<u64>) -> u64 {
    match last_mask { Some(at) => at, None => created }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> version <= cut,
))]
pub(super) fn after_cut(version: u64, cut: u64) -> bool {
    version > cut
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> block >= retained,
))]
pub(super) fn slot_survives(block: usize, retained: usize) -> bool {
    block < retained
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match first { Some(at) => out <==> at <= floor, None => !out },
))]
pub(super) fn fold_masks(first: Option<u64>, floor: u64) -> bool {
    match first { Some(at) => at <= floor, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> created != at || rows != puts,
))]
pub(super) fn creation_matches(created: u64, at: u64, rows: usize, puts: usize) -> bool {
    created == at && rows == puts
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= through, out <= cut, out == through || out == cut,
))]
pub(super) fn checkpoint_at_cut(through: u64, cut: u64) -> u64 {
    if through > cut { cut } else { through }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> version >= floor,
))]
pub(super) fn retire_edit_time(version: u64, floor: u64) -> bool {
    version < floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires valid ==> call_requires(registered, ()),
    ensures if valid { call_ensures(registered, (), out) } else { !out },
))]
pub(super) fn registered_edit<F: FnOnce() -> bool>(valid: bool, registered: F) -> bool {
    valid && registered()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires same_columns ==> call_requires(same_descriptor, ()),
    ensures if same_columns { call_ensures(same_descriptor, (), out) } else { !out },
))]
pub(super) fn canonical_block<F: FnOnce() -> bool>(same_columns: bool, same_descriptor: F) -> bool {
    same_columns && same_descriptor()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rows > 0 ==> call_requires(strictly_sorted, ()),
    ensures if rows > 0 { call_ensures(strictly_sorted, (), out) } else { !out },
))]
pub(super) fn ordered_block<F: FnOnce() -> bool>(rows: usize, strictly_sorted: F) -> bool {
    rows > 0 && strictly_sorted()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires described ==> call_requires(strictly_sorted, ()),
    ensures if described { call_ensures(strictly_sorted, (), out) } else { !out },
))]
pub(super) fn decoded_block<F: FnOnce() -> bool>(described: bool, strictly_sorted: F) -> bool {
    described && strictly_sorted()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> origin > created,
        out matches Some(at) ==> at == origin,
))]
pub(super) fn sample_origin(origin: u64, created: u64) -> Option<u64> {
    if origin <= created { Some(origin) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if payload + columns + 1024 > u64::MAX { u64::MAX as int } else { payload + columns + 1024 },
))]
pub(super) fn decode_charge(payload: u64, columns: u64) -> u64 {
    payload.saturating_add(columns).saturating_add(1024)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if held + 256 + label + value > u64::MAX { u64::MAX as int } else { held + 256 + label + value },
))]
pub(super) fn sample_charge(held: u64, label: u64, value: u64) -> u64 {
    held.saturating_add(256).saturating_add(label).saturating_add(value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if held + 512 + bytes > u64::MAX { u64::MAX as int } else { held + 512 + bytes },
))]
pub(super) fn sample_unit_charge(held: u64, bytes: u64) -> u64 {
    held.saturating_add(512).saturating_add(bytes)
}
