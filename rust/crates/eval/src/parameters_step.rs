//! Pure parameter bounds, Arrow list-cell admission, overlay lookup, and memory-bound
//! state machines carved from `eval::parameters`.
//!
//! `verification/verus/w9_cilq_steps` mounts this file and `rust/crates/eval` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Action after reserving memory for an Arrow list-cell parameter binding.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ListReservationAction {
    Keep,
    SkipExhausted,
    PropagateError,
}

/// Resolution of a known-value lookup inside an overlaid parameter scope.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OverlayKnownAction {
    UseOverlay,
    FallbackOuter,
    NullFallback,
}

/// Resolution of an Arrow cell lookup inside an overlaid parameter scope.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OverlayArrowAction {
    UseBinding,
    ShadowedScalar,
    FallbackOuter,
}

/// Resolution of an underlying Arrow batch input lookup for a parameter slot.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ArrowInputAction {
    ReturnArrow,
    FallbackOuter,
    None,
}

/// Whether `index` lies within the declared parameter width.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (index < width),
))]
pub fn parameter_index_in_bounds(index: usize, width: usize) -> bool {
    index < width
}

/// Whether a row parameter vector and its declared type vector have equal width.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (values_len == types_len),
))]
pub fn parameter_width_matches(values_len: usize, types_len: usize) -> bool {
    values_len == types_len
}

/// Whether an Arrow batch's column count and row index fit the declared parameter schema.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (num_columns == types_len && row < num_rows),
))]
pub fn arrow_position_valid(
    num_columns: usize,
    num_rows: usize,
    types_len: usize,
    row: usize,
) -> bool {
    num_columns == types_len && row < num_rows
}

/// Whether an Arrow list cell is eligible for zero-copy parameter capture.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_list && metadata_empty && child_captured),
))]
pub fn list_cell_capture_admitted(
    is_list: bool,
    metadata_empty: bool,
    child_captured: bool,
) -> bool {
    is_list && metadata_empty && child_captured
}

/// Decides how `ArrowBinding::from_list_cell` handles the backing reservation outcome.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        is_ok ==> (action is Keep),
        (!is_ok && is_memory_exhausted) ==> (action is SkipExhausted),
        (!is_ok && !is_memory_exhausted) ==> (action is PropagateError),
))]
pub fn list_cell_reservation_action(
    is_ok: bool,
    is_memory_exhausted: bool,
) -> ListReservationAction {
    if is_ok {
        ListReservationAction::Keep
    } else if is_memory_exhausted {
        ListReservationAction::SkipExhausted
    } else {
        ListReservationAction::PropagateError
    }
}

/// Whether a captured list cell's inferred logical type fits the declared parameter type.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (parsed_ok && joined_eq_declared),
))]
pub fn list_cell_logical_admitted(parsed_ok: bool, joined_eq_declared: bool) -> bool {
    parsed_ok && joined_eq_declared
}

/// Computes `field_size * 8 + 2048` for an Arrow list-cell reservation without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == field_size as int * 8 + 2048,
        out is None ==> field_size as int * 8 + 2048 > usize::MAX as int,
))]
pub fn list_cell_reservation_bytes(field_size: usize) -> Option<usize> {
    let scaled = match field_size.checked_mul(8) {
        Some(v) => v,
        None => return None,
    };
    scaled.checked_add(2048)
}

/// Accumulates `bound + retained * 16` for temporary parameter type inference without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == bound as int + retained as int * 16,
        out is None ==> bound as int + retained as int * 16 > usize::MAX as int,
))]
pub fn infer_bound_step(bound: usize, retained: usize) -> Option<usize> {
    let scaled = match retained.checked_mul(16) {
        Some(v) => v,
        None => return None,
    };
    bound.checked_add(scaled)
}

/// Computes spare vector capacity bytes `(capacity - len).max(0) * elem_size + overhead` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == (if capacity >= len { (capacity - len) as int } else { 0 }) * elem_size as int + overhead as int,
        out is None ==> (if capacity >= len { (capacity - len) as int } else { 0 }) * elem_size as int + overhead as int > usize::MAX as int,
))]
pub fn spare_capacity_bytes(
    capacity: usize,
    len: usize,
    elem_size: usize,
    overhead: usize,
) -> Option<usize> {
    let spare = if capacity >= len { capacity - len } else { 0 };
    let scaled = match spare.checked_mul(elem_size) {
        Some(v) => v,
        None => return None,
    };
    scaled.checked_add(overhead)
}

/// Selects how an overlaid `BoundParameters::known_value` resolves a slot.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        found_in_overlay ==> (action is UseOverlay),
        (!found_in_overlay && index < outer_width) ==> (action is FallbackOuter),
        (!found_in_overlay && index >= outer_width) ==> (action is NullFallback),
))]
pub fn overlay_known_action(
    found_in_overlay: bool,
    index: usize,
    outer_width: usize,
) -> OverlayKnownAction {
    if found_in_overlay {
        OverlayKnownAction::UseOverlay
    } else if index < outer_width {
        OverlayKnownAction::FallbackOuter
    } else {
        OverlayKnownAction::NullFallback
    }
}

/// Selects how an overlaid Arrow cell lookup resolves a slot.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (found_in_overlay && is_arrow) ==> (action is UseBinding),
        (found_in_overlay && !is_arrow) ==> (action is ShadowedScalar),
        !found_in_overlay ==> (action is FallbackOuter),
))]
pub fn overlay_arrow_action(found_in_overlay: bool, is_arrow: bool) -> OverlayArrowAction {
    if found_in_overlay && is_arrow {
        OverlayArrowAction::UseBinding
    } else if found_in_overlay {
        OverlayArrowAction::ShadowedScalar
    } else {
        OverlayArrowAction::FallbackOuter
    }
}

/// Selects how `BoundParameters::arrow_input` resolves an underlying Arrow row for `index`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (index < width && is_arrow) ==> (action is ReturnArrow),
        (index < width && !is_arrow && is_overlay && !overlay_shadowed) ==> (action is FallbackOuter),
        (index >= width || (!is_arrow && (!is_overlay || overlay_shadowed))) ==> (action is None),
))]
pub fn arrow_input_action(
    index: usize,
    width: usize,
    is_arrow: bool,
    is_overlay: bool,
    overlay_shadowed: bool,
) -> ArrowInputAction {
    if index >= width {
        ArrowInputAction::None
    } else if is_arrow {
        ArrowInputAction::ReturnArrow
    } else if is_overlay && !overlay_shadowed {
        ArrowInputAction::FallbackOuter
    } else {
        ArrowInputAction::None
    }
}

/// Computes the overlay portion of a combined reservation (`total - type_bytes`), rejecting underflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        total >= type_bytes ==> (out matches Some(rem) && rem as int == total as int - type_bytes as int),
        total < type_bytes ==> (out is None),
))]
pub fn overlay_split_bytes(total: usize, type_bytes: usize) -> Option<usize> {
    if total >= type_bytes {
        Some(total - type_bytes)
    } else {
        None
    }
}
