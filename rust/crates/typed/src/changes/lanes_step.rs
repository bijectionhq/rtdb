//! Pure verified decision steps for `changes/lanes.rs`.
//!
//! Covers reaction lane-count partition invariants, frontier validation, revision
//! override bounds, consumed-prefix checks, retirement guards, lane-work
//! obligation checks, and non-keyed member progress transitions.
//!
//! `verification/verus/w7_typed_mem_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Full 32-bit hash-domain upper bound (`1 << 32`).
pub const DOMAIN_END: u64 = 4_294_967_296;
/// Minimum lane grid width (`DOMAIN_END / 256`).
pub const GRID_WIDTH: u64 = 16_777_216;

/// Checks one frontier window segment during `LaneProgress::validates`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            start == expected_next
            && end > expected_next
            && end <= DOMAIN_END
            && end % GRID_WIDTH == 0u64
            && cursor_ver <= at
            && !same_as_prev
        ),
))]
pub fn frontier_segment_valid(
    start: u64,
    end: u64,
    expected_next: u64,
    cursor_ver: u64,
    at: u64,
    same_as_prev: bool,
) -> bool {
    start == expected_next
        && end > expected_next
        && end <= DOMAIN_END
        && end % GRID_WIDTH == 0
        && cursor_ver <= at
        && !same_as_prev
}

/// Checks whether a lane revision override is valid for its layout and cut `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            in_layout
            && rev_at > layout_gen
            && rev_at <= at
        ),
))]
pub fn revision_override_valid(
    in_layout: bool,
    rev_at: u64,
    layout_gen: u64,
    at: u64,
) -> bool {
    in_layout && rev_at > layout_gen && rev_at <= at
}

/// Checks whether a retirement request's header is non-empty and strictly after `revised_at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!sources_empty && revised_at < at),
))]
pub fn retire_header_valid(sources_empty: bool, revised_at: u64, at: u64) -> bool {
    !sources_empty && revised_at < at
}

/// Checks whether one retired source entry is an owed event of the lane before `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_event && cursor_ver < at && in_range && owed),
))]
pub fn retire_source_valid(
    is_event: bool,
    cursor_ver: u64,
    at: u64,
    in_range: bool,
    owed: bool,
) -> bool {
    is_event && cursor_ver < at && in_range && owed
}

/// Checks whether a successor event id needs its first byte flipped to stay non-nil and fresh.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_zero || same_as_firing),
))]
pub fn successor_event_needs_tweak(is_zero: bool, same_as_firing: bool) -> bool {
    is_zero || same_as_firing
}

/// Checks whether a non-keyed member firing cursor binds a non-empty unconsumed prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> through > after,
))]
pub fn member_sealed_valid(after: u64, through: u64) -> bool {
    through > after
}

/// Computes the monotonic updated `after` version on a non-keyed member consume.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= after,
        out >= through,
        out == after || out == through,
))]
pub fn member_consume_after(after: u64, through: u64) -> u64 {
    if after >= through { after } else { through }
}
