//! Pure Verus-verified selection filtering, hex-prefix validation, page-limit clamping,
//! cursor classification, and reconciliation predicates for `cell-due/src/fired_dues.rs`.
//!
//! `verification/verus/w12_aigabw_steps` mounts this file and `rust/crates/cell-due` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Length of the table-name prefix retained in `family/` keys (`min(name_len, max_head)`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if name_len > max_head { max_head } else { name_len },
        out <= name_len && out <= max_head,
))]
pub fn table_head_len(name_len: usize, max_head: usize) -> usize {
    if name_len > max_head {
        max_head
    } else {
        name_len
    }
}

/// Clamps a caller's requested `row_page` limit to `max_page` (`LIST_PAGE`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if limit < max_page { limit } else { max_page },
        out <= limit && out <= max_page,
))]
pub fn row_page_effective_limit(limit: usize, max_page: usize) -> usize {
    if limit < max_page {
        limit
    } else {
        max_page
    }
}

/// Page limit requested on one iteration of `of_database` (`min(limit - collected, max_page)`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        collected >= limit ==> out == 0usize,
        collected < limit ==> out as int == if limit - collected < max_page { limit - collected } else { max_page as int },
        out <= max_page,
))]
pub fn of_database_page_limit(limit: usize, collected: usize, max_page: usize) -> usize {
    if collected >= limit {
        0
    } else {
        let remaining = limit - collected;
        if remaining < max_page {
            remaining
        } else {
            max_page
        }
    }
}

/// Whether `of_database` should issue another register listing page (`collected < limit`).
#[cfg_attr(verus_keep_ghost, verus_spec(more =>
    ensures
        more == (collected < limit),
))]
pub fn of_database_more_needed(collected: usize, limit: usize) -> bool {
    collected < limit
}

/// Whether a `FiredSelection` admits an index entry based on exact/prefix table match and purpose match.
#[cfg_attr(verus_keep_ghost, verus_spec(admits =>
    ensures
        admits == (
            purpose_matches
            && if is_exact { exact_matches } else { schema_matches && table_prefix_matches }
        ),
))]
pub fn selection_admits_entry(
    is_exact: bool,
    exact_matches: bool,
    schema_matches: bool,
    table_prefix_matches: bool,
    purpose_matches: bool,
) -> bool {
    let included = if is_exact {
        exact_matches
    } else {
        schema_matches && table_prefix_matches
    };
    included && purpose_matches
}

/// Whether the hex-encoded table-name head of a `family/` cursor is non-empty, even-length, and hex.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (table_len > 0usize && table_len % 2usize == 0usize && all_hex),
))]
pub fn family_hex_prefix_valid(table_len: usize, all_hex: bool) -> bool {
    table_len > 0 && table_len % 2 == 0 && all_hex
}

/// Whether a parsed `FiredDuePosition` component passed both entry parsing and path-component checks.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (parse_ok && component_ok),
))]
pub fn entry_component_valid(parse_ok: bool, component_ok: bool) -> bool {
    parse_ok && component_ok
}

/// Whether a `FiredDatabasePosition` cursor without `.` represents `Past(db)` rather than `Within(db, timer)`.
#[cfg_attr(verus_keep_ghost, verus_spec(is_past =>
    ensures
        is_past == !has_dot,
))]
pub fn database_position_is_past(has_dot: bool) -> bool {
    !has_dot
}

/// Whether a `ListedFired` record holds at least one stored projection tag.
#[cfg_attr(verus_keep_ghost, verus_spec(stored =>
    ensures
        stored == (writes_len > 0usize),
))]
pub fn listed_has_writes(writes_len: usize) -> bool {
    writes_len > 0
}

/// Whether a fired due needs a `family/` index projection (only typed tables receive one).
#[cfg_attr(verus_keep_ghost, verus_spec(needed =>
    ensures
        needed == is_typed,
))]
pub fn family_projection_needed(is_typed: bool) -> bool {
    is_typed
}

/// Whether a destination entry found during `reconcile_move` must be forgotten (not in `pending`).
#[cfg_attr(verus_keep_ghost, verus_spec(forget =>
    ensures
        forget == !in_pending,
))]
pub fn move_entry_needs_forget(in_pending: bool) -> bool {
    !in_pending
}

/// Whether a parsed database identifier matches its canonical text formatting.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (parsed_ok && canonical_matches),
))]
pub fn canonical_db_name_valid(parsed_ok: bool, canonical_matches: bool) -> bool {
    parsed_ok && canonical_matches
}
