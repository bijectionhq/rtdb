//! Pure, self-contained Verus-verified decision steps for `typed/src/filter.rs`.
//!
//! Kept free of `serde` and crate-internal imports so both Cargo Verus and
//! `verification/verus/typed_fold_core_steps` mount this file directly.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Structural classification of a `Column` for admission checking.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ColumnKind {
    Field,
    ValidTime,
    Expires,
    Other,
}

/// Admission verdict for `Column::check`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ColumnCheckVerdict {
    OkField,
    OkSystem,
    MissingField,
    NoValidTime,
    NoLifetime,
}

/// Admission verdict for one key in `check_order`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OrderColumnVerdict {
    Admit,
    Duplicate,
    Unorderable,
}

/// Outer filter kind inspected by `Predicate::check_read`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OuterFilterKind {
    PlaceSet,
    PlaceSetUnion,
    Other,
}

/// Outer place-selection shape verdict in `Predicate::check_read`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReadShapeVerdict {
    Valid,
    PlaceSetNeedsOneFamily,
    UnionDisallowsOuterPlaces,
}

/// Precheck verdict in `Predicate::check_filter`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FilterPrecheckVerdict {
    Ok,
    WrongTable,
    NoValidTime,
    ZeroWidthOpenWindow,
}

/// Validates a column reference against the table's capabilities (`Column::check`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is OkField <==> (kind is Field && has_readable_field),
        out is MissingField <==> (kind is Field && !has_readable_field),
        out is NoValidTime <==> (kind is ValidTime && !valid_time),
        out is NoLifetime <==> (kind is Expires && !has_expires && !instant_series),
        out is OkSystem <==> (
            kind is Other
            || (kind is ValidTime && valid_time)
            || (kind is Expires && (has_expires || instant_series))
        ),
))]
pub fn column_check_verdict(
    kind: ColumnKind,
    has_readable_field: bool,
    valid_time: bool,
    has_expires: bool,
    instant_series: bool,
) -> ColumnCheckVerdict {
    match kind {
        ColumnKind::Field => {
            if has_readable_field {
                ColumnCheckVerdict::OkField
            } else {
                ColumnCheckVerdict::MissingField
            }
        }
        ColumnKind::ValidTime => {
            if valid_time {
                ColumnCheckVerdict::OkSystem
            } else {
                ColumnCheckVerdict::NoValidTime
            }
        }
        ColumnKind::Expires => {
            if has_expires || instant_series {
                ColumnCheckVerdict::OkSystem
            } else {
                ColumnCheckVerdict::NoLifetime
            }
        }
        ColumnKind::Other => ColumnCheckVerdict::OkSystem,
    }
}

/// Increments the predicate term counter by 1 if it stays within `max_terms`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        current < max_terms ==> (out matches Some(next) && next == current + 1),
        current >= max_terms ==> out is None,
))]
pub fn term_budget_step(current: usize, max_terms: usize) -> Option<usize> {
    if current < max_terms {
        Some(current + 1)
    } else {
        None
    }
}

/// Whether an `In` filter's value list length lies in `1..=max_terms`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (len >= 1 && len <= max_terms),
))]
pub fn in_values_len_valid(len: usize, max_terms: usize) -> bool {
    len >= 1 && len <= max_terms
}

/// Whether a keyset position has exactly one value per order key plus one trailing `_id`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (key_len > 0 && key_len - 1 == order_len),
))]
pub fn keyset_len_matches(key_len: usize, order_len: usize) -> bool {
    key_len > 0 && key_len - 1 == order_len
}

/// Whether a conjunction or disjunction holds at least one nested term.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> len > 0,
))]
pub fn compound_terms_valid(len: usize) -> bool {
    len > 0
}

/// Whether a place byte length is non-empty and at most `max_key_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (len >= 1 && len <= max_key_bytes),
))]
pub fn place_len_valid(len: usize, max_key_bytes: usize) -> bool {
    len >= 1 && len <= max_key_bytes
}

/// Whether a place family name fits within `max_key_bytes` and contains no NUL separator.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (len <= max_key_bytes && !has_nul),
))]
pub fn family_valid(len: usize, max_key_bytes: usize, has_nul: bool) -> bool {
    len <= max_key_bytes && !has_nul
}

/// Whether one `MembershipInterval` has a non-empty family and non-empty present tuple bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            family_len > 0
            && !(lower_len matches Some(l) && l == 0)
            && !(upper_len matches Some(u) && u == 0)
        ),
))]
pub fn interval_bounds_valid(
    family_len: usize,
    lower_len: Option<usize>,
    upper_len: Option<usize>,
) -> bool {
    if family_len == 0 {
        return false;
    }
    if let Some(l) = lower_len {
        if l == 0 {
            return false;
        }
    }
    if let Some(u) = upper_len {
        if u == 0 {
            return false;
        }
    }
    true
}

/// Admission decision for one `OrderKey` column in `check_order`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Duplicate <==> duplicate,
        out is Unorderable <==> (!duplicate && (is_units || !is_ordered_type)),
        out is Admit <==> (!duplicate && !is_units && is_ordered_type),
))]
pub fn order_column_admitted(
    duplicate: bool,
    is_units: bool,
    is_ordered_type: bool,
) -> OrderColumnVerdict {
    if duplicate {
        OrderColumnVerdict::Duplicate
    } else if is_units || !is_ordered_type {
        OrderColumnVerdict::Unorderable
    } else {
        OrderColumnVerdict::Admit
    }
}

/// Outer place-selection shape rule for `Predicate::check_read`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is PlaceSetNeedsOneFamily <==> (kind is PlaceSet && (places_len > 0 || families_len != 1)),
        out is UnionDisallowsOuterPlaces <==> (kind is PlaceSetUnion && (places_len > 0 || families_len > 0)),
        out is Valid <==> (
            kind is Other
            || (kind is PlaceSet && places_len == 0 && families_len == 1)
            || (kind is PlaceSetUnion && places_len == 0 && families_len == 0)
        ),
))]
pub fn read_outer_shape(
    kind: OuterFilterKind,
    places_len: usize,
    families_len: usize,
) -> ReadShapeVerdict {
    match kind {
        OuterFilterKind::PlaceSet => {
            if places_len > 0 || families_len != 1 {
                ReadShapeVerdict::PlaceSetNeedsOneFamily
            } else {
                ReadShapeVerdict::Valid
            }
        }
        OuterFilterKind::PlaceSetUnion => {
            if places_len > 0 || families_len > 0 {
                ReadShapeVerdict::UnionDisallowsOuterPlaces
            } else {
                ReadShapeVerdict::Valid
            }
        }
        OuterFilterKind::Other => ReadShapeVerdict::Valid,
    }
}

/// Whether a membership operand names a non-empty family through a different typed table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (family_len > 0 && !same_table),
))]
pub fn membership_target_valid(family_len: usize, same_table: bool) -> bool {
    family_len > 0 && !same_table
}

/// Precheck rule for `Predicate::check_filter` before validating the inner filter tree.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is WrongTable <==> !same_table,
        out is NoValidTime <==> (same_table && !valid_time && !valid_is_all),
        out is ZeroWidthOpenWindow <==> (same_table && (valid_time || valid_is_all) && !instant_series && window_width_zero),
        out is Ok <==> (same_table && (valid_time || valid_is_all) && (instant_series || !window_width_zero)),
))]
pub fn check_filter_precheck(
    same_table: bool,
    valid_time: bool,
    valid_is_all: bool,
    instant_series: bool,
    window_width_zero: bool,
) -> FilterPrecheckVerdict {
    if !same_table {
        FilterPrecheckVerdict::WrongTable
    } else if !valid_time && !valid_is_all {
        FilterPrecheckVerdict::NoValidTime
    } else if !instant_series && window_width_zero {
        FilterPrecheckVerdict::ZeroWidthOpenWindow
    } else {
        FilterPrecheckVerdict::Ok
    }
}

/// Whether a predicate can span more than one place (`Predicate::spans_places`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (places_len != 1 || families_len > 0),
))]
pub fn predicate_spans_places(places_len: usize, families_len: usize) -> bool {
    places_len != 1 || families_len > 0
}

/// Effective expiry instant for a read at `cut` given an optional `live_instant` conjunct.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        live_instant is None ==> out == cut,
        live_instant matches Some(inst) ==> (inst > cut ==> out == inst),
        live_instant matches Some(inst) ==> (inst <= cut ==> out == cut),
))]
pub fn expiry_instant_at(cut: i64, live_instant: Option<i64>) -> i64 {
    match live_instant {
        None => cut,
        Some(inst) => {
            if inst > cut {
                inst
            } else {
                cut
            }
        }
    }
}

/// Whether a row satisfies a predicate's place, valid-time, and row-filter constraints.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (place_admitted && valid_admitted && filter_matched),
))]
pub fn row_matches_predicate(
    place_admitted: bool,
    valid_admitted: bool,
    filter_matched: bool,
) -> bool {
    place_admitted && valid_admitted && filter_matched
}

/// Whether an `Unchanged` guard over erased addresses pins exact keys (`ErasedAddresses::admits`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!pinned_any && closed_places),
))]
pub fn erased_address_keyed(pinned_any: bool, closed_places: bool) -> bool {
    !pinned_any && closed_places
}

/// Precondition for comparing an authored keyset lower bound against a complete position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (has_ties && self_len <= other_len),
))]
pub fn precedes_position_len_ok(has_ties: bool, self_len: usize, other_len: usize) -> bool {
    has_ties && self_len <= other_len
}
