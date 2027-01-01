//! Pure verified identity-tagging, validation, capacity, and bit-code steps for `projection.rs`.
//!
//! Covers canonical ordered-projection identity tags, cell-path length clamping, vector dimension
//! and decimal-sum bounds, duplicate-field detection, SQL vector exception tags, entry buffer
//! capacity hints, token counter saturation, and one-bit vector code packing.
//!
//! `verification/verus/w12_fcfvi_steps` mounts this file and `rust/crates/index` verifies it in place.

#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Tag selector corresponding to the variants of `projection::Ordered`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderedVariant {
    Rows,
    Total,
    SlicedRows,
    KeptTotal,
    SqlRows,
    ExpiryFolded { keeps_erased: bool },
}

/// Returns the immutable wire tag byte assigned to each `Ordered` projection variant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        variant is Rows ==> out == 1u8,
        variant is Total ==> out == 5u8,
        variant is SlicedRows ==> out == 6u8,
        variant is KeptTotal ==> out == 7u8,
        variant is SqlRows ==> out == 13u8,
        variant matches OrderedVariant::ExpiryFolded { keeps_erased: false } ==> out == 9u8,
        variant matches OrderedVariant::ExpiryFolded { keeps_erased: true } ==> out == 10u8,
))]
pub fn ordered_kind_tag(variant: OrderedVariant) -> u8 {
    match variant {
        OrderedVariant::Rows => 1,
        OrderedVariant::Total => 5,
        OrderedVariant::SlicedRows => 6,
        OrderedVariant::KeptTotal => 7,
        OrderedVariant::SqlRows => 13,
        OrderedVariant::ExpiryFolded { keeps_erased: false } => 9,
        OrderedVariant::ExpiryFolded { keeps_erased: true } => 10,
    }
}

/// Clamps a router cell path length to `u8::MAX` for key prefix encoding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        len <= u8::MAX as usize ==> out as int == len as int,
        len > u8::MAX as usize ==> out == u8::MAX,
))]
pub fn cell_path_len_u8(len: usize) -> u8 {
    if len <= u8::MAX as usize {
        len as u8
    } else {
        u8::MAX
    }
}

/// Whether a projection's declared vector dimension lies in `1..=max_dimensions`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (dimensions >= 1u16 && dimensions <= max_dimensions),
))]
pub fn vector_dimensions_valid(dimensions: u16, max_dimensions: u16) -> bool {
    dimensions >= 1 && dimensions <= max_dimensions
}

/// Whether a decimal sum column has valid precision `1..=38` and `scale <= precision`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (precision >= 1u8 && precision <= 38u8 && scale <= precision),
))]
pub fn decimal_sum_valid(precision: u8, scale: u8) -> bool {
    precision >= 1 && precision <= 38 && scale <= precision
}

/// Whether a list of declared filter or partition field names contains no duplicates.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unique_count == total_count),
))]
pub fn fields_all_distinct(unique_count: usize, total_count: usize) -> bool {
    unique_count == total_count
}

/// Whether a row's vector has the declared width and a finite nonzero direction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (vector_len == declared_dims as usize && is_routable),
))]
pub fn vector_input_routable(vector_len: usize, declared_dims: u16, is_routable: bool) -> bool {
    vector_len == declared_dims as usize && is_routable
}

/// Selects the SQL vector exception tag byte (`0` for null, `1` for residual).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_null_posting ==> out == 0u8,
        !is_null_posting ==> out == 1u8,
))]
pub fn sql_vector_exception_tag(is_null_posting: bool) -> u8 {
    if is_null_posting {
        0
    } else {
        1
    }
}

/// Computes a saturating key buffer capacity `place_len + id_len + extra`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (place_len as int + id_len as int + extra as int <= usize::MAX as int)
            ==> out as int == place_len as int + id_len as int + extra as int,
        (place_len as int + id_len as int + extra as int > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn entry_capacity_hint(place_len: usize, id_len: usize, extra: usize) -> usize {
    let first = if id_len <= usize::MAX - place_len {
        place_len + id_len
    } else {
        usize::MAX
    };
    if extra <= usize::MAX - first {
        first + extra
    } else {
        usize::MAX
    }
}

/// Computes the saturating entry vector capacity `1 + term_count` for a derived text document.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        term_count < usize::MAX ==> out as int == term_count as int + 1,
        term_count == usize::MAX ==> out == usize::MAX,
))]
pub fn text_entry_count(term_count: usize) -> usize {
    if term_count < usize::MAX {
        term_count + 1
    } else {
        usize::MAX
    }
}

/// Saturating `u32` increment for document length and term frequency accounting.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        count < u32::MAX ==> out as int == count as int + 1,
        count == u32::MAX ==> out == u32::MAX,
))]
pub fn saturating_inc_u32(count: u32) -> u32 {
    if count < u32::MAX {
        count + 1
    } else {
        u32::MAX
    }
}

/// Sets the MSB-first bit at `bit_index` in `code` when `positive` holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bit_index < 8u8,
    ensures
        !positive ==> out == code,
        positive ==> out == (code | (0x80u8 >> bit_index)),
))]
pub fn binary_code_bit(code: u8, bit_index: u8, positive: bool) -> u8 {
    if positive {
        code | (0x80u8 >> bit_index)
    } else {
        code
    }
}

/// Whether a projection kind is a text index (`Text` or `SqlText`) with analyzer-versioned alternate identities.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_text || is_sql_text),
))]
pub fn projection_has_text_kind(is_text: bool, is_sql_text: bool) -> bool {
    is_text || is_sql_text
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!empty_name && (count > 0 || kind is Total || kind is KeptTotal || kind is ExpiryFolded)),
))]
pub(super) fn ordered_fields_valid(kind: OrderedVariant, count: usize, empty_name: bool) -> bool {
    let grouped = matches!(kind, OrderedVariant::Total | OrderedVariant::KeptTotal | OrderedVariant::ExpiryFolded { .. });
    !empty_name && (grouped || count > 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!empty_column && !empty_model),
))]
pub(super) fn declaration_valid(empty_column: bool, empty_model: bool) -> bool {
    !(empty_column || empty_model)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match shape { None => true, Some((p, s)) => 1 <= p <= 38 && s <= p },
))]
pub(super) fn sum_shape_valid(shape: Option<(u8, u8)>) -> bool {
    match shape {
        None => true,
        Some((precision, scale)) => decimal_sum_valid(precision, scale),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match shape { None => [0u8, 0u8], Some((p, s)) => [p, s] },
))]
pub(super) fn sum_bytes(shape: Option<(u8, u8)>) -> [u8; 2] {
    match shape {
        None => [0, 0],
        Some((precision, scale)) => [precision, scale],
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sql_cover ==> partitions == 0),
))]
pub(super) fn spatial_layout(sql_cover: bool, partitions: usize) -> bool {
    !sql_cover || partitions == 0
}
