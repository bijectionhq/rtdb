//! Bounds and validity rules shared by Arrow validation and projection.

use std::ops::Range;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> row + 1 < offsets@.len()
        && 0 <= offsets@[row as int] <= offsets@[row + 1] <= held,
    out matches Some(span) ==> span.start == offsets@[row as int] && span.end == offsets@[row + 1],
))]
#[allow(clippy::indexing_slicing, reason = "The adjacent offset is checked before either access.")]
pub(super) fn row_span(offsets: &[i32], row: usize, held: usize) -> Option<Range<usize>> {
    if row >= offsets.len() || row + 1 >= offsets.len() {
        return None;
    }
    let start = offsets[row];
    let end = offsets[row + 1];
    if start < 0 || end < start || end as usize > held {
        return None;
    }
    Some(start as usize..end as usize)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> row * width + width <= held,
    out matches Some(span) ==> span.start == row * width && span.end == row * width + width,
))]
pub(super) fn fixed_span(row: usize, width: usize, held: usize) -> Option<Range<usize>> {
    match row.checked_mul(width) {
        Some(start) if start <= held && width <= held - start => Some(start..start + width),
        _ => None,
    }
}

/// A missing member can be omitted only if the declaration permits it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> nullable || !missing,
    out matches Some(write) ==> write == !missing,
))]
pub(super) fn member_present(nullable: bool, missing: bool) -> Option<bool> {
    if !missing { Some(true) } else if nullable { Some(false) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> width == dims,
))]
pub(super) fn vector_matches(width: i32, dims: u16) -> bool {
    width == dims as i32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 <= width <= u16::MAX,
    out matches Some(dims) ==> dims == width,
))]
pub(super) fn vector_dimensions(width: i32) -> Option<u16> {
    if width < 0 || width > u16::MAX as i32 { None } else { Some(width as u16) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> scale >= 0,
    out matches Some(value) ==> value == scale,
))]
pub(super) fn decimal_scale(scale: i8) -> Option<u32> {
    if scale < 0 { None } else { Some(scale as u32) }
}

/// Both vector components and point coordinates must be unmarked physical floats.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> expected_float && !marked,
))]
pub(super) fn plain_component(expected_float: bool, marked: bool) -> bool {
    expected_float && !marked
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_complete_ordered_pair_can_address_the_buffer() {
        assert_eq!(row_span(&[0, 2, 2], 1, 2), Some(2..2));
        assert_eq!(row_span(&[0, 2], 0, 1), None);
        assert_eq!(row_span(&[-1, 2], 0, 2), None);
        assert_eq!(row_span(&[2, 1], 0, 2), None);
        assert_eq!(row_span(&[0], 0, 0), None);
        assert_eq!(row_span(&[0, 1], usize::MAX, 1), None);
    }

    #[test]
    fn a_fixed_span_must_fit_even_at_the_last_address() {
        assert_eq!(fixed_span(2, 3, 9), Some(6..9));
        assert_eq!(fixed_span(2, 3, 8), None);
        assert_eq!(fixed_span(usize::MAX, 1, usize::MAX), None);
        assert_eq!(fixed_span(usize::MAX, 2, usize::MAX), None);
        assert_eq!(fixed_span(usize::MAX, 0, 0), Some(0..0));
    }

    #[test]
    fn only_a_nullable_member_can_be_skipped() {
        assert_eq!(member_present(false, true), None);
        assert_eq!(member_present(true, true), Some(false));
        assert_eq!(member_present(false, false), Some(true));
        assert_eq!(member_present(true, false), Some(true));
    }

    #[test]
    fn declaration_conversions_preserve_the_representable_boundaries() {
        assert_eq!(decimal_scale(-1), None);
        assert_eq!(decimal_scale(0), Some(0));
        assert_eq!(vector_dimensions(-1), None);
        assert_eq!(vector_dimensions(65535), Some(u16::MAX));
        assert_eq!(vector_dimensions(65536), None);
        assert!(vector_matches(65535, u16::MAX));
        assert!(!vector_matches(-1, u16::MAX));
        assert!(!plain_component(true, true));
        assert!(!plain_component(false, false));
        assert!(plain_component(true, false));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (rows != nulls),
))]
pub(super) fn has_live_rows(rows: usize, nulls: usize) -> bool {
    nulls != rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (lon && lat && plain),
))]
pub(super) fn point_fields(lon: bool, lat: bool, plain: bool) -> bool {
    plain && lon && lat
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (micros && zone),
))]
pub(super) fn instant_type(micros: bool, zone: bool) -> bool {
    zone && micros
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        None => parents_missing == 0 && !nullable && nulls > 0,
        Some(whole) => whole == (parents_missing == 0) && (!whole || nullable || nulls == 0),
    },
))]
pub(super) fn whole_member(parents_missing: usize, nullable: bool, nulls: usize) -> Option<bool> {
    if parents_missing != 0 { return Some(false); }
    match member_present(nullable, nulls != 0) {
        None => None,
        Some(_) => Some(true),
    }
}
