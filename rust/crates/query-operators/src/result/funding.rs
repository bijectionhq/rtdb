//! Memory retained by an Arrow result page, including its schema and backing pages.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A zero-byte reservation may still own every buffer backing a borrowed array.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (bytes > 0 || backing > 0),
))]
pub(super) fn needs_page_backing(bytes: usize, backing: usize) -> bool {
    bytes != 0 || backing != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> declared == columns))]
pub(super) fn width_matches(columns: usize, declared: usize) -> bool {
    columns == declared
}

/// Before conversion, allow for eight copies of the logical type and field name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> prior + (logical + name) * 8 + 1024 <= usize::MAX,
    out matches Some(total) ==> total == prior + (logical + name) * 8 + 1024,
))]
pub(super) fn schema_bound(prior: usize, logical: usize, name: usize) -> Option<usize> {
    let field = match logical.checked_add(name) { Some(n) => n, None => return None };
    let copies = match field.checked_mul(8) { Some(n) => n, None => return None };
    let charge = match copies.checked_add(1024) { Some(n) => n, None => return None };
    prior.checked_add(charge)
}

/// Settle the provisional reservation using the actual Arrow field sizes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> prior + field + 32 <= usize::MAX,
    out matches Some(total) ==> total == prior + field + 32,
))]
pub(super) fn schema_bytes(prior: usize, field: usize) -> Option<usize> {
    match field.checked_add(32) {
        Some(charge) => prior.checked_add(charge),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> width * column + batch + 256 <= usize::MAX,
    out matches Some(total) ==> total == width * column + batch + 256,
))]
pub(super) fn page_bytes(width: usize, column: usize, batch: usize) -> Option<usize> {
    let columns = match width.checked_mul(column) { Some(n) => n, None => return None };
    let header = match batch.checked_add(256) { Some(n) => n, None => return None };
    columns.checked_add(header)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> layout * 4 + 512 <= usize::MAX,
    out matches Some(total) ==> total == layout * 4 + 512,
))]
pub(super) fn conform_scratch(layout: usize) -> Option<usize> {
    match layout.checked_mul(4) {
        Some(copies) => copies.checked_add(512),
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_page_without_bytes_or_backing_can_be_released() {
        assert!(!needs_page_backing(0, 0));
        assert!(needs_page_backing(0, 1));
        assert!(needs_page_backing(1, 0));
        assert!(needs_page_backing(1, 1));
        assert!(width_matches(0, 0));
        assert!(!width_matches(0, 1));
        assert!(!width_matches(1, 0));
    }

    #[test]
    fn schema_charges_include_prior_fields_and_stop_before_wrapping() {
        assert_eq!(schema_bound(256, 2, 3), Some(1320));
        assert_eq!(schema_bound(0, usize::MAX, 1), None);
        assert_eq!(schema_bound(0, 0, usize::MAX / 8 + 1), None);
        assert_eq!(schema_bound(usize::MAX - 1024, 0, 0), Some(usize::MAX));
        assert_eq!(schema_bound(usize::MAX - 1023, 0, 0), None);
        assert_eq!(schema_bytes(256, usize::MAX - 288), Some(usize::MAX));
        assert_eq!(schema_bytes(256, usize::MAX - 287), None);
    }

    #[test]
    fn an_empty_projection_still_funds_the_batch_header() {
        assert_eq!(page_bytes(0, usize::MAX, 7), Some(263));
        assert_eq!(page_bytes(1, usize::MAX - 263, 7), Some(usize::MAX));
        assert_eq!(page_bytes(1, usize::MAX - 262, 7), None);
        assert_eq!(page_bytes(2, usize::MAX, 0), None);
        assert_eq!(page_bytes(0, 0, usize::MAX), None);
        let last = (usize::MAX - 512) / 4;
        assert_eq!(conform_scratch(last), Some(usize::MAX - 3));
        assert_eq!(conform_scratch(last + 1), None);
    }
}
