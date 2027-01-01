//! Decisions for lending scalar spans and detaching fragments.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn addressable(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}

pub open spec fn reach(start: int, end: int) -> int { end - start }

// lean-link: column_charge = RTDB.Read.ColumnCharge.lentMetadata
pub open spec fn lent_metadata(held: nat, descriptor: nat, logical: nat) -> nat {
    held + descriptor + logical
}
}

/// Scratch for the views being built, separate from the retained descriptors.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == addressable(width as int * 256)))]
pub(crate) fn charge(width: usize) -> Option<usize> {
    width.checked_mul(256)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (end <= length && same && scalar && !bottom),
))]
// lean-link: column_charge = RTDB.Read.ColumnCharge.lendable
pub(crate) fn lends_column(end: usize, length: usize, same: bool, scalar: bool, bottom: bool) -> bool {
    same && scalar && !bottom && end <= length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (nulls > 0 && variable)))]
pub(crate) fn reads_nulls(nulls: usize, variable: bool) -> bool {
    variable && nulls != 0
}

/// Only a null slot is measured. A nonempty hidden payload rules out borrowing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (payload is Some && payload->0 > 0),
))]
pub(crate) fn hides_bytes(payload: Option<usize>) -> bool {
    match payload { Some(bytes) => bytes != 0, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == addressable(lent_metadata(held as nat, descriptor as nat, logical as nat) as int),
    out matches Some(total) ==> held <= total && descriptor <= total && logical <= total,
))]
pub(crate) fn metadata_after(held: usize, descriptor: usize, logical: usize) -> Option<usize> {
    let subtotal = held.checked_add(descriptor)?;
    subtotal.checked_add(logical)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (rows == length)))]
pub(crate) fn is_whole_column(rows: usize, length: usize) -> bool { rows == length }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    reserved <= out, buffer <= out, out == reserved || out == buffer,
))]
pub(crate) fn larger_backing(reserved: usize, buffer: usize) -> usize {
    if reserved < buffer { buffer } else { reserved }
}

/// Boundaries are enumerated in order, followed by the batch length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= end,
    ensures out == reach(start as int, end as int),
))]
pub(crate) fn fragment_rows(start: usize, end: usize) -> usize { end - start }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn lending_needs_an_addressable_scalar_and_no_concealed_bytes() {
        assert!(lends_column(3, 3, true, true, false));
        assert!(!lends_column(4, 3, true, true, false));
        assert!(!lends_column(3, 3, false, true, false));
        assert!(!lends_column(3, 3, true, false, false));
        assert!(!lends_column(3, 3, true, true, true));
        assert!(reads_nulls(1, true));
        assert!(!reads_nulls(1, false) && !reads_nulls(0, true));
        assert!(!hides_bytes(None) && !hides_bytes(Some(0)) && hides_bytes(Some(1)));
        assert!(is_whole_column(3, 3) && !is_whole_column(2, 3));
    }

    #[test]
    fn descriptors_and_logical_types_share_the_last_addressable_byte() {
        assert_eq!(metadata_after(usize::MAX - 3, 1, 2), Some(usize::MAX));
        assert_eq!(metadata_after(usize::MAX - 3, 1, 3), None);
        assert_eq!(metadata_after(usize::MAX, 1, 0), None);
        assert_eq!(charge(usize::MAX / 256 + 1), None);
        assert_eq!(charge(2), Some(512));
        assert_eq!(larger_backing(9, 8), 9);
        assert_eq!(larger_backing(8, 9), 9);
        assert_eq!(fragment_rows(2, 2) + fragment_rows(2, 8), 6);
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0 && columns_fit && held),
))]
pub(crate) fn valid_gather(count: usize, columns_fit: bool, held: bool) -> bool {
    count > 0 && columns_fit && held
}

#[test]
fn gather_requires_positions_and_both_bounds() {
    assert!(valid_gather(1, true, true));
    assert!(!valid_gather(0, true, true));
    assert!(!valid_gather(1, false, true));
    assert!(!valid_gather(1, true, false));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (compact && sources <= rows),
))]
pub(crate) fn try_scalars(compact: bool, sources: usize, rows: usize) -> bool {
    compact && rows >= sources
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (length >= rows && storage && field && logical),
))]
pub(crate) fn uniform_source(length: usize, rows: usize, storage: bool, field: bool, logical: bool) -> bool {
    rows <= length && storage && field && logical
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == addressable(sources as int * width as int + 4096),
))]
pub(crate) fn scalar_descriptors(sources: usize, width: usize) -> Option<usize> {
    let table = sources.checked_mul(width)?;
    table.checked_add(4096)
}

/// Variable-width arrays need a terminal offset even for zero rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == addressable(8 * (rows as int + 1)),
))]
pub(crate) fn scalar_offsets(rows: usize) -> Option<usize> {
    rows.checked_add(1)?.checked_mul(8)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    rows <= 8 * out < rows + 8,
))]
pub(crate) fn validity_bytes(rows: usize) -> usize {
    let whole = rows / 8;
    if rows % 8 == 0 { whole } else { whole + 1 }
}

#[test]
fn scalar_gather_requires_compact_custody_and_uniform_sources() {
    assert!(try_scalars(true, 2, 2));
    assert!(!try_scalars(false, 2, 2));
    assert!(!try_scalars(true, 3, 2));
    assert!(uniform_source(2, 2, true, true, true));
    assert!(!uniform_source(1, 2, true, true, true));
    assert!(!uniform_source(2, 2, false, true, true));
    assert!(!uniform_source(2, 2, true, false, true));
    assert!(!uniform_source(2, 2, true, true, false));
}

#[test]
fn scalar_scratch_accounts_for_alignment_terminal_offset_and_partial_bytes() {
    assert_eq!(scalar_descriptors(2, 16), Some(4128));
    assert_eq!(scalar_descriptors(usize::MAX - 4096, 1), Some(usize::MAX));
    assert_eq!(scalar_descriptors(usize::MAX, 1), None);
    assert_eq!(scalar_descriptors(usize::MAX, 2), None);
    assert_eq!(scalar_offsets(0), Some(8));
    assert_eq!(scalar_offsets(usize::MAX / 8), None);
    assert_eq!(scalar_offsets(usize::MAX), None);
    assert_eq!(validity_bytes(0), 0);
    assert_eq!(validity_bytes(8), 1);
    assert_eq!(validity_bytes(9), 2);
    assert_eq!(validity_bytes(usize::MAX), usize::MAX / 8 + 1);
}
