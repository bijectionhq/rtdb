//! Positions, storage charges and recovery for a projected batch of keys.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A full span shares its descriptor.
/// A slice must cover exactly the requested number of rows of the declared layout.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (same_type && end <= available && start + rows == end),
    out matches Some(whole) ==> (whole <==> start == 0 && end == available),
))]
pub(super) fn share_span(start: usize, end: usize, rows: usize, available: usize, same_type: bool) -> Option<bool> {
    if !same_type || end > available || start > end || end - start != rows { return None; }
    Some(rows == available)
}

/// A failed or overflowing slice measurement gives no credit against retained storage.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match visible {
        Some(size) => charged > size * 2 + 4096 || largest > size * 2 + 4096,
        None => charged > 4096 || largest > 4096,
    },
))]
pub(super) fn compact_views(charged: usize, largest: usize, visible: Option<usize>) -> bool {
    let backing = if charged > largest { charged } else { largest };
    let bytes = match visible { Some(size) => size, None => 0 };
    super::batch_shape::excess_backing(backing, bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match positions {
        None => out == columns,
        Some(order) => out == order@.len(),
    },
))]
pub(super) fn projected_width(positions: Option<&[usize]>, columns: usize) -> usize {
    match positions {
        None => columns,
        Some(order) => order.len(),
    }
}

/// A projection may reorder columns and use one source more than once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (match positions {
        None => at < columns@.len(),
        Some(order) => at < order@.len() && order@[at as int] < columns@.len(),
    }),
    out matches Some((pos, column)) ==> (
        pos < columns@.len() && *column == columns@[pos as int]
        && match positions {
            None => pos == at,
            Some(order) => at < order@.len() && pos == order@[at as int],
        }
    ),
))]
#[allow(clippy::indexing_slicing, reason = "Both the projection and the source are bounds checked.")]
pub(super) fn source_column<'a, T>(columns: &'a [T], positions: Option<&[usize]>, at: usize) -> Option<(usize, &'a T)> {
    let pos = match positions {
        None => at,
        Some(order) => {
            if at >= order.len() { return None; }
            order[at]
        }
    };
    if pos >= columns.len() { return None; }
    Some((pos, &columns[pos]))
}

/// The gather reads the projected source positions, while detachment reads dense output positions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match positions {
        Some(order) => out@ == order@,
        None => out@ == dense@,
    },
))]
pub(super) fn gather_positions<'a>(positions: Option<&'a [usize]>, dense: &'a [usize]) -> &'a [usize] {
    match positions {
        Some(order) => order,
        None => dense,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> width * entry <= usize::MAX,
    out matches Some(bytes) ==> bytes == width * entry,
))]
pub(super) fn positions_bytes(width: usize, entry: usize) -> Option<usize> {
    width.checked_mul(entry)
}

/// Whole arrays share their descriptors, but the temporary views still need scratch space.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (metadata + logical <= usize::MAX
        && (whole || descriptors + descriptor <= usize::MAX)
        && descriptor * 4 + logical <= usize::MAX),
    out matches Some((meta, held, scratch)) ==> (
        meta == metadata + logical && scratch == descriptor * 4 + logical
        && held == (if whole { descriptors as int } else { descriptors + descriptor })
    ),
))]
pub(super) fn extend_charge(
    metadata: usize, descriptors: usize, logical: usize, descriptor: usize, whole: bool,
) -> Option<(usize, usize, usize)> {
    let meta = match metadata.checked_add(logical) { Some(bytes) => bytes, None => return None };
    let held = match descriptors.checked_add(if whole { 0 } else { descriptor }) {
        Some(bytes) => bytes,
        None => return None,
    };
    match super::batch_shape::key_scratch(descriptor, logical) {
        Some(scratch) => Some((meta, held, scratch)),
        None => None,
    }
}

/// After compaction the new array owners carry their own descriptor charges.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (compacted || metadata + descriptors <= usize::MAX),
    out matches Some(bytes) ==> bytes == (if compacted { metadata as int } else { metadata + descriptors }),
))]
pub(super) fn retained_bytes(metadata: usize, descriptors: usize, compacted: bool) -> Option<usize> {
    if compacted { Some(metadata) } else { metadata.checked_add(descriptors) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (picked < available)))]
pub(super) fn compact_first(picked: usize, available: usize) -> bool {
    picked < available
}

/// Only a memory refusal permits trying the next representation of the same keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> exhausted,
    out matches Err(kept) ==> kept == error,
))]
pub(super) fn retry_after<E>(exhausted: bool, error: E) -> Result<(), E> {
    if exhausted { Ok(()) } else { Err(error) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn borrowing_checks_shape_and_uses_the_larger_backing_measurement() {
        assert_eq!(share_span(0, 7, 7, 7, true), Some(true));
        assert_eq!(share_span(3, 7, 4, 7, true), Some(false));
        assert_eq!(share_span(3, 7, 5, 7, true), None);
        assert_eq!(share_span(3, 8, 5, 7, true), None);
        assert_eq!(share_span(7, 3, 0, 7, true), None);
        assert_eq!(share_span(0, 7, 7, 7, false), None);
        assert!(!compact_views(4096, 4096, None));
        assert!(compact_views(4097, 0, None));
        assert!(!compact_views(0, 4116, Some(10)));
        assert!(compact_views(0, 4117, Some(10)));
        assert!(!compact_views(usize::MAX, 1, Some(usize::MAX)));
    }

    #[test]
    fn source_order_may_repeat_and_detachment_uses_output_positions() {
        let source = [10, 20, 30];
        let positions: Option<&[usize]> = Some(&[2, 0, 2, 1]);
        let dense = [0, 1, 2, 3];
        assert_eq!(projected_width(positions, source.len()), 4);
        assert_eq!(projected_width(None, source.len()), 3);
        assert_eq!(gather_positions(positions, &dense), &[2, 0, 2, 1]);
        assert_eq!(gather_positions(None, &dense), &dense);
        assert_eq!(source_column(&source, positions, 0), Some((2, &30)));
        assert_eq!(source_column(&source, positions, 2), Some((2, &30)));
        assert_eq!(source_column(&source, None, 1), Some((1, &20)));
        assert_eq!(source_column(&source, positions, 4), None);
        assert_eq!(source_column(&source, Some(&[3]), 0), None);
        assert_eq!(source_column(&source, None, usize::MAX), None);
    }

    #[test]
    fn shared_descriptors_leave_the_lease_but_still_need_scratch() {
        let max = usize::MAX;
        assert_eq!(extend_charge(10, 7, 3, 5, false), Some((13, 12, 23)));
        assert_eq!(extend_charge(10, max, 3, 5, true), Some((13, max, 23)));
        assert_eq!(extend_charge(10, max, 3, 5, false), None);
        assert_eq!(extend_charge(max, 0, 1, 0, true), None);
        assert_eq!(extend_charge(0, 0, 0, max / 4 + 1, true), None);
        assert_eq!(retained_bytes(max, 1, true), Some(max));
        assert_eq!(retained_bytes(max, 1, false), None);
        assert_eq!(retained_bytes(13, 12, false), Some(25));
        assert_eq!(positions_bytes(max / 8 + 1, 8), None);
        assert_eq!(positions_bytes(3, 8), Some(24));
    }

    #[test]
    fn only_a_shorter_gather_tries_compaction_and_only_exhaustion_retries() {
        assert!(compact_first(2, 3));
        assert!(!compact_first(3, 3));
        assert!(!compact_first(4, 3));
        assert_eq!(retry_after(true, 1), Ok(()));
        assert_eq!(retry_after(false, 2), Err(2));
    }
}

/// A selected source retains its own charge when present, otherwise the enclosing batch owns it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match source { Some(lease) => lease, None => batch },
))]
pub(super) fn custody_step<T>(source: Option<T>, batch: T) -> T {
    match source {
        Some(lease) => lease,
        None => batch,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn selected_keys_retain_the_source_charge_before_the_batch_charge() {
    assert_eq!(custody_step(Some(1), 2), 1);
    assert_eq!(custody_step(None, 2), 2);
}

/// Only a full view can reuse the original descriptor without a slice allocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        whole ==> call_requires(share, ()),
        !whole ==> call_requires(slice, ()),
    ensures
        whole ==> call_ensures(share, (), out),
        !whole ==> call_ensures(slice, (), out),
))]
pub(super) fn view_step<T, A: FnOnce() -> T, B: FnOnce() -> T>(whole: bool, share: A, slice: B) -> T {
    if whole { share() } else { slice() }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_whole_views_share_the_descriptor() {
    assert_eq!(view_step(true, || 1, || panic!()), 1);
    assert_eq!(view_step(false, || panic!(), || 2), 2);
}
