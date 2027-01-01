//! Where the bytes of a column lie for its rows, and what a clear copy of it may cost.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the next view of a list or a text says of the cells in front of it.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ViewStep {
    /// The view leaves a gap, goes back or lies under a null.
    Misplaced,
    /// The end of the view exceeds memory.
    Overflow,
    /// The next view has to begin here.
    Next(usize),
}

#[cfg(verus_keep_ghost)]
verus! {

/// A view that begins at `end` and is `length` long.
pub(crate) open spec fn placed(end: usize, length: usize) -> ViewStep {
    if end + length > usize::MAX { ViewStep::Overflow } else { ViewStep::Next((end + length) as usize) }
}

/// What a copy is charged for its descriptors.
// lean-link: column_charge = RTDB.Read.ColumnCharge.copyDescriptors
pub open spec fn base_charge_spec(field: nat, rows: nat) -> nat {
    field * 8 + rows * 64 + 4096
}

// lean-link: column_charge = RTDB.Read.ColumnCharge.estimatedBytes
pub open spec fn add_estimate_spec(prior: nat, estimate: nat) -> nat {
    prior + estimate
}

/// The hidden rows of a sparse union name its first leg.
pub(crate) open spec fn hidden_well(seen: bool, named: bool, first: bool) -> bool { seen || named == first }

}

/// The fast path requires a zero offset, no nulls and no validity bitmap.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !has_bitmap && offset == 0 && null_count == 0,
))]
pub(crate) fn can_skip_buffers(offset: usize, null_count: usize, has_bitmap: bool) -> bool {
    offset == 0 && null_count == 0 && !has_bitmap
}

/// A list can use the whole child only when both offsets are present and span it exactly.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (match (first, last) {
        (Some(start), Some(end)) => start == 0 && end as int == items as int,
        _ => false,
    }),
))]
pub(crate) fn list_spans_child(first: Option<i32>, last: Option<i32>, items: usize) -> bool {
    let (Some(start), Some(end)) = (first, last) else { return false };
    start == 0 && end >= 0 && end as usize == items
}

/// Whether an array has a null at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (null_count != 0),
))]
pub(crate) fn hides_rows(null_count: usize) -> bool { null_count != 0 }

/// Whether two arrays state the same rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (left == right),
))]
pub(crate) fn rows_agree(left: usize, right: usize) -> bool { left == right }

/// Whether a bitmap begins inside a byte, so that its writer moves it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (offset % 8 != 0),
))]
pub(crate) fn begins_inside_byte(offset: usize) -> bool { offset % 8 != 0 }

/// The charge of the descriptors of a copy, before its cells.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> base_charge_spec(field as nat, rows as nat) <= usize::MAX,
    out matches Some(n) ==> n == base_charge_spec(field as nat, rows as nat),
))]
pub(crate) fn base_charge(field: usize, rows: usize) -> Option<usize> {
    let Some(fields) = field.checked_mul(8) else { return None };
    let Some(cells) = rows.checked_mul(64) else { return None };
    let Some(bytes) = fields.checked_add(cells) else { return None };
    bytes.checked_add(4096)
}

/// A stored page already supplies a per-cell allocation estimate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> add_estimate_spec(prior as nat, estimate as nat) <= usize::MAX,
    out matches Some(n) ==> n == add_estimate_spec(prior as nat, estimate as nat),
))]
pub(crate) fn add_estimate(prior: usize, estimate: usize) -> Option<usize> {
    prior.checked_add(estimate)
}

/// The charge once `held` bytes of cells are copied. A copy grows by doubling, and both allocations live for a while.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out { Some(n) => n as int == charged + held * 4, None => charged + held * 4 > usize::MAX },
))]
pub(crate) fn cell_charge(charged: usize, held: usize) -> Option<usize> {
    let Some(bytes) = held.checked_mul(4) else { return None };
    add_estimate(charged, bytes)
}

/// The place of `count` cells of one width.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out { Some(n) => n as int == count * width, None => count * width > usize::MAX },
))]
pub(crate) fn scaled(count: usize, width: usize) -> Option<usize> { count.checked_mul(width) }

/// The bytes of the rows of a slice in a buffer of cells of one width.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some((start, end)) => start as int == offset * width && end as int == offset * width + rows * width,
        None => offset * width > usize::MAX || rows * width > usize::MAX || offset * width + rows * width > usize::MAX,
    },
))]
pub(crate) fn cell_span(offset: usize, width: usize, rows: usize) -> Option<(usize, usize)> {
    let Some(start) = offset.checked_mul(width) else { return None };
    let Some(length) = rows.checked_mul(width) else { return None };
    match start.checked_add(length) {
        Some(end) => Some((start, end)),
        None => None,
    }
}

/// Whether the lists of a column take every item of its child.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (first == 0 && last == items),
))]
pub(crate) fn items_are_whole(first: usize, last: usize, items: usize) -> bool { first == 0 && last == items }

/// How many items lie between the first offset and the last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out { Some(n) => first + n == last, None => last < first },
))]
pub(crate) fn item_count(first: usize, last: usize) -> Option<usize> { last.checked_sub(first) }

/// The lists of a view follow each other without a gap, and a null has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if offset != end || (hidden && size != 0) { ViewStep::Misplaced } else { placed(end, size) },
))]
pub(crate) fn list_view_step(offset: usize, size: usize, end: usize, hidden: bool) -> ViewStep {
    if offset != end || (hidden && size != 0) { return ViewStep::Misplaced; }
    match end.checked_add(size) {
        Some(next) => ViewStep::Next(next),
        None => ViewStep::Overflow,
    }
}

/// The texts of a view follow each other in its buffers without a gap.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if at != buffer || offset != end { ViewStep::Misplaced } else { placed(end, length) },
))]
pub(crate) fn text_view_step(at: usize, offset: usize, length: usize, buffer: usize, end: usize) -> ViewStep {
    if at != buffer || offset != end { return ViewStep::Misplaced; }
    match end.checked_add(length) {
        Some(next) => ViewStep::Next(next),
        None => ViewStep::Overflow,
    }
}

/// Where the next text may begin: at the front of the next buffer once this one, of `held` bytes, is used up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    held == Some(end) && end != 0 && buffer < usize::MAX ==> out == ((buffer + 1) as usize, 0usize),
    held != Some(end) || end == 0 || buffer == usize::MAX ==> out == (buffer, end),
))]
pub(crate) fn text_cursor(buffer: usize, end: usize, held: Option<usize>) -> (usize, usize) {
    match held {
        Some(length) => if end != 0 && length == end && buffer < usize::MAX { (buffer + 1, 0) } else { (buffer, end) },
        None => (buffer, end),
    }
}

/// Whether the texts used up every buffer: the last one, of `held` bytes, to its end, or none where there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match held {
        Some(length) => length == end && buffer + 1 == buffers,
        None => end == 0 && buffers == 0,
    },
))]
pub(crate) fn texts_are_whole(buffer: usize, end: usize, held: Option<usize>, buffers: usize) -> bool {
    match held {
        Some(length) => length == end && buffers != 0 && buffer == buffers - 1,
        None => end == 0 && buffers == 0,
    }
}

/// Whether a row shows the leg of a sparse union. `None` where a hidden row names another leg than the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if hidden_well(seen, named, first) { Some(seen && named) } else { None },
))]
pub(crate) fn sparse_row(seen: bool, named: bool, first: bool) -> Option<bool> {
    if !seen && named != first { None } else { Some(seen && named) }
}

/// Whether a row names every entry of the dictionary.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (forall|entry: int| 0 <= entry < named@.len() ==> #[trigger] named@[entry]),
))]
pub(crate) fn all_named(named: &[bool]) -> bool {
    let mut entry = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            entry <= named@.len(),
            forall|before: int| 0 <= before < entry ==> #[trigger] named@[before],
        decreases named@.len() - entry,
    ))]
    while entry < named.len() {
        if !named[entry] { return false; }
        entry += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length > inline),
))]
pub(crate) fn external_text(length: u32, inline: u32) -> bool {
    length > inline
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!masked || parent == rows),
))]
pub(crate) fn parent_extent_valid(masked: bool, parent: usize, rows: usize) -> bool {
    !masked || parent == rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!dense || flags == rows),
))]
pub(crate) fn leg_extent_valid(dense: bool, flags: usize, rows: usize) -> bool {
    !dense || flags == rows
}

#[test]
fn view_and_mask_boundaries() {
    assert!(!external_text(12, 12));
    assert!(external_text(13, 12));
    assert!(parent_extent_valid(false, 0, 3));
    assert!(!parent_extent_valid(true, 2, 3));
    assert!(parent_extent_valid(true, 3, 3));
    assert!(leg_extent_valid(false, 2, 3));
    assert!(!leg_extent_valid(true, 2, 3));
    assert!(leg_extent_valid(true, 3, 3));
}
