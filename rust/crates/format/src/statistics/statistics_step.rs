//! Selection offsets, clipped run spans and presence counts.

#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn absolute(offset: usize, relative: usize) -> int {
        offset as int + relative as int
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires offset as int + relative as int <= usize::MAX as int,
    ensures out as int == absolute(offset, relative),
))]
pub(crate) fn absolute_row(offset: usize, relative: usize) -> usize {
    offset + relative
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires row >= offset,
    ensures absolute(offset, out) == row as int,
))]
pub(crate) fn relative_row(row: usize, offset: usize) -> usize {
    row - offset
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nulls != 0),
))]
pub(crate) fn parent_has_nulls(nulls: usize) -> bool {
    nulls != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires run_end >= offset,
    ensures out as int == if (run_end as int - offset as int) < (end as int) { run_end as int - offset as int } else { end as int },
))]
pub(crate) fn visible_end(run_end: usize, offset: usize, end: usize) -> usize {
    let local = run_end - offset;
    if local < end { local } else { end }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires end > 0,
    ensures out as int + 1 == end,
))]
pub(crate) fn last_row(end: usize) -> usize {
    end - 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (selected > 0),
))]
pub(crate) fn selected_run(selected: usize) -> bool {
    selected > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count as int + selected as int <= usize::MAX as int,
    ensures out as int == count as int + selected as int,
))]
pub(crate) fn add_present(count: usize, selected: usize) -> usize {
    count + selected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((flat || list) && same_layout && !annotated),
))]
pub(crate) fn validity_suffices(flat: bool, list: bool, same_layout: bool, annotated: bool) -> bool {
    (flat || list) && same_layout && !annotated
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires nulls <= rows,
    ensures out as int + nulls as int == rows,
))]
pub(crate) fn valid_cells(rows: usize, nulls: usize) -> usize {
    rows - nulls
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (remaining == 0),
))]
pub(crate) fn bloom_filled(remaining: usize) -> bool {
    remaining == 0
}
