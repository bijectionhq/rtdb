//! Put runs, layout admission and checked scratch reservations.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn singleton(start: usize, end: usize) -> bool {
    start + 1 == end
}

pub open spec fn batchable(start: usize, end: usize) -> bool {
    start + 1 < end
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start < usize::MAX,
    ensures out <==> (singleton(start, end)),
))]
pub(crate) fn single_document(start: usize, end: usize) -> bool {
    end == start + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start < usize::MAX,
    ensures out <==> (batchable(start, end)),
))]
pub(crate) fn gather_run(start: usize, end: usize) -> bool {
    end > start + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (plain && !unsigned),
))]
pub(crate) fn scalar_field(plain: bool, unsigned: bool) -> bool {
    plain && !unsigned
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows != 0 && nulls == 0),
))]
pub(crate) fn whole_page(rows: usize, nulls: usize) -> bool {
    rows != 0 && nulls == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if rows + additional <= usize::MAX { Some((rows + additional) as usize) } else { None },
))]
pub(crate) fn total_rows(rows: usize, additional: usize) -> Option<usize> {
    rows.checked_add(additional)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes + size * 4 <= usize::MAX {
        Some((bytes + size * 4) as usize)
    } else { None },
))]
pub(crate) fn copy_charge(bytes: usize, size: usize) -> Option<usize> {
    match size.checked_mul(4) {
        Some(cost) => bytes.checked_add(cost),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes + size * 16 <= usize::MAX {
        Some((bytes + size * 16) as usize)
    } else { None },
))]
pub(crate) fn declaration_charge(bytes: usize, size: usize) -> Option<usize> {
    match size.checked_mul(16) {
        Some(cost) => bytes.checked_add(cost),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if 4096usize + size * 256 <= usize::MAX {
        Some((4096usize + size * 256) as usize)
    } else { None },
))]
pub(crate) fn layout_charge(size: usize) -> Option<usize> {
    match size.checked_mul(256) {
        Some(cost) => 4096usize.checked_add(cost),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if 4096usize + size * 64 <= usize::MAX {
        Some((4096usize + size * 64) as usize)
    } else { None },
))]
pub(crate) fn header_charge(size: usize) -> Option<usize> {
    match size.checked_mul(64) {
        Some(cost) => 4096usize.checked_add(cost),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (retained <= 4096),
))]
pub(crate) fn interleave_source(retained: usize) -> bool {
    retained <= 4096
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (from_times && to_times),
))]
pub(crate) fn direct_intervals(from_times: bool, to_times: bool) -> bool {
    from_times && to_times
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_fields && !repeats),
))]
pub(crate) fn same_layout_run(same_fields: bool, repeats: bool) -> bool {
    same_fields && !repeats
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if unchanged { None } else { prior },
))]
pub(crate) fn moved_from<T>(prior: Option<T>, unchanged: bool) -> Option<T> {
    if unchanged { None } else { prior }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires row < len,
    ensures
        out is Some <==> (same_fields && row + 1 < len),
        out matches Some(next) ==> next == row + 1,
))]
pub(crate) fn lookahead(row: usize, len: usize, same_fields: bool) -> Option<usize> {
    if same_fields && row + 1 < len { Some(row + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match found { Some(index) => (index, false), None => (count, true) },
))]
pub(crate) fn source_index(found: Option<usize>, count: usize) -> (usize, bool) {
    match found {
        Some(index) => (index, false),
        None => (count, true),
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum Run { Slice, Gather, Interleave }

/// A foreign source rules out gathering. A gap rules out slicing even if later offsets line up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Interleave) <==> (!same || prior is Interleave),
    (out is Slice) <==> (same && prior is Slice && first + position == offset),
    (out is Gather) <==> (same && !(prior is Interleave) && (prior is Gather || first + position != offset)),
))]
pub(crate) fn run_step(prior: Run, same: bool, first: usize, position: usize, offset: usize) -> Run {
    if !same { return Run::Interleave; }
    match prior {
        Run::Interleave => Run::Interleave,
        Run::Gather => Run::Gather,
        Run::Slice => match first.checked_add(position) {
            Some(expected) if expected == offset => Run::Slice,
            _ => Run::Gather,
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if exhausted || fault { Err(error) } else { Ok(None) },
))]
pub(crate) fn interleave_failure<T, E>(exhausted: bool, fault: bool, error: E) -> Result<Option<T>, E> {
    if exhausted || fault { Err(error) } else { Ok(None) }
}
