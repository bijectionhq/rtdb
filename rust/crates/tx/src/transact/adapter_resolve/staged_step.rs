//! Emit one marker read for each run of equal IIDs in a sorted batch.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn present(index: usize, count: usize) -> bool {
    count > index
}

pub open spec fn at(ids: Seq<u128>, index: usize) -> Option<u128> {
    if index < ids.len() { Some(ids[index as int]) } else { None }
}

pub open spec fn run(ids: Seq<u128>, start: usize, end: usize, id: u128) -> bool {
    &&& start < end <= ids.len()
    &&& forall|i: int| start <= i < end ==> #[trigger] ids[i] == id
    &&& at(ids, end) != Some(id)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count >= 2,
))]
pub(crate) fn needs_sort(count: usize) -> bool {
    count > 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> present(index, count),
))]
pub(crate) fn has_marker(index: usize, count: usize) -> bool {
    index < count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == at(ids@, index),
))]
pub(crate) fn marker_at(ids: &[u128], index: usize) -> Option<u128> {
    if has_marker(index, ids.len()) { Some(ids[index]) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> candidate == Some(id),
))]
pub(crate) fn same_marker(candidate: Option<u128>, id: u128) -> bool {
    match candidate { Some(value) => value == id, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < usize::MAX,
    ensures out == index + 1,
))]
pub(crate) fn advance(index: usize) -> usize {
    index + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> at(ids@, index) == Some(id),
))]
pub(crate) fn continues(ids: &[u128], index: usize, id: u128) -> bool {
    same_marker(marker_at(ids, index), id)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start < ids@.len(), ids@[start as int] == id,
    ensures run(ids@, start, out, id),
))]
pub(crate) fn run_end(ids: &[u128], start: usize, id: u128) -> usize {
    let mut end = advance(start);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start < end <= ids@.len(),
            forall|i: int| start <= i < end ==> #[trigger] ids@[i] == id,
        decreases ids@.len() - end,
    ))]
    while continues(ids, end, id) {
        end = advance(end);
    }
    end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => start >= ids@.len(),
        Some((id, end)) => run(ids@, start, end, id),
    },
))]
pub(crate) fn next_marker(ids: &[u128], start: usize) -> Option<(u128, usize)> {
    match marker_at(ids, start) {
        None => None,
        Some(id) => Some((id, run_end(ids, start, id))),
    }
}
