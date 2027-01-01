#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::algebra::cut;

use crate::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn increasing(bounds: Seq<Timestamp>) -> bool {
        forall|i: int, j: int| 0 <= i < j < bounds.len()
            ==> #[trigger] bounds[i].0 < #[trigger] bounds[j].0
    }

    pub open spec fn valid_ceiling(bounds: Seq<Timestamp>, ceilings: Seq<Timestamp>) -> bool {
        bounds.len() == ceilings.len() + 1
            && bounds.len() >= 2
            && bounds[0].0 == i64::MIN && bounds[bounds.len() - 1].0 == i64::MAX
            && increasing(bounds)
    }

    pub open spec fn separates(bounds: Seq<Timestamp>, ceilings: Seq<Timestamp>, at: i64) -> bool {
        forall|i: int| 0 < i < ceilings.len() && #[trigger] bounds[i].0 == at
            ==> ceilings[i - 1].0 != ceilings[i].0
    }

    pub open spec fn normal(bounds: Seq<Timestamp>, ceilings: Seq<Timestamp>) -> bool {
        forall|i: int| 0 < i < ceilings.len() ==> #[trigger] ceilings[i - 1].0 != ceilings[i].0
    }

    pub closed spec fn has_boundary(bounds: Seq<Timestamp>, at: i64) -> bool {
        exists|i: int| 0 <= i < bounds.len() && #[trigger] bounds[i].0 == at
    }

    spec fn original_index(index: int, removed: int) -> int {
        if index < removed { index } else { index + 1 }
    }

    pub open spec fn covers(bounds: Seq<Timestamp>, index: int, point: i64) -> bool {
        0 <= index && index + 1 < bounds.len()
            && bounds[index].0 <= point < bounds[index + 1].0
    }

    pub open spec fn before(bound: Timestamp, at: Timestamp, inclusive: bool) -> bool {
        bound.0 < at.0 || (inclusive && bound.0 == at.0)
    }

    pub open spec fn meets(bounds: Seq<Timestamp>, cell: int, lower: Timestamp, upper: Timestamp) -> bool {
        bounds[cell].0 < upper.0 && lower.0 < bounds[cell + 1].0
    }

    pub open spec fn contains(span: (Timestamp, Timestamp), point: i64) -> bool {
        span.0.0 <= point < span.1.0
    }

    pub proof fn disjoint_cells(bounds: Seq<Timestamp>, left: int, right: int, point: i64)
        requires increasing(bounds), covers(bounds, left, point), covers(bounds, right, point)
        ensures left == right
    {
        if left < right {
            assert(bounds[left + 1].0 <= bounds[right].0);
        } else if right < left {
            assert(bounds[right + 1].0 <= bounds[left].0);
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        increasing(bounds@), bounds@.len() >= 2,
        bounds@[0].0 == i64::MIN, bounds@[bounds@.len() - 1].0 == i64::MAX,
    ensures
        out <= bounds@.len(),
        forall|i: int| 0 <= i < out ==> before(#[trigger] bounds@[i], at, inclusive),
        forall|i: int| out <= i < bounds@.len() ==> !before(#[trigger] bounds@[i], at, inclusive),
))]
fn boundary_index(bounds: &[Timestamp], at: Timestamp, inclusive: bool) -> usize {
    if at.0 == i64::MIN {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 < i < bounds@.len() implies !before(#[trigger] bounds@[i], at, inclusive) by {
                assert(bounds@[0].0 < bounds@[i].0);
            }
        }
        return if inclusive { 1 } else { 0 };
    }
    if at.0 == i64::MAX {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < bounds@.len() - 1 implies before(#[trigger] bounds@[i], at, inclusive) by {
                assert(bounds@[i].0 < bounds@[bounds@.len() - 1].0);
            }
        }
        return if inclusive { bounds.len() } else { bounds.len() - 1 };
    }
    if bounds.len() == 2 { return 1; }
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == before(*bound, at, inclusive)))]
        |bound: &Timestamp| -> bool { bound.0 < at.0 || (inclusive && bound.0 == at.0) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|bound: Timestamp| before(bound, at, inclusive)) }
    let index = cut::partition_point(bounds, test);
    index
}

/// The first and last cells needed for the view. An empty interval still uses one cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires valid_ceiling(bounds@, ceilings@), lower.0 <= upper.0,
    ensures
        out.0 <= out.1 < ceilings@.len(),
        lower.0 == upper.0 ==> out.0 == out.1
            && (if lower.0 == i64::MAX { out.0 + 1 == ceilings@.len() }
                else { covers(bounds@, out.0 as int, lower.0) }),
        lower.0 < upper.0 ==> forall|cell: int| 0 <= cell < ceilings@.len() ==>
            (out.0 <= cell <= out.1) == #[trigger] meets(bounds@, cell, lower, upper),
))]
pub(crate) fn cell_window(
    bounds: &[Timestamp],
    ceilings: &[Timestamp],
    lower: Timestamp,
    upper: Timestamp,
) -> (usize, usize) {
    if ceilings.len() == 1 {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(bounds@.len() == 2);
            assert(lower.0 < upper.0 ==> meets(bounds@, 0, lower, upper));
        }
        return (0, 0);
    }
    let lower_cut = boundary_index(bounds, lower, true);
    let preceding = lower_cut - 1;
    let last_cell = ceilings.len() - 1;
    let first = if preceding < last_cell {
        preceding
    } else {
        last_cell
    };
    if lower.0 == upper.0 {
        return (first, first);
    }
    let upper_cut = boundary_index(bounds, upper, false);
    let last = upper_cut - 1;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(before(bounds@[first as int], upper, false));
        assert(!before(bounds@[bounds@.len() - 1], upper, false));
        assert(first <= last);
        assert forall|cell: int| 0 <= cell < ceilings@.len()
            implies (first <= cell <= last) == #[trigger] meets(bounds@, cell, lower, upper) by {
            assert(before(bounds@[cell], upper, false) == (cell < upper_cut));
            assert(before(bounds@[cell + 1], lower, true) == (cell + 1 < lower_cut));
        }
    }
    (first, last)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cell.0.0 <= cell.1.0, query.0.0 <= query.1.0, cell.0.0 <= query.1.0, query.0.0 <= cell.1.0,
    ensures
        out.0.0 <= out.1.0,
        out.0.0 == if cell.0.0 > query.0.0 { cell.0.0 } else { query.0.0 },
        out.1.0 == if cell.1.0 < query.1.0 { cell.1.0 } else { query.1.0 },
        forall|point: i64| #[trigger] contains(out, point) == (contains(cell, point) && contains(query, point)),
))]
pub(crate) fn clip_cell(
    cell: (Timestamp, Timestamp),
    query: (Timestamp, Timestamp),
) -> (Timestamp, Timestamp) {
    let (cell_lower, cell_upper) = cell;
    let (query_lower, query_upper) = query;
    let lower = if cell_lower.0 > query_lower.0 {
        cell_lower
    } else {
        query_lower
    };
    let upper = if cell_upper.0 < query_upper.0 {
        cell_upper
    } else {
        query_upper
    };
    (lower, upper)
}

/// The part of one cell within the span `query`, with the time that ends it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        bounds@.len() == ceilings@.len() + 1, cell < ceilings@.len(), query.0.0 <= query.1.0,
        bounds@[cell as int].0 <= bounds@[cell + 1].0, bounds@[cell as int].0 <= query.1.0, query.0.0 <= bounds@[cell + 1].0,
    ensures
        out.0.0 <= out.1.0,
        out.0.0 == if bounds@[cell as int].0 > query.0.0 { bounds@[cell as int].0 } else { query.0.0 },
        out.1.0 == if bounds@[cell + 1].0 < query.1.0 { bounds@[cell + 1].0 } else { query.1.0 },
        out.2 == ceilings@[cell as int],
))]
pub(crate) fn cell_in(
    bounds: &[Timestamp], ceilings: &[Timestamp], cell: usize, query: (Timestamp, Timestamp),
) -> (Timestamp, Timestamp, Timestamp) {
    let (lower, upper) = clip_cell((bounds[cell], bounds[cell + 1]), query);
    (lower, upper, ceilings[cell])
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires start <= end <= old(values)@.len(),
    ensures
        final(values)@.len() == old(values)@.len() - (end - start),
        forall|i: int| 0 <= i < final(values)@.len() ==> #[trigger] final(values)@[i]
            == old(values)@[if i < start { i } else { i + (end - start) }],
))]
fn discard_span(values: &mut Vec<Timestamp>, start: usize, end: usize) {
    if start == end {
        return;
    }
    let gap = end - start;
    let original_len = values.len();
    let retained_len = original_len - gap;
    let mut cursor = start;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            original_len == old(values)@.len(),
            gap == end - start && 0 < gap,
            retained_len == original_len - gap,
            start <= cursor <= retained_len,
            values@.len() == original_len,
            forall|i: int| 0 <= i < cursor ==> #[trigger] values@[i]
                == old(values)@[if i < start { i } else { i + gap }],
            forall|i: int| cursor <= i < original_len ==> #[trigger] values@[i] == old(values)@[i],
        decreases retained_len - cursor,
    ))]
    while cursor < retained_len {
        values[cursor] = values[cursor + gap];
        cursor += 1;
    }
    values.truncate(retained_len);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires valid_ceiling(old(bounds)@, old(ceilings)@),
    ensures
        valid_ceiling(final(bounds)@, final(ceilings)@),
        out < final(bounds)@.len() && final(bounds)@[out as int].0 == at.0,
        forall|i: int| 0 <= i < old(bounds)@.len() && (#[trigger] old(bounds)@[i]).0 < at.0
            ==> i < final(bounds)@.len() && final(bounds)@[i] == old(bounds)@[i],
        forall|i: int| 0 <= i < final(bounds)@.len() && (#[trigger] final(bounds)@[i]).0 != at.0
            ==> has_boundary(old(bounds)@, final(bounds)@[i].0),
        forall|point: i64, i: int, j: int|
            #[trigger] covers(old(bounds)@, i, point) && #[trigger] covers(final(bounds)@, j, point)
            ==> old(ceilings)@[i] == final(ceilings)@[j],
))]
fn split_at(bounds: &mut Vec<Timestamp>, ceilings: &mut Vec<Timestamp>, at: Timestamp) -> usize {
    let index = boundary_index(bounds.as_slice(), at, false);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(!before(bounds@[bounds@.len() - 1], at, false));
    }
    if bounds[index].0 != at.0 {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(bounds@[0].0 <= at.0);
        }
        let ceiling = ceilings[index - 1];
        bounds.insert(index, at);
        ceilings.insert(index, ceiling);
        #[cfg(verus_keep_ghost)]
        proof! {
            characterize_insert(old(bounds)@, bounds@, index as int, at);
            characterize_insert(old(ceilings)@, ceilings@, index as int, ceiling);
            split_preserves(old(bounds)@, old(ceilings)@, bounds@, ceilings@, index as int, at);
            reveal(has_boundary);
            let new_bounds = bounds@;
            assert forall|i: int| 0 <= i < new_bounds.len() && (#[trigger] new_bounds[i]).0 != at.0
                implies has_boundary(old(bounds)@, new_bounds[i].0) by {
                let source = if i < index { i } else { i - 1 };
                assert(0 <= source < old(bounds)@.len());
                assert(old(bounds)@[source] == new_bounds[i]);
            }
        }
    } else {
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(has_boundary);
            assert forall|i: int| 0 <= i < bounds@.len() && (#[trigger] bounds@[i]).0 != at.0
                implies has_boundary(old(bounds)@, bounds@[i].0) by {
                assert(old(bounds)@[i] == bounds@[i]);
            }
        }
    }
    index
}

/// Overwrites the valid-time span and retains the ceilings on either side.
#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
#[cfg_attr(verus_keep_ghost, verifier::rlimit(80))]
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires valid_ceiling(old(bounds)@, old(ceilings)@), lower.0 <= upper.0,
    ensures
        valid_ceiling(final(bounds)@, final(ceilings)@),
        forall|i: int| 0 < i < final(ceilings)@.len()
            && (#[trigger] final(bounds)@[i]).0 != lower.0 && final(bounds)@[i].0 != upper.0
            ==> has_boundary(old(bounds)@, final(bounds)@[i].0)
                && (final(bounds)@[i].0 < lower.0 || upper.0 < final(bounds)@[i].0),
        forall|point: i64, j: int| lower.0 <= point < upper.0 && #[trigger] covers(final(bounds)@, j, point)
            ==> final(ceilings)@[j] == system_from,
        forall|point: i64, i: int, j: int|
            (point < lower.0 || point >= upper.0)
            && #[trigger] covers(old(bounds)@, i, point) && #[trigger] covers(final(bounds)@, j, point)
            ==> old(ceilings)@[i] == final(ceilings)@[j],
))]
pub(crate) fn overwrite(
    bounds: &mut Vec<Timestamp>,
    ceilings: &mut Vec<Timestamp>,
    lower: Timestamp,
    upper: Timestamp,
    system_from: Timestamp,
) {
    if lower.0 == upper.0 {
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(has_boundary);
            assert forall|i: int| 0 < i < ceilings@.len() && (#[trigger] bounds@[i]).0 != lower.0
                implies has_boundary(old(bounds)@, bounds@[i].0)
                    && (bounds@[i].0 < lower.0 || upper.0 < bounds@[i].0) by {
                assert(old(bounds)@[i] == bounds@[i]);
            }
        }
        return;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(lower.0 < upper.0); }
    let start = split_at(bounds, ceilings, lower);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost lower_bounds = bounds@; let ghost lower_ceilings = ceilings@; }
    let end = split_at(bounds, ceilings, upper);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost split_bounds = bounds@; let ghost split_ceilings = ceilings@; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bounds@[start as int].0 == lower.0);
        assert(bounds@[end as int].0 == upper.0);
        assert(start < end);
    }
    ceilings[start] = system_from;
    discard_span(bounds, start + 1, end);
    discard_span(ceilings, start + 1, end);
    #[cfg(verus_keep_ghost)]
    proof! {
        overwritten(
            old(bounds)@, old(ceilings)@, lower_bounds, lower_ceilings,
            split_bounds, split_ceilings, bounds@, ceilings@, start as int, end as int, lower.0, upper.0, system_from,
        );
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        valid_ceiling(old(bounds)@, old(ceilings)@),
        0 < boundary < old(ceilings)@.len(),
        boundary < usize::MAX,
        old(ceilings)@[boundary as int - 1] == old(ceilings)@[boundary as int],
    ensures
        valid_ceiling(final(bounds)@, final(ceilings)@),
        final(bounds)@.len() + 1 == old(bounds)@.len(),
        separates(final(bounds)@, final(ceilings)@, old(bounds)@[boundary as int].0),
        forall|at: i64| #[trigger] separates(old(bounds)@, old(ceilings)@, at)
            ==> separates(final(bounds)@, final(ceilings)@, at),
        forall|point: i64, old_cell: int, new_cell: int|
            #[trigger] covers(old(bounds)@, old_cell, point)
                && #[trigger] covers(final(bounds)@, new_cell, point)
            ==> old(ceilings)@[old_cell] == final(ceilings)@[new_cell],
))]
fn merge_equal_boundary(
    bounds: &mut Vec<Timestamp>,
    ceilings: &mut Vec<Timestamp>,
    boundary: usize,
) {
    discard_span(bounds, boundary, boundary + 1);
    discard_span(ceilings, boundary, boundary + 1);
    #[cfg(verus_keep_ghost)]
    proof! {
        let ghost before_bounds = old(bounds)@;
        let ghost before_ceilings = old(ceilings)@;
        let ghost after_bounds = bounds@;
        let ghost after_ceilings = ceilings@;
        let cut = boundary as int;
        assert(increasing(after_bounds)) by {
            assert forall|i: int, j: int| 0 <= i < j < after_bounds.len()
                implies #[trigger] after_bounds[i].0 < #[trigger] after_bounds[j].0 by {
                let left = if i < cut { i } else { i + 1 };
                let right = if j < cut { j } else { j + 1 };
                assert(0 <= left < right < before_bounds.len());
                assert(before_bounds[left].0 < before_bounds[right].0);
            }
        };
        assert forall|i: int| 0 < i < after_ceilings.len()
            implies #[trigger] after_bounds[i].0 != before_bounds[cut].0 by {
            let source = original_index(i, cut);
            assert(after_bounds[i] == before_bounds[source]);
            if source < cut {
                assert(before_bounds[source].0 < before_bounds[cut].0);
            } else {
                assert(cut < source < before_bounds.len());
                assert(before_bounds[cut].0 < before_bounds[source].0);
            }
        }
        assert(separates(after_bounds, after_ceilings, before_bounds[cut].0));
        assert forall|at: i64| #[trigger] separates(before_bounds, before_ceilings, at)
            implies separates(after_bounds, after_ceilings, at) by {
            assert forall|i: int| 0 < i < after_ceilings.len() && #[trigger] after_bounds[i].0 == at
                implies after_ceilings[i - 1].0 != after_ceilings[i].0 by {
                let source = original_index(i, cut);
                let source_left = original_index(i - 1, cut);
                assert(0 < source < before_ceilings.len());
                assert(after_bounds[i] == before_bounds[source]);
                assert(after_ceilings[i] == before_ceilings[source]);
                assert(after_ceilings[i - 1] == before_ceilings[source_left]);
                if i == cut {
                    assert(source_left == cut - 1 && source - 1 == cut);
                    assert(before_ceilings[source_left] == before_ceilings[source - 1]);
                } else {
                    assert(source_left == source - 1);
                }
                assert(before_ceilings[source - 1].0 != before_ceilings[source].0);
            }
        }
        assert forall|point: i64, i: int, j: int|
            #[trigger] covers(before_bounds, i, point) && #[trigger] covers(after_bounds, j, point)
            implies before_ceilings[i] == after_ceilings[j] by {
            let from = if j < cut { j } else { j + 1 };
            assert(after_ceilings[j] == before_ceilings[from]);
            let source = if j == cut - 1 && point >= before_bounds[cut].0 { cut } else { from };
            assert(covers(before_bounds, source, point));
            disjoint_cells(before_bounds, i, source, point);
            assert(before_ceilings[source] == before_ceilings[from]);
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires valid_ceiling(old(bounds)@, old(ceilings)@),
    ensures
        valid_ceiling(final(bounds)@, final(ceilings)@),
        separates(final(bounds)@, final(ceilings)@, at.0),
        forall|time: i64| #[trigger] separates(old(bounds)@, old(ceilings)@, time)
            ==> separates(final(bounds)@, final(ceilings)@, time),
        forall|point: i64, old_cell: int, new_cell: int|
            #[trigger] covers(old(bounds)@, old_cell, point)
                && #[trigger] covers(final(bounds)@, new_cell, point)
            ==> old(ceilings)@[old_cell] == final(ceilings)@[new_cell],
))]
fn normalize_boundary(bounds: &mut Vec<Timestamp>, ceilings: &mut Vec<Timestamp>, at: Timestamp) {
    let edge = boundary_index(bounds, at, false);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(!before(bounds@[bounds@.len() - 1], at, false));
        assert(edge < bounds@.len());
        assert forall|i: int| 0 <= i < bounds@.len() && (#[trigger] bounds@[i]).0 == at.0
            implies i == edge by {
            assert(!before(bounds@[i], at, false));
            if edge < i {
                assert(bounds@[edge as int].0 < bounds@[i].0);
                assert(!before(bounds@[edge as int], at, false));
            }
        }
    }
    if 0 < edge
        && edge < ceilings.len()
        && bounds[edge].0 == at.0
        && ceilings[edge - 1].0 == ceilings[edge].0
    {
        merge_equal_boundary(bounds, ceilings, edge);
    } else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 < i < ceilings@.len() && (#[trigger] bounds@[i]).0 == at.0
                implies ceilings@[i - 1].0 != ceilings@[i].0 by {
                assert(i == edge);
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        valid_ceiling(old(bounds)@, old(ceilings)@), normal(old(bounds)@, old(ceilings)@),
        lower.0 <= upper.0,
    ensures
        valid_ceiling(final(bounds)@, final(ceilings)@), normal(final(bounds)@, final(ceilings)@),
        forall|point: i64, j: int| lower.0 <= point < upper.0 && #[trigger] covers(final(bounds)@, j, point)
            ==> final(ceilings)@[j] == system_from,
        forall|point: i64, i: int, j: int|
            (point < lower.0 || point >= upper.0)
            && #[trigger] covers(old(bounds)@, i, point) && #[trigger] covers(final(bounds)@, j, point)
            ==> old(ceilings)@[i] == final(ceilings)@[j],
))]
pub(crate) fn overwrite_normalized(
    bounds: &mut Vec<Timestamp>,
    ceilings: &mut Vec<Timestamp>,
    lower: Timestamp,
    upper: Timestamp,
    system_from: Timestamp,
) {
    if lower.0 == upper.0 {
        return;
    }
    overwrite(bounds, ceilings, lower, upper, system_from);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost written_bounds = bounds@; let ghost written_times = ceilings@; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: i64| at != lower.0 && at != upper.0
            implies separates(written_bounds, written_times, at) by {
            assert forall|i: int| 0 < i < written_times.len() && #[trigger] written_bounds[i].0 == at
                implies written_times[i - 1].0 != written_times[i].0 by {
                assert(has_boundary(old(bounds)@, at));
                reveal(has_boundary);
                let source = choose|j: int| 0 <= j < old(bounds)@.len() && old(bounds)@[j].0 == at;
                assert(i64::MIN < at < i64::MAX);
                assert(0 < source < old(ceilings)@.len());
                let before = (at - 1) as i64;
                assert(before < lower.0 || before >= upper.0);
                assert(at < lower.0 || at >= upper.0);
                assert(covers(old(bounds)@, source - 1, before));
                assert(covers(old(bounds)@, source, at));
                assert(covers(written_bounds, i - 1, before));
                assert(covers(written_bounds, i, at));
                assert(old(ceilings)@[source - 1] == written_times[i - 1]);
                assert(old(ceilings)@[source] == written_times[i]);
            }
        }
    }
    normalize_boundary(bounds, ceilings, lower);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost lower_bounds = bounds@; let ghost lower_times = ceilings@; }
    normalize_boundary(bounds, ceilings, upper);
    #[cfg(verus_keep_ghost)]
    proof! {
        let after_bounds = bounds@;
        let after_times = ceilings@;
        assert forall|i: int| 0 < i < after_times.len()
            implies #[trigger] after_times[i - 1].0 != after_times[i].0 by {
            let at = after_bounds[i].0;
            if at != lower.0 && at != upper.0 {
                assert(separates(written_bounds, written_times, at));
            }
            if at != upper.0 {
                assert(separates(lower_bounds, lower_times, at));
            }
            assert(separates(after_bounds, after_times, at));
        }
        assert forall|point: i64, j: int| #[trigger] covers(after_bounds, j, point)
            implies exists|k: int| #[trigger] covers(written_bounds, k, point)
                && written_times[k] == after_times[j] by {
            let mid = point_cell(lower_bounds, point, 0, lower_bounds.len() - 1);
            let source = point_cell(written_bounds, point, 0, written_bounds.len() - 1);
            assert(lower_times[mid] == after_times[j]);
            assert(written_times[source] == lower_times[mid]);
        }
        assert forall|point: i64, j: int| lower.0 <= point < upper.0 && #[trigger] covers(after_bounds, j, point)
            implies after_times[j] == system_from by {
            let source = choose|k: int| covers(written_bounds, k, point) && written_times[k] == after_times[j];
            assert(written_times[source] == system_from);
        }
        assert forall|point: i64, i: int, j: int| (point < lower.0 || point >= upper.0)
            && #[trigger] covers(old(bounds)@, i, point) && #[trigger] covers(after_bounds, j, point)
            implies old(ceilings)@[i] == after_times[j] by {
            let source = choose|k: int| covers(written_bounds, k, point) && written_times[k] == after_times[j];
            assert(old(ceilings)@[i] == written_times[source]);
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    spec fn inserted(before: Seq<Timestamp>, after: Seq<Timestamp>, index: int, value: Timestamp) -> bool {
        after.len() == before.len() + 1
            && after[index] == value
            && forall|i: int| 0 <= i < after.len() && i != index
                ==> #[trigger] after[i] == before[if i < index { i } else { i - 1 }]
    }

    proof fn characterize_insert(before: Seq<Timestamp>, after: Seq<Timestamp>, index: int, value: Timestamp)
        requires 0 <= index <= before.len(), after == before.insert(index, value)
        ensures inserted(before, after, index, value)
    {
        before.insert_ensures(index, value);
    }

    proof fn split_keeps_order(before_bounds: Seq<Timestamp>, after_bounds: Seq<Timestamp>, index: int, at: Timestamp)
        requires
            increasing(before_bounds),
            0 < index < before_bounds.len(),
            before_bounds[index - 1].0 < at.0 < before_bounds[index].0,
            inserted(before_bounds, after_bounds, index, at),
        ensures increasing(after_bounds)
    {
        assert forall|i: int, j: int| 0 <= i < j < after_bounds.len()
            implies #[trigger] after_bounds[i].0 < #[trigger] after_bounds[j].0 by {
            if i == index {
                assert(before_bounds[index].0 <= before_bounds[j - 1].0);
            } else if j == index {
                assert(before_bounds[i].0 <= before_bounds[index - 1].0);
            } else {
                let old_i = if i < index { i } else { i - 1 };
                let old_j = if j < index { j } else { j - 1 };
                assert(old_i < old_j);
                assert(before_bounds[old_i].0 < before_bounds[old_j].0);
            }
        }
    }

    proof fn split_preserves(
        before_bounds: Seq<Timestamp>, before_ceilings: Seq<Timestamp>,
        after_bounds: Seq<Timestamp>, after_ceilings: Seq<Timestamp>, index: int, at: Timestamp,
    )
        requires
            valid_ceiling(before_bounds, before_ceilings),
            0 < index < before_bounds.len(),
            before_bounds[index - 1].0 < at.0 < before_bounds[index].0,
            inserted(before_bounds, after_bounds, index, at),
            inserted(before_ceilings, after_ceilings, index, before_ceilings[index - 1]),
        ensures
            valid_ceiling(after_bounds, after_ceilings),
            forall|i: int| 0 <= i < before_bounds.len() && (#[trigger] before_bounds[i]).0 < at.0
                ==> i < after_bounds.len() && after_bounds[i] == before_bounds[i],
            forall|point: i64, i: int, j: int|
                #[trigger] covers(before_bounds, i, point) && #[trigger] covers(after_bounds, j, point)
                ==> before_ceilings[i] == after_ceilings[j],
    {
        split_keeps_order(before_bounds, after_bounds, index, at);
        assert(after_bounds.len() == before_bounds.len() + 1);
        assert(after_ceilings.len() == before_ceilings.len() + 1);
        assert forall|i: int| 0 <= i < before_bounds.len() && (#[trigger] before_bounds[i]).0 < at.0
            implies i < after_bounds.len() && after_bounds[i] == before_bounds[i] by {
            if i >= index {
                assert(before_bounds[index].0 <= before_bounds[i].0);
            }
        }
        assert forall|point: i64, i: int, j: int|
            #[trigger] covers(before_bounds, i, point) && #[trigger] covers(after_bounds, j, point)
            implies before_ceilings[i] == after_ceilings[j] by {
            let source = if j < index { j } else { j - 1 };
            assert(before_bounds[source].0 <= after_bounds[j].0);
            assert(after_bounds[j + 1].0 <= before_bounds[source + 1].0);
            assert(covers(before_bounds, source, point));
            disjoint_cells(before_bounds, i, source, point);
        }
    }

    pub(crate) proof fn point_cell(bounds: Seq<Timestamp>, point: i64, low: int, high: int) -> (cell: int)
        requires 0 <= low < high < bounds.len(), bounds[low].0 <= point < bounds[high].0
        ensures covers(bounds, cell, point)
        decreases high - low
    {
        if point < bounds[low + 1].0 {
            low
        } else {
            point_cell(bounds, point, low + 1, high)
        }
    }

    proof fn overwrite_keeps_old_boundaries(
        original: Seq<Timestamp>, lower_split: Seq<Timestamp>, split: Seq<Timestamp>,
        written: Seq<Timestamp>, start: int, end: int, lower: i64, upper: i64,
    )
        requires
            increasing(written), lower < upper,
            0 <= start < end < split.len(), start + 1 < written.len(),
            written[start].0 == lower, written[start + 1].0 == upper,
            written.len() == split.len() - (end - start - 1),
            forall|i: int| 0 <= i < written.len() ==> #[trigger] written[i]
                == split[if i <= start { i } else { i + end - start - 1 }],
            forall|i: int| 0 <= i < split.len() && (#[trigger] split[i]).0 != upper
                ==> has_boundary(lower_split, split[i].0),
            forall|i: int| 0 <= i < lower_split.len() && (#[trigger] lower_split[i]).0 != lower
                ==> has_boundary(original, lower_split[i].0),
        ensures
            forall|i: int| 0 < i < written.len() - 1 && (#[trigger] written[i]).0 != lower
                && written[i].0 != upper ==> has_boundary(original, written[i].0)
                    && (written[i].0 < lower || upper < written[i].0),
    {
        assert forall|i: int| 0 < i < written.len() - 1 && (#[trigger] written[i]).0 != lower
            && written[i].0 != upper implies has_boundary(original, written[i].0)
                && (written[i].0 < lower || upper < written[i].0) by {
            let at = written[i].0;
            assert(i != start && i != start + 1);
            if i < start {
                assert(at < lower);
            } else {
                assert(upper < at);
            }
            let source = if i <= start { i } else { i + end - start - 1 };
            assert(written[i] == split[source]);
            assert(has_boundary(lower_split, at));
            reveal(has_boundary);
            let mid = choose|i: int| 0 <= i < lower_split.len() && lower_split[i].0 == at;
            assert(has_boundary(original, lower_split[mid].0));
        }
    }

    /// What `overwrite` promises, from the two cuts and the write between them.
    proof fn overwritten(
        original_bounds: Seq<Timestamp>, original_ceilings: Seq<Timestamp>,
        lower_bounds: Seq<Timestamp>, lower_ceilings: Seq<Timestamp>,
        split_bounds: Seq<Timestamp>, split_ceilings: Seq<Timestamp>,
        bounds: Seq<Timestamp>, ceilings: Seq<Timestamp>,
        start: int, end: int, lower: i64, upper: i64, system_from: Timestamp,
    )
        requires
            lower < upper, split_bounds[start].0 == lower, split_bounds[end].0 == upper,
            forall|i: int| 0 <= i < split_bounds.len() && (#[trigger] split_bounds[i]).0 != upper
                ==> has_boundary(lower_bounds, split_bounds[i].0),
            forall|i: int| 0 <= i < lower_bounds.len() && (#[trigger] lower_bounds[i]).0 != lower
                ==> has_boundary(original_bounds, lower_bounds[i].0),
            valid_ceiling(original_bounds, original_ceilings),
            valid_ceiling(lower_bounds, lower_ceilings),
            valid_ceiling(split_bounds, split_ceilings),
            0 <= start < end < split_bounds.len(),
            bounds.len() == split_bounds.len() - (end - start - 1),
            ceilings.len() == split_ceilings.len() - (end - start - 1),
            forall|i: int| 0 <= i < bounds.len() ==> #[trigger] bounds[i]
                == split_bounds[if i <= start { i } else { i + end - start - 1 }],
            forall|i: int| 0 <= i < ceilings.len() ==> #[trigger] ceilings[i]
                == if i == start { system_from }
                    else { split_ceilings[if i < start { i } else { i + end - start - 1 }] },
            forall|p: i64, i: int, j: int|
                #[trigger] covers(original_bounds, i, p) && #[trigger] covers(lower_bounds, j, p)
                ==> original_ceilings[i] == lower_ceilings[j],
            forall|p: i64, i: int, j: int|
                #[trigger] covers(lower_bounds, i, p) && #[trigger] covers(split_bounds, j, p)
                ==> lower_ceilings[i] == split_ceilings[j],
        ensures
            valid_ceiling(bounds, ceilings),
            forall|i: int| 0 < i < ceilings.len() && (#[trigger] bounds[i]).0 != lower && bounds[i].0 != upper
                ==> has_boundary(original_bounds, bounds[i].0) && (bounds[i].0 < lower || upper < bounds[i].0),
            forall|point: i64, j: int| lower <= point < upper && #[trigger] covers(bounds, j, point)
                ==> ceilings[j] == system_from,
            forall|point: i64, i: int, j: int|
                (point < lower || point >= upper)
                && #[trigger] covers(original_bounds, i, point) && #[trigger] covers(bounds, j, point)
                ==> original_ceilings[i] == ceilings[j],
    {
        overwrite_preserves(
            original_bounds, original_ceilings, lower_bounds, lower_ceilings,
            split_bounds, split_ceilings, bounds, ceilings, start, end, system_from,
        );
        overwrite_keeps_old_boundaries(original_bounds, lower_bounds, split_bounds, bounds, start, end, lower, upper);
    }

    proof fn overwrite_preserves(
        original_bounds: Seq<Timestamp>, original_ceilings: Seq<Timestamp>,
        lower_bounds: Seq<Timestamp>, lower_ceilings: Seq<Timestamp>,
        split_bounds: Seq<Timestamp>, split_ceilings: Seq<Timestamp>,
        bounds: Seq<Timestamp>, ceilings: Seq<Timestamp>,
        start: int, end: int, system_from: Timestamp,
    )
        requires
            valid_ceiling(original_bounds, original_ceilings),
            valid_ceiling(lower_bounds, lower_ceilings),
            valid_ceiling(split_bounds, split_ceilings),
            0 <= start < end < split_bounds.len(),
            bounds.len() == split_bounds.len() - (end - start - 1),
            ceilings.len() == split_ceilings.len() - (end - start - 1),
            forall|i: int| 0 <= i < bounds.len() ==> #[trigger] bounds[i]
                == split_bounds[if i <= start { i } else { i + end - start - 1 }],
            forall|i: int| 0 <= i < ceilings.len() ==> #[trigger] ceilings[i]
                == if i == start { system_from }
                    else { split_ceilings[if i < start { i } else { i + end - start - 1 }] },
            forall|p: i64, i: int, j: int|
                #[trigger] covers(original_bounds, i, p) && #[trigger] covers(lower_bounds, j, p)
                ==> original_ceilings[i] == lower_ceilings[j],
            forall|p: i64, i: int, j: int|
                #[trigger] covers(lower_bounds, i, p) && #[trigger] covers(split_bounds, j, p)
                ==> lower_ceilings[i] == split_ceilings[j],
        ensures
            valid_ceiling(bounds, ceilings),
            forall|p: i64, j: int|
                split_bounds[start].0 <= p < split_bounds[end].0 && #[trigger] covers(bounds, j, p)
                ==> ceilings[j] == system_from,
            forall|p: i64, i: int, j: int|
                (p < split_bounds[start].0 || p >= split_bounds[end].0)
                && #[trigger] covers(original_bounds, i, p) && #[trigger] covers(bounds, j, p)
                ==> original_ceilings[i] == ceilings[j],
    {
        assert forall|i: int, j: int| 0 <= i < j < bounds.len()
            implies #[trigger] bounds[i].0 < #[trigger] bounds[j].0 by {
            let left = if i <= start { i } else { i + end - start - 1 };
            let right = if j <= start { j } else { j + end - start - 1 };
            assert(left < right);
            assert(split_bounds[left].0 < split_bounds[right].0);
        }
        assert(valid_ceiling(bounds, ceilings));
        assert(bounds[start].0 == split_bounds[start].0);
        assert(bounds[start + 1].0 == split_bounds[end].0);
        assert forall|p: i64, j: int|
            split_bounds[start].0 <= p < split_bounds[end].0 && #[trigger] covers(bounds, j, p)
            implies ceilings[j] == system_from by {
            assert(covers(bounds, start, p));
            disjoint_cells(bounds, j, start, p);
        }
        assert forall|p: i64, i: int, j: int|
            (p < split_bounds[start].0 || p >= split_bounds[end].0)
            && #[trigger] covers(original_bounds, i, p) && #[trigger] covers(bounds, j, p)
            implies original_ceilings[i] == ceilings[j] by {
            assert(!covers(bounds, start, p));
            assert(j != start);
            let source = if j < start { j } else { j + end - start - 1 };
            assert(covers(split_bounds, source, p));
            let mid = point_cell(lower_bounds, p, 0, lower_bounds.len() - 1);
            assert(original_ceilings[i] == lower_ceilings[mid]);
            assert(lower_ceilings[mid] == split_ceilings[source]);
        }
    }
}
