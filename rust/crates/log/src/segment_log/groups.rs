#![allow(unexpected_cfgs)]

//! The maximal contiguous groups that can be sent in one keeper append.

use core::ops::Range;
use logkeeper_contract::{Lsn, MAX_APPEND_RECORDS};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// RTDB's payload ceiling per physical append.
pub(crate) const APPEND_BYTES: usize = 4 * 1024 * 1024;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) type Width<T> = spec_fn(T) -> usize;

pub(super) open spec fn positioned<T>(rows: Seq<(Lsn, T)>, i: int) -> bool {
    0 < rows[i].0.0 < u64::MAX && rows[i].0.0 == rows[0].0.0 + i
}

pub(super) open spec fn admitted<T>(rows: Seq<(Lsn, T)>, width: Width<T>, n: int) -> bool {
    &&& 0 <= n <= rows.len()
    &&& forall |i: int| 0 <= i < n ==> #[trigger] positioned(rows, i) && width(rows[i].1) <= APPEND_BYTES
}

proof fn admit<T>(rows: Seq<(Lsn, T)>, width: Width<T>, i: int)
    requires
        admitted(rows, width, i), i < rows.len(),
        positioned(rows, i), width(rows[i].1) <= APPEND_BYTES,
    ensures admitted(rows, width, i + 1),
{
    assert forall |j: int| 0 <= j < i + 1 implies
        #[trigger] positioned(rows, j) && width(rows[j].1) <= APPEND_BYTES by {
        if j != i { assert(positioned(rows, j)); }
    }
}

proof fn reject<T>(rows: Seq<(Lsn, T)>, width: Width<T>, i: int)
    requires 0 <= i < rows.len(), !positioned(rows, i) || width(rows[i].1) > APPEND_BYTES,
    ensures !admitted(rows, width, rows.len() as int),
{
    if admitted(rows, width, rows.len() as int) { assert(positioned(rows, i)); }
}

pub(super) open spec fn weight<T>(rows: Seq<(Lsn, T)>, width: Width<T>, start: int, end: int) -> nat
    decreases end - start,
{
    if end <= start { 0 }
    else { weight(rows, width, start, end - 1) + width(rows[end - 1].1) as nat }
}

proof fn more<T>(rows: Seq<(Lsn, T)>, width: Width<T>, start: int, end: int)
    requires 0 <= start <= end < rows.len(),
    ensures weight(rows, width, start, end + 1) == weight(rows, width, start, end) + width(rows[end].1),
{}

pub(super) open spec fn fits<T>(rows: Seq<(Lsn, T)>, width: Width<T>, g: Range<usize>) -> bool {
    &&& g.start < g.end <= rows.len()
    &&& g.end - g.start <= MAX_APPEND_RECORDS
    &&& weight(rows, width, g.start as int, g.end as int) <= APPEND_BYTES
}

pub(super) open spec fn forced<T>(rows: Seq<(Lsn, T)>, width: Width<T>, g: Range<usize>) -> bool {
    ||| g.end == rows.len()
    ||| g.end - g.start == MAX_APPEND_RECORDS
    ||| weight(rows, width, g.start as int, g.end as int) + width(rows[g.end as int].1) > APPEND_BYTES
}

pub(super) open spec fn joined<T>(
    rows: Seq<(Lsn, T)>, width: Width<T>, groups: Seq<Range<usize>>, i: int,
) -> bool {
    let g = groups[i];
    &&& fits(rows, width, g)
    &&& g.start == if i == 0 { 0 } else { groups[i - 1].end }
}

pub(super) open spec fn partition<T>(
    rows: Seq<(Lsn, T)>, width: Width<T>, groups: Seq<Range<usize>>, through: int,
) -> bool {
    &&& 0 <= through <= rows.len()
    &&& if groups.len() == 0 { through == 0 } else { groups.last().end == through }
    &&& forall |i: int| 0 <= i < groups.len() ==> #[trigger] joined(rows, width, groups, i)
}

pub(super) open spec fn greedy<T>(
    rows: Seq<(Lsn, T)>, width: Width<T>, groups: Seq<Range<usize>>, through: int,
) -> bool {
    &&& partition(rows, width, groups, through)
    &&& forall |i: int| 0 <= i < groups.len() ==> forced(rows, width, #[trigger] groups[i])
}

proof fn close<T>(rows: Seq<(Lsn, T)>, width: Width<T>, prior: Seq<Range<usize>>, g: Range<usize>)
    requires
        greedy(rows, width, prior, g.start as int),
        fits(rows, width, g), forced(rows, width, g),
    ensures greedy(rows, width, prior.push(g), g.end as int),
{
    let groups = prior.push(g);
    assert(groups.last() == g);
    assert forall |i: int| 0 <= i < groups.len() implies #[trigger] joined(rows, width, groups, i) by {
        if i < prior.len() {
            assert(joined(rows, width, prior, i));
            assert(groups[i] == prior[i]);
        } else {
            assert(groups[i] == g);
            if i > 0 { assert(groups[i - 1] == prior.last()); }
        }
    }
    assert forall |i: int| 0 <= i < groups.len() implies forced(rows, width, #[trigger] groups[i]) by {
        if i < prior.len() { assert(groups[i] == prior[i]); }
    }
}

pub(super) open spec fn readable<T, F: Fn(&T) -> usize>(size: F, width: Width<T>) -> bool {
    &&& forall |row: &T| #[trigger] size.requires((row,))
    &&& forall |row: &T, n: usize| #[trigger] size.ensures((row,), n) ==> n == width(*row)
}

pub(super) open spec fn copies<T, F: Fn(&T) -> T>(copy: F) -> bool {
    &&& forall |row: &T| #[trigger] copy.requires((row,))
    &&& forall |row: &T, value: T| #[trigger] copy.ensures((row,), value) ==> value == *row
}
}

/// Strip the positions only after checking each ordinal. A record copy
/// shares the underlying bytes with the prepared submission.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires copies(copy),
    ensures
        (out is Some) == (group@.len() > 0 && forall |i: int| 0 <= i < group@.len()
            ==> (#[trigger] group@[i]).0.0 == group@[0].0.0 + i),
        out matches Some((at, rows)) ==> {
            &&& at == group@[0].0
            &&& rows@.len() == group@.len()
            &&& forall |i: int| 0 <= i < rows@.len() ==> #[trigger] rows@[i] == group@[i].1
        },
))]
pub(crate) fn claim_rows<T, F: Fn(&T) -> T>(group: &[(Lsn, T)], copy: F) -> Option<(Lsn, Vec<T>)> {
    if group.is_empty() { return None; }
    let at = group[0].0;
    let mut rows = Vec::with_capacity(group.len());
    let mut index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            copies(copy), group.len() > 0, at == group@[0].0,
            rows.len() == index <= group.len(),
            forall |i: int| 0 <= i < index ==> (#[trigger] group@[i]).0.0 == at.0 + i,
            forall |i: int| 0 <= i < index ==> #[trigger] rows@[i] == group@[i].1,
        decreases group.len() - index,
    ))]
    while index < group.len() {
        let (position, row) = &group[index];
        if at.0.checked_add(index as u64) != Some(position.0) { return None; }
        let next = copy(row);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(copy.ensures((row,), next));
            assert(next == group@[index as int].1);
        }
        rows.push(next);
        index += 1;
    }
    Some((at, rows))
}

/// Return every boundary before the first send. A failure identifies the
/// first invalid record, checking its position before opening its size.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
    requires forall |row: &T| #[trigger] size.requires((row,)),
    ensures
        out matches Ok(groups) ==> {
            &&& groups@.len() > 0
            &&& forall|i: int| 0 <= i < groups@.len() ==> (#[trigger] groups@[i]).start < groups@[i].end <= records@.len()
        },
        out matches Err(e) && records@.len() == 0 ==> e == malformed,
        forall|width: Width<T>| #[trigger] readable(size, width) ==> {
            &&& (out is Ok) == (records@.len() > 0 && admitted(records@, width, records@.len() as int))
            &&& out matches Ok(groups) ==> greedy(records@, width, groups@, records@.len() as int)
        },
))]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires forall |row: &T| #[trigger] size.requires((row,)),
    ensures
        out matches Ok(groups) ==> {
            &&& final(inspected)@ == records@.len()
            &&& groups@.len() > 0
            &&& forall|i: int| 0 <= i < groups@.len() ==> (#[trigger] groups@[i]).start < groups@[i].end <= records@.len()
        },
        out matches Err(e) ==> (records@.len() == 0 ==> e == malformed && final(inspected)@ == 0),
        forall|width: Width<T>| #[trigger] readable(size, width) ==> {
            &&& (out is Ok) == (records@.len() > 0 && admitted(records@, width, records@.len() as int))
            &&& out matches Ok(groups) ==> greedy(records@, width, groups@, records@.len() as int)
            &&& out matches Err(e) ==> (records@.len() > 0 ==> {
                let i = final(inspected)@ - 1;
                &&& 0 <= i < records@.len()
                &&& admitted(records@, width, i)
                &&& if !positioned(records@, i) { e == malformed }
                    else { e == large && width(records@[i].1) > APPEND_BYTES }
            })
        },
))]
pub(super) fn split<T, E, F: Fn(&T) -> usize>(
    records: &[(Lsn, T)], size: F, malformed: E, large: E,
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))] inspected: &mut Ghost<nat>,
) -> Result<Vec<Range<usize>>, E> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { *inspected = Ghost(0nat); }
    #[cfg(verus_keep_ghost)]
    proof! { logkeeper_contract::append_claim::plain_batch_fits(); }
    if records.is_empty() { return Err(malformed); }
    let first = records[0].0.0;
    let mut groups: Vec<Range<usize>> = Vec::new();
    let mut start = 0;
    let mut bytes = 0;
    let mut index = 0;
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(
        invariant
            forall |row: &T| #[trigger] size.requires((row,)),
            MAX_APPEND_RECORDS > 0,
            records@.len() > 0, first == records@[0].0.0,
            index <= records@.len(),
            start <= index, index > 0 ==> start < index,
            index == 0 ==> bytes == 0,
            index - start <= MAX_APPEND_RECORDS,
            bytes <= APPEND_BYTES,
            forall|i: int| 0 <= i < groups@.len() ==> (#[trigger] groups@[i]).start < groups@[i].end <= start,
            forall|width: Width<T>| #[trigger] readable(size, width) ==> {
                &&& admitted(records@, width, index as int)
                &&& greedy(records@, width, groups@, start as int)
                &&& bytes == weight(records@, width, start as int, index as int)
            },
        decreases records@.len() - index,
    ))]
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            forall |row: &T| #[trigger] size.requires((row,)),
            MAX_APPEND_RECORDS > 0,
            records@.len() > 0, first == records@[0].0.0,
            index <= records@.len(), inspected@ == index,
            start <= index, index > 0 ==> start < index,
            index == 0 ==> bytes == 0,
            index - start <= MAX_APPEND_RECORDS,
            bytes <= APPEND_BYTES,
            forall|i: int| 0 <= i < groups@.len() ==> (#[trigger] groups@[i]).start < groups@[i].end <= start,
            forall|width: Width<T>| #[trigger] readable(size, width) ==> {
                &&& admitted(records@, width, index as int)
                &&& greedy(records@, width, groups@, start as int)
                &&& bytes == weight(records@, width, start as int, index as int)
            },
        decreases records@.len() - index,
    ))]
    while index < records.len() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { *inspected = Ghost(inspected@ + 1); }
        let at = records[index].0.0;
        if at == 0 || at == u64::MAX || first.checked_add(index as u64) != Some(at) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(!positioned(records@, index as int));
                assert forall|width: Width<T>| #[trigger] readable(size, width) implies
                    !admitted(records@, width, records@.len() as int) by {
                    reject(records@, width, index as int);
                }
            }
            return Err(malformed);
        }
        let row = &records[index].1;
        let len = size(row);
        if len > APPEND_BYTES {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(positioned(records@, index as int));
                assert(size.ensures((row,), len));
                assert forall|width: Width<T>| #[trigger] readable(size, width) implies {
                    &&& !admitted(records@, width, records@.len() as int)
                    &&& width(records@[index as int].1) > APPEND_BYTES
                } by {
                    assert(len == width(records@[index as int].1));
                    reject(records@, width, index as int);
                }
            }
            return Err(large);
        }
        if index - start == MAX_APPEND_RECORDS || bytes + len > APPEND_BYTES {
            let group = start..index;
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before_groups = groups@; }
            groups.push(group);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(size.ensures((row,), len));
                assert forall|width: Width<T>| #[trigger] readable(size, width) implies {
                    &&& greedy(records@, width, groups@, index as int)
                    &&& weight(records@, width, index as int, index as int) == 0
                } by {
                    assert(start < index);
                    assert(len == width(records@[index as int].1));
                    assert(fits(records@, width, group));
                    assert(forced(records@, width, group));
                    close(records@, width, before_groups, group);
                    assert(before_groups.push(group) =~= groups@);
                    assert(weight(records@, width, index as int, index as int) == 0);
                }
            }
            start = index;
            bytes = 0;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(positioned(records@, index as int));
            assert(size.ensures((row,), len));
            assert forall|width: Width<T>| #[trigger] readable(size, width) implies {
                &&& admitted(records@, width, index as int + 1)
                &&& bytes + len == weight(records@, width, start as int, index as int + 1)
            } by {
                assert(len == width(records@[index as int].1));
                admit(records@, width, index as int);
                more(records@, width, start as int, index as int);
                assert(weight(records@, width, start as int, index as int) == bytes);
                assert(weight(records@, width, start as int, index + 1) == bytes + len);
            }
        }
        bytes += len;
        index += 1;
    }
    let group = start..records.len();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before_groups = groups@; }
    groups.push(group);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|width: Width<T>| #[trigger] readable(size, width) implies
            greedy(records@, width, groups@, records@.len() as int) by {
            close(records@, width, before_groups, group);
            assert(before_groups.push(group) =~= groups@);
        }
    }
    Ok(groups)
}
