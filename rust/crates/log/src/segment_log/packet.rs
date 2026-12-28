#![allow(unexpected_cfgs)]

//! The next bounded read of a packet and the exact records it may return.

use super::replay_order::page_limit;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::std_specs::iter::IteratorSpec;

#[derive(Clone, Copy)]
pub(super) struct Request {
    pub(super) from: u64,
    pub(super) limit: usize,
}

pub(super) enum Issue {
    Weaker,
    Malformed,
}

/// A point and a whole packet both require the complete signed extent to fit under the fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match end { Some(through) => last <= through, None => true },
))]
pub(super) fn within_fence(last: u64, end: Option<u64>) -> bool {
    match end { Some(through) => through >= last, None => true }
}

/// Reuse the point page only when the point starts the packet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if previous + 1 == at { Some(page) } else { None },
))]
pub(super) fn first_page<T>(previous: u64, at: u64, page: T) -> Option<T> {
    if previous.checked_add(1) == Some(at) { Some(page) } else { None }
}

/// Where a dense page of `count` rows from `from` holds the row at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> from <= at < from + count,
    out matches Some(index) ==> index < count && from + index == at,
))]
pub(super) fn row(from: u64, at: u64, count: usize) -> Option<usize> {
    if at < from || at - from >= count as u64 { return None; }
    Some((at - from) as usize)
}

/// A completed packet needs no successor even at the last representable position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if count == 0 || last != previous + count || opened > count {
        Err(Issue::Malformed)
    } else if opened == count {
        Ok(None)
    } else {
        Ok(Some(Request { from: (previous + opened + 1) as u64, limit: (count - opened) as usize }))
    },
))]
pub(super) fn next(previous: u64, last: u64, count: usize, opened: usize)
    -> Result<Option<Request>, Issue>
{
    if count == 0 || last.checked_sub(previous) != Some(count as u64) || opened > count {
        return Err(Issue::Malformed);
    }
    if opened == count { return Ok(None); }
    Ok(Some(Request { from: previous + opened as u64 + 1, limit: count - opened }))
}

/// An accepted page is dense from its first row, so its first row and its count place every row.
/// A weaker quorum lacks evidence for the signed end, whatever rows it sent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if committed < last {
        Err(Issue::Weaker)
    } else if request.from > 0 && from == request.from && 0 < count <= request.limit && from + count - 1 <= last {
        Ok(())
    } else {
        Err(Issue::Malformed)
    },
))]
pub(super) fn page(request: Request, last: u64, committed: u64, from: u64, count: usize) -> Result<(), Issue> {
    if committed < last { return Err(Issue::Weaker); }
    if request.from == 0 || from != request.from || count == 0 || count > page_limit(from, last, request.limit) {
        return Err(Issue::Malformed);
    }
    Ok(())
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) type Decode<T, U, E> = spec_fn(T) -> Result<U, E>;

pub(super) open spec fn decodes_as<T, U, E, F: Fn(T) -> Result<U, E>>(decode: F, project: Decode<T, U, E>) -> bool {
    forall |t: T, r: Result<U, E>| #[trigger] decode.ensures((t,), r) ==> r == project(t)
}

pub(super) open spec fn opened<P, T, U, E>(
    before: Seq<U>, records: Seq<(P, T)>, project: Decode<T, U, E>, result: Seq<U>,
) -> bool {
    before.len() <= result.len() <= before.len() + records.len() &&
    result.take(before.len() as int) == before &&
    forall |i: int| 0 <= i < result.len() - before.len() ==>
        #[trigger] project(records[i].1) == Ok(result[before.len() + i])
}
}

/// Consume the page in order, releasing each record before the next
/// decode. On error the caller receives no partially opened vector.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        before@.len() + records@.len() <= usize::MAX,
        forall |t: T| #[trigger] decode.requires((t,)),
        exists |project: Decode<T, U, E>| #[trigger] decodes_as(decode, project),
    ensures forall |project: Decode<T, U, E>| #[trigger] decodes_as(decode, project) ==> match out {
        Ok(items) => items@.len() == before@.len() + records@.len()
            && opened(before@, records@, project, items@),
        Err(error) => exists |i: int| 0 <= i < records@.len()
            && #[trigger] project(records@[i].1) == Err(error)
            && forall |j: int| 0 <= j < i ==> (#[trigger] project(records@[j].1)) is Ok,
    },
))]
pub(super) fn append<P, T, U, E, F: Fn(T) -> Result<U, E>>(
    before: Vec<U>, records: Vec<(P, T)>, decode: F,
) -> Result<Vec<U>, E> {
    let mut items = before;
    let mut iter = records.into_iter();
    #[cfg(verus_keep_ghost)]
    proof! { assert(items@.take(before@.len() as int) =~= before@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            before@.len() + records@.len() <= usize::MAX,
            before@.len() <= items@.len() <= before@.len() + records@.len(),
            forall |project: Decode<T, U, E>| #[trigger] decodes_as(decode, project) ==>
                opened(before@, records@, project, items@),
            iter.remaining() == records@.skip(items@.len() - before@.len()),
            forall |t: T| #[trigger] decode.requires((t,)),
        decreases before@.len() + records@.len() - items@.len(),
    ))]
    loop {
        let Some((_, record)) = iter.next() else { return Ok(items); };
        let decoded = decode(record);
        #[cfg(verus_keep_ghost)]
        proof! {
            let i = items@.len() - before@.len();
            assert(record == records@[i].1);
            assert(decode.ensures((record,), decoded));
            assert forall |project: Decode<T, U, E>| #[trigger] decodes_as(decode, project) implies
                decoded == project(records@[i].1) by {}
            assert(iter.remaining() =~= records@.skip(i + 1));
        }
        let item = decoded?;
        items.push(item);
        #[cfg(verus_keep_ghost)]
        proof! { assert(items@.take(before@.len() as int) =~= before@); }
    }
}
