#![allow(unexpected_cfgs)]

//! The next bounded read of a packet and the exact records it may return.

use super::replay_order::page_limit;
#[cfg(verus_keep_ghost)]
use super::replay_order::Position;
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

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn fits<P, T>(
    request: Request, last: u64, records: Seq<(P, T)>, project: Position<P>,
) -> bool {
    request.from > 0 && 0 < records.len() <= request.limit &&
    request.from + records.len() - 1 <= last &&
    forall |i: int| 0 <= i < records.len() ==> project((#[trigger] records[i]).0) == request.from + i
}
}

/// A weaker quorum lacks evidence for the signed end, regardless of
/// page shape. Inspect every position before opening any payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(project): Ghost<Position<P>>
    requires
        forall |p: P| #[trigger] position.requires((p,)),
        forall |p: P, at: u64| #[trigger] position.ensures((p,), at) ==> at == project(p),
    ensures
        out == if committed < last { Err(Issue::Weaker) }
            else if fits(request, last, records@, project) { Ok(records) }
            else { Err(Issue::Malformed) },
))]
pub(super) fn page<P: Copy, T, F: Fn(P) -> u64>(
    request: Request, last: u64, committed: u64, records: &[(P, T)], position: F,
) -> Result<&[(P, T)], Issue> {
    if committed < last { return Err(Issue::Weaker); }
    if request.from == 0 || records.is_empty() || records.len() > page_limit(request.from, last, request.limit) {
        return Err(Issue::Malformed);
    }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            committed >= last,
            request.from > 0,
            0 < records@.len() <= request.limit,
            request.from + records@.len() - 1 <= last,
            i <= records@.len(),
            forall |p: P| #[trigger] position.requires((p,)),
            forall |p: P, at: u64| #[trigger] position.ensures((p,), at) ==> at == project(p),
            forall |j: int| 0 <= j < i ==> project((#[trigger] records@[j]).0) == request.from + j,
        decreases records@.len() - i,
    ))]
    while i < records.len() {
        let at = position(records[i].0);
        #[cfg(verus_keep_ghost)]
        proof! { assert(at == project(records@[i as int].0)); }
        if at != request.from + i as u64 { return Err(Issue::Malformed); }
        i += 1;
    }
    Ok(records)
}

/// A point lookup still needs evidence for the entire signed end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(project): Ghost<Position<P>>
    requires
        forall |p: P| #[trigger] position.requires((p,)),
        forall |p: P, at: u64| #[trigger] position.ensures((p,), at) ==> at == project(p),
    ensures
        out == if committed < last { Err(Issue::Weaker) }
            else if 0 < at <= last && records@.len() == 1 && project(records@[0].0) == at {
                Ok(&records@[0].1)
            } else { Err(Issue::Malformed) },
))]
pub(super) fn point<P: Copy, T, F: Fn(P) -> u64>(
    at: u64, last: u64, committed: u64, records: &[(P, T)], position: F,
) -> Result<&T, Issue> {
    let request = Request { from: at, limit: 1 };
    #[cfg_attr(verus_keep_ghost, verus_spec(with Ghost(project)))]
    let accepted = page(request, last, committed, records, position)?;
    Ok(&accepted[0].1)
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) type Decode<T, U, E> = spec_fn(T) -> Result<U, E>;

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
    with Ghost(project): Ghost<Decode<T, U, E>>
    requires
        before@.len() + records@.len() <= usize::MAX,
        forall |t: T| #[trigger] decode.requires((t,)),
        forall |t: T, r: Result<U, E>| #[trigger] decode.ensures((t,), r) ==> r == project(t),
    ensures match out {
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
            opened(before@, records@, project, items@),
            iter.remaining() == records@.skip(items@.len() - before@.len()),
            forall |t: T| #[trigger] decode.requires((t,)),
            forall |t: T, r: Result<U, E>| #[trigger] decode.ensures((t,), r) ==> r == project(t),
        decreases before@.len() + records@.len() - items@.len(),
    ))]
    loop {
        let Some((_, record)) = iter.next() else { return Ok(items); };
        let decoded = decode(record);
        #[cfg(verus_keep_ghost)]
        proof! {
            let i = items@.len() - before@.len();
            assert(record == records@[i].1);
            assert(decoded == project(records@[i].1));
            assert(iter.remaining() =~= records@.skip(i + 1));
        }
        let item = decoded?;
        items.push(item);
        #[cfg(verus_keep_ghost)]
        proof! { assert(items@.take(before@.len() as int) =~= before@); }
    }
}
