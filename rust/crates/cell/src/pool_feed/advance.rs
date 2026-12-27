//! A keeper notification can advance directly, repeat a held seal, or
//! require the missing links strictly between two authenticated batches.

#![allow(unexpected_cfgs)]

use logkeeper_contract::BatchSeal;
use rtdb_frame_evidence::writer_evidence::{BatchEnd, VerifiedSeal};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct IncompleteHistory;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SealStep { Wait, Duplicate, Advance }

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn repetition(a: BatchSeal, b: BatchSeal) -> bool {
    &&& a.last == b.last
    &&& a.previous_last == b.previous_last
    &&& a.previous == b.previous && a.chain == b.chain && a.plain_root == b.plain_root
}

pub(super) open spec fn adjacent(a: BatchSeal, b: BatchSeal) -> bool {
    a.last == b.previous_last && a.chain == b.previous && a.last.0 < b.last.0
}

pub(super) open spec fn earlier(a: BatchSeal, b: BatchSeal) -> bool {
    b.last.0 < a.previous_last.0 || b.last == a.previous_last && b.chain == a.previous
}

pub(super) open spec fn verdict(held: VerifiedSeal, next: VerifiedSeal) -> Result<SealStep, IncompleteHistory> {
    let a = held.value();
    let b = next.value();
    if held.tip().segment != next.tip().segment { Err(IncompleteHistory) }
    else if repetition(a, b) {
        Ok(if b.commit.0 > a.commit.0 { SealStep::Advance } else { SealStep::Duplicate })
    } else if adjacent(a, b) { Ok(SealStep::Advance) }
    else if earlier(a, b) { Ok(SealStep::Duplicate) }
    else if a.last.0 < b.previous_last.0 { Ok(SealStep::Wait) }
    else { Err(IncompleteHistory) }
}

// Watching the committed point is stricter than watching a path alone.
// The two signed notifications already in hand distinguish all inequivalent
// nonempty cursors, without postulating the ability to sign a fresh batch.
pub(super) open spec fn same_cursor(a: VerifiedSeal, b: VerifiedSeal) -> bool {
    &&& a.tip().segment == b.tip().segment
    &&& repetition(a.value(), b.value())
    &&& a.value().commit == b.value().commit
}

pub(super) proof fn cursor_residual(a: VerifiedSeal, b: VerifiedSeal)
    requires
        a.value().previous_last.0 < a.value().last.0,
        b.value().previous_last.0 < b.value().last.0,
    ensures
        same_cursor(a, b) == (forall|next: VerifiedSeal| #[trigger] verdict(a, next) == verdict(b, next)),
        same_cursor(a, b) ==
            (verdict(a, b) == Ok(SealStep::Duplicate) && verdict(b, a) == Ok(SealStep::Duplicate)),
{
    if same_cursor(a, b) {
        assert forall|next: VerifiedSeal| #[trigger] verdict(a, next) == verdict(b, next) by {
            assert(repetition(a.value(), next.value()) == repetition(b.value(), next.value()));
            assert(earlier(a.value(), next.value()) == earlier(b.value(), next.value()));
            assert(adjacent(a.value(), next.value()) == adjacent(b.value(), next.value()));
        }
    }
    assert(verdict(a, a) == Ok(SealStep::Duplicate));
    assert(verdict(b, b) == Ok(SealStep::Duplicate));
}
}

/// A higher committed point matters even when the writer signs the same batch again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == verdict(*held, *next),
    out matches Ok(SealStep::Wait) ==> held.tip().last.0 < next.value().previous_last.0,
))]
pub(super) fn classify(held: &VerifiedSeal, next: &VerifiedSeal) -> Result<SealStep, IncompleteHistory> {
    if held.end().segment.0 != next.end().segment.0 { return Err(IncompleteHistory); }
    let before = held.seal();
    let seal = next.seal();
    if seal.reseals(before) {
        return Ok(if seal.commit.0 > before.commit.0 { SealStep::Advance } else { SealStep::Duplicate });
    }
    if seal.links_onto(before) { return Ok(SealStep::Advance); }
    if seal.last.0 < before.previous_last.0 || seal.last.0 == before.previous_last.0 && seal.chain == before.previous {
        #[cfg(verus_keep_ghost)]
        proof! { if seal.last == before.previous_last { assert(seal.chain =~= before.previous); } }
        return Ok(SealStep::Duplicate);
    }
    if seal.previous_last.0 > before.last.0 { return Ok(SealStep::Wait); }
    Err(IncompleteHistory)
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) type Accepts = spec_fn(BatchSeal) -> bool;

pub(super) open spec fn point(start: BatchEnd, page: Seq<BatchSeal>, n: int) -> BatchEnd {
    if n == 0 { start }
    else { BatchEnd { segment: start.segment, last: page[n-1].last, chain: page[n-1].chain } }
}

pub(super) open spec fn ready(start: BatchEnd, target: VerifiedSeal, page: Seq<BatchSeal>) -> bool {
    &&& start.segment == target.tip().segment
    &&& start.last.0 < target.value().previous_last.0
    &&& page.len() > 0
}

pub(super) open spec fn edge(
    start: BatchEnd, target: VerifiedSeal, page: Seq<BatchSeal>, i: int, valid: Accepts,
) -> bool {
    let end = point(start, page, i);
    let next = page[i];
    let seal = target.value();
    &&& next.previous_last == end.last && next.previous == end.chain
    &&& end.last.0 < next.last.0 <= seal.previous_last.0
    &&& valid(next)
    &&& next.last == seal.previous_last ==> adjacent(next, seal)
}

pub(super) open spec fn complete(
    start: BatchEnd, target: VerifiedSeal, page: Seq<BatchSeal>, n: int, valid: Accepts,
) -> bool {
    &&& ready(start, target, page)
    &&& 0 < n <= page.len()
    &&& forall|j: int| 0 <= j < n ==> #[trigger] edge(start, target, page, j, valid)
    &&& n == page.len() || page[n-1].last == target.value().previous_last
}
}

/// A keeper can return batches beyond the requested gap. Stop at the first
/// exact link into the target. An empty initial beacon cannot advance a page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|x: &BatchSeal| #[trigger] authenticated.requires((x,)),
        forall|x: &BatchSeal, y: bool| #[trigger] authenticated.ensures((x,), y) ==> y == valid@(*x),
    ensures
        final(inspected)@ <= page@.len(),
        out.is_some() == (exists|n: int| #[trigger] complete(start, *target, page@, n, valid@)),
        out matches Some(end) ==> {
            let n = final(inspected)@ as int;
            &&& complete(start, *target, page@, n, valid@)
            &&& end == point(start, page@, n)
            &&& start.last.0 + n <= end.last.0 <= target.value().previous_last.0
        },
        out.is_none() && ready(start, *target, page@) ==> {
            let n = final(inspected)@ as int;
            &&& 0 < n
            &&& !edge(start, *target, page@, n-1, valid@)
            &&& forall|j: int| 0 <= j < n-1 ==> #[trigger] edge(start, *target, page@, j, valid@)
            &&& point(start, page@, n-1).last.0 < target.value().previous_last.0
        },
        !ready(start, *target, page@) ==> final(inspected)@ == 0,
))]
pub(super) fn bridge<F: Fn(&BatchSeal) -> bool>(
    start: BatchEnd, target: &VerifiedSeal, page: &[BatchSeal], authenticated: F,
    #[cfg(verus_keep_ghost)] valid: Ghost<Accepts>,
    #[cfg(verus_keep_ghost)] inspected: &mut Ghost<nat>,
) -> Option<BatchEnd> {
    let seal = target.seal();
    #[cfg(verus_keep_ghost)]
    proof! { *inspected = Ghost(0nat); }
    if start.segment.0 != target.end().segment.0 || start.last.0 >= seal.previous_last.0 || page.is_empty() {
        return None;
    }
    let mut end = start;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ready(start, *target, page@),
            *seal == target.value(),
            i <= page@.len(),
            end == point(start, page@, i as int),
            start.last.0 + i <= end.last.0 < seal.previous_last.0,
            forall|j: int| 0 <= j < i ==> #[trigger] edge(start, *target, page@, j, valid@),
            forall|x: &BatchSeal| #[trigger] authenticated.requires((x,)),
            forall|x: &BatchSeal, y: bool| #[trigger] authenticated.ensures((x,), y) ==> y == valid@(*x),
        decreases page@.len() - i,
    ))]
    while i < page.len() {
        let candidate = &page[i];
        #[cfg(verus_keep_ghost)]
        proof! { *inspected = Ghost(i as nat + 1); }
        if !candidate.links_after(end.last, &end.chain) || candidate.last.0 > seal.previous_last.0
            || !authenticated(candidate)
            || candidate.last.0 == seal.previous_last.0 && !seal.links_onto(candidate)
        {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(!edge(start, *target, page@, i as int, valid@));
                must_continue(start, *target, page@, valid@, i as int);
                assert forall|n: int| !#[trigger] complete(start, *target, page@, n, valid@) by {
                    if n > i && complete(start, *target, page@, n, valid@) { assert(false); }
                }
            }
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(edge(start, *target, page@, i as int, valid@));
        }
        end = BatchEnd { segment: start.segment, last: candidate.last, chain: candidate.chain };
        i += 1;
        if end.last.0 == seal.previous_last.0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(complete(start, *target, page@, i as int, valid@)); }
            return Some(end);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        *inspected = Ghost(i as nat);
        assert(complete(start, *target, page@, i as int, valid@));
    }
    Some(end)
}

#[cfg(verus_keep_ghost)]
verus! {
/// A page can end at its first target or at exhaustion. Every later
/// nonempty prefix after the target fails the strict advance condition.
pub(super) proof fn unique_count(
    start: BatchEnd, target: VerifiedSeal, page: Seq<BatchSeal>, valid: Accepts, n: int, m: int,
)
    requires complete(start, target, page, n, valid), complete(start, target, page, m, valid),
    ensures n == m,
{
    if n < m { assert(edge(start, target, page, n, valid)); }
    if m < n { assert(edge(start, target, page, m, valid)); }
}

proof fn must_continue(
    start: BatchEnd, target: VerifiedSeal, page: Seq<BatchSeal>, valid: Accepts, i: int,
)
    requires
        0 <= i < page.len(),
        forall|j: int| 0 <= j < i ==> #[trigger] edge(start, target, page, j, valid),
        point(start, page, i).last.0 < target.value().previous_last.0,
    ensures forall|n: int| #[trigger] complete(start, target, page, n, valid) ==> n > i,
{
    assert forall|n: int| #[trigger] complete(start, target, page, n, valid) implies n > i by {
        if n < i { assert(edge(start, target, page, n, valid)); }
    }
}

/// Split the keeper reply anywhere still short of the target. The two
/// pages inspect exactly the same prefix and leave exactly the same cursor.
pub(super) proof fn split_page(
    start: BatchEnd, target: VerifiedSeal, left: Seq<BatchSeal>, right: Seq<BatchSeal>, valid: Accepts,
    n: int,
)
    requires
        complete(start, target, left, left.len() as int, valid),
        left.last().last.0 < target.value().previous_last.0,
        right.len() > 0,
    ensures ({
        let mid = point(start, left, left.len() as int);
        let all = left + right;
        &&& complete(start, target, all, n, valid) ==
            complete(mid, target, right, n - left.len(), valid)
        &&& complete(start, target, all, n, valid) ==>
            point(start, all, n) == point(mid, right, n - left.len())
    }),
{
    let l = left.len() as int;
    let mid = point(start, left, l);
    let all = left + right;
    assert forall|i: int| 0 <= i < l implies #[trigger] edge(start, target, all, i, valid) by {
        assert(edge(start, target, left, i, valid));
        assert(all[i] == left[i]);
        if i > 0 { assert(all[i - 1] == left[i - 1]); }
    }
    assert(all[l-1] == left.last());
    must_continue(start, target, all, valid, l);
    assert forall|i: int| 0 <= i < right.len() implies
        edge(start, target, all, l+i, valid) == #[trigger] edge(mid, target, right, i, valid) by {
        assert(all[l+i] == right[i]);
        if i > 0 { assert(all[l+i-1] == right[i-1]); }
        assert(point(start, all, l+i) == point(mid, right, i));
    }
    if l < n <= all.len() {
        assert(all[n-1] == right[n-l-1]);
        if complete(start, target, all, n, valid) {
            assert forall|i: int| 0 <= i < n-l implies #[trigger] edge(mid, target, right, i, valid) by {
                assert(edge(start, target, all, l+i, valid));
            }
        }
        if complete(mid, target, right, n-l, valid) {
            assert forall|i: int| 0 <= i < n implies #[trigger] edge(start, target, all, i, valid) by {
                if i >= l { assert(edge(mid, target, right, i-l, valid)); }
            }
        }
    }
}
}
