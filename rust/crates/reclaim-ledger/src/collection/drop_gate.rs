//! When a live segment may lose its key, by what its journal row says, and which segments still owe a drop. Verus area
//! `drop_gate`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::retirement::{self, Row, SegmentRetirementState};

/// What the row of a segment says before anything else is read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Opening {
    Dropped,
    /// No generation is left for another send.
    StillNeeded,
    /// A terminal drop owns the key. Only its tombstone is followed.
    Follow,
    /// The basis and the older segments decide. `prepared` says that an earlier send can have reached the key homes.
    Judge { prepared: bool },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Gate {
    StillNeeded,
    /// Nothing is sent. An earlier send is followed to its end.
    Follow,
    /// The send that was prepared goes out again.
    Retry,
    /// The keepers are asked, and the archive has to account for the segment.
    Admit,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) type Names<I> = spec_fn(I) -> u128;

pub(super) open spec fn projects<I, F: Fn(I) -> u128>(key: F, id: Names<I>) -> bool {
    &&& forall|i: I| #[trigger] call_requires(key, (i,))
    &&& forall|i: I, out: u128| #[trigger] call_ensures(key, (i,), out) ==> out == id(i)
}

pub(super) open spec fn total<I, F: Fn(I) -> u128>(key: F) -> bool {
    &&& forall|i: I| #[trigger] call_requires(key, (i,))
    &&& forall|i: I, a: u128, b: u128| #[trigger] call_ensures(key, (i,), a) && #[trigger] call_ensures(key, (i,), b) ==> a == b
}

pub(super) open spec fn result_of<I, F: Fn(I) -> u128>(key: F) -> Names<I> {
    |i: I| choose|out: u128| call_ensures(key, (i,), out)
}

proof fn total_projects<I, F: Fn(I) -> u128>(key: F)
    requires total(key),
    ensures projects(key, result_of(key)),
{
    assert forall|i: I, out: u128| #[trigger] call_ensures(key, (i,), out) implies out == result_of(key)(i) by {
        assert(exists|y: u128| call_ensures(key, (i,), y));
        let c = choose|y: u128| call_ensures(key, (i,), y);
        assert(call_ensures(key, (i,), c));
        assert(result_of(key)(i) == c);
    }
}

/// A row among the first `n` names `segment`, and is settled or not as `settled` says.
pub(super) open spec fn row_of<I, D>(rows: Seq<(I, Row<D>)>, n: int, id: Names<I>, segment: u128, settled: bool) -> bool {
    exists|j: int| 0 <= j < n && id((#[trigger] rows[j]).0) == segment && (rows[j].1.state is Settled) == settled
}

/// `segment` still owes a drop: an unsettled row names it, or it stands and no row does.
pub(super) open spec fn owes<I, D>(standing: Seq<u128>, rows: Seq<(I, Row<D>)>, id: Names<I>, segment: u128) -> bool {
    ||| row_of(rows, rows.len() as int, id, segment, false)
    ||| standing.contains(segment) && !row_of(rows, rows.len() as int, id, segment, true)
}

proof fn pushed_is_kept(rows: Seq<u128>, one: u128)
    ensures
        rows.push(one).contains(one),
        forall|x: u128| #[trigger] rows.contains(x) ==> rows.push(one).contains(x),
{
    assert(rows.push(one)[rows.len() as int] == one);
    assert forall|x: u128| #[trigger] rows.contains(x) implies rows.push(one).contains(x) by {
        let i = choose|i: int| 0 <= i < rows.len() && rows[i] == x;
        assert(rows.push(one)[i] == x);
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Dropped <==> (state matches Some(held) && held is Settled),
        out is Follow <==> (state matches Some(held) && held is Terminal),
        out is StillNeeded <==> (state matches Some(SegmentRetirementState::Withdrawn(last)) && last == u128::MAX),
        out matches Opening::Judge { prepared } ==> prepared == (state matches Some(held) && (held is First || held is Shared)),
))]
pub(super) fn opening<D: Copy>(state: Option<SegmentRetirementState<D>>) -> Opening {
    let Some(held) = state else { return Opening::Judge { prepared: false } };
    match held {
        SegmentRetirementState::Settled(_) => Opening::Dropped,
        SegmentRetirementState::Terminal => Opening::Follow,
        SegmentRetirementState::Withdrawn(last) if last == u128::MAX => Opening::StillNeeded,
        _ => Opening::Judge { prepared: held.prepared() },
    }
}

/// `covered` says that the trim basis covers the whole segment, and `oldest` that no older segment can still have its key.
/// Nothing is sent without both, also where a send was prepared before.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Retry || out is Admit <==> covered && oldest,
        out is Retry || out is Follow <==> prepared,
))]
pub(super) fn gate(prepared: bool, covered: bool, oldest: bool) -> Gate {
    match (covered && oldest, prepared) {
        (true, true) => Gate::Retry,
        (true, false) => Gate::Admit,
        (false, true) => Gate::Follow,
        (false, false) => Gate::StillNeeded,
    }
}

/// Whether a row names `segment`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires projects(key, id@),
    ensures out <==> row_of(rows@, rows@.len() as int, id@, segment, true) || row_of(rows@, rows@.len() as int, id@, segment, false),
))]
fn named<I: Copy, D: Copy, K: Fn(I) -> u128>(
    rows: &[(I, Row<D>)], segment: u128, key: K, #[cfg(verus_keep_ghost)] id: Ghost<Names<I>>,
) -> bool {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rows@.len(), projects(key, id@),
            forall|j: int| 0 <= j < at ==> (id@)((#[trigger] rows@[j]).0) != segment,
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let row = rows[at];
        if key(row.0) == segment {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert((id@)(rows@[at as int].0) == segment);
                assert(row_of(rows@, rows@.len() as int, id@, segment, rows@[at as int].1.state is Settled));
            }
            return true;
        }
        at += 1;
    }
    false
}

/// The segments that `standing` or a row names and that no settled row ended. One can be named twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total(key),
    ensures forall|segment: u128| #[trigger] out@.contains(segment) <==> owes(standing@, rows@, result_of(key), segment),
))]
pub(super) fn owed<I: Copy, D: Copy, K: Fn(I) -> u128 + Copy>(
    standing: &[u128], rows: &[(I, Row<D>)], key: K,
) -> Vec<u128> {
    #[cfg(verus_keep_ghost)]
    let id: Ghost<Names<I>> = verus_exec_expr! { Ghost(result_of(key)) };
    #[cfg(verus_keep_ghost)]
    proof! { total_projects(key); }
    let mut out: Vec<u128> = Vec::new();
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rows@.len(), projects(key, id@),
            forall|segment: u128| #[trigger] out@.contains(segment) <==> row_of(rows@, at as int, id@, segment, false),
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let row = rows[at];
        let segment = key(row.0);
        let settled = row.1.state.deadline().is_some();
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; let ghost n = at as int; }
        if retirement::owes_a_drop(false, Some(settled)) { out.push(segment); }
        #[cfg(verus_keep_ghost)]
        proof! {
            pushed_is_kept(before, segment);
            assert(rows@[n] == row && settled == (row.1.state is Settled));
            assert forall|x: u128| #[trigger] out@.contains(x) == row_of(rows@, n + 1, id@, x, false) by {
                if out@.contains(x) {
                    let i = choose|i: int| 0 <= i < out@.len() && #[trigger] out@[i] == x;
                    if i < before.len() {
                        assert(before[i] == x);
                        assert(before.contains(x));
                        let j = choose|j: int| 0 <= j < n && (id@)((#[trigger] rows@[j]).0) == x && (rows@[j].1.state is Settled) == false;
                        assert((id@)(rows@[j].0) == x);
                    } else {
                        assert((id@)(rows@[n].0) == x);
                    }
                }
                if row_of(rows@, n + 1, id@, x, false) {
                    let j = choose|j: int| 0 <= j < n + 1 && (id@)((#[trigger] rows@[j]).0) == x && (rows@[j].1.state is Settled) == false;
                    if j < n { assert(row_of(rows@, n, id@, x, false)); assert(before.contains(x)); }
                }
            }
        }
        at += 1;
    }
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= standing@.len(), projects(key, id@),
            forall|segment: u128| #[trigger] out@.contains(segment) <==> row_of(rows@, rows@.len() as int, id@, segment, false)
                || (standing@.take(next as int).contains(segment) && !row_of(rows@, rows@.len() as int, id@, segment, true)),
        decreases standing@.len() - next,
    ))]
    while next < standing.len() {
        let segment = standing[next];
        let row = if named(rows, segment, key, #[cfg(verus_keep_ghost)] id) { Some(true) } else { None };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; let ghost n = next as int; }
        // An unsettled row of it is counted above.
        if retirement::owes_a_drop(true, row) { out.push(segment); }
        #[cfg(verus_keep_ghost)]
        proof! {
            pushed_is_kept(before, segment);
            pushed_is_kept(standing@.take(n), segment);
            assert(standing@.take(n + 1) =~= standing@.take(n).push(segment));
            assert forall|x: u128| #[trigger] standing@.take(n + 1).contains(x) implies standing@.take(n).contains(x) || x == segment by {
                let i = choose|i: int| 0 <= i < n + 1 && #[trigger] standing@.take(n + 1)[i] == x;
                if i < n {
                    assert(standing@.take(n)[i] == x);
                    assert(standing@.take(n).contains(x));
                }
            }
            assert forall|x: u128| #[trigger] out@.contains(x) implies before.contains(x) || (x == segment && row is None) by {
                let i = choose|i: int| 0 <= i < out@.len() && #[trigger] out@[i] == x;
                if i < before.len() {
                    assert(before[i] == x);
                    assert(before.contains(x));
                }
            }
            assert forall|x: u128| #[trigger] out@.contains(x) <==>
                row_of(rows@, rows@.len() as int, id@, x, false)
                || (standing@.take(n + 1).contains(x) && !row_of(rows@, rows@.len() as int, id@, x, true)) by {
                if before.contains(x) {
                    if row is None {
                        assert(out@ == before.push(segment));
                        assert(out@.contains(x));
                    } else {
                        assert(out@ == before);
                    }
                }
                if standing@.take(n).contains(x) {
                    assert(standing@.take(n).push(segment).contains(x));
                    assert(standing@.take(n + 1).contains(x));
                }
                if x == segment {
                    if row is None {
                        assert(out@ == before.push(segment));
                        assert(out@.contains(segment));
                    } else if !row_of(rows@, rows@.len() as int, id@, segment, true) {
                        assert(row_of(rows@, rows@.len() as int, id@, segment, false));
                        assert(before.contains(segment));
                    }
                }
            }
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(standing@.take(standing@.len() as int) =~= standing@); }
    out
}
