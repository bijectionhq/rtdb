#![allow(unexpected_cfgs)]

//! Bind each verified reply to the corresponding group of prepared records.

use logkeeper_contract::{AppendExpectation, Digest32, Lsn, SegmentId};
use super::groups;
#[cfg(verus_keep_ghost)]
use core::ops::Range;
#[cfg(verus_keep_ghost)]
use super::groups::{Width, admitted, greedy, joined, readable};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) type Step<T> = spec_fn(Digest32, T) -> Digest32;

pub(super) open spec fn bound<T, S: Fn(&Digest32, &T) -> Digest32>(step: S, model: Step<T>) -> bool {
    &&& forall |prior: &Digest32, row: &T| #[trigger] step.requires((prior, row))
    &&& forall |prior: &Digest32, row: &T, d: Digest32| #[trigger] step.ensures((prior, row), d)
        ==> d == model(*prior, *row)
}

pub(super) open spec fn ordered<T>(
    step: Step<T>, seed: Digest32, rows: Seq<(Lsn, T)>, n: int,
) -> Digest32
    decreases n,
{
    if n <= 0 { seed } else { step(ordered(step, seed, rows, n - 1), rows[n - 1].1) }
}
}

/// This digest binds the bytes and masking bits before encryption.
/// The positioned plaintext root independently binds the count and commitments.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall |prior: &Digest32, row: &T| #[trigger] step.requires((prior, row)),
    ensures forall |model: Step<T>| #[trigger] bound(*step, model) ==> out == ordered(model, seed, rows@, rows@.len() as int),
))]
pub(super) fn digest<T, S: Fn(&Digest32, &T) -> Digest32>(
    rows: &[(Lsn, T)], seed: Digest32, step: &S,
) -> Digest32 {
    let mut previous = seed;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= rows.len(),
            forall |prior: &Digest32, row: &T| #[trigger] step.requires((prior, row)),
            forall |model: Step<T>| #[trigger] bound(*step, model) ==> previous == ordered(model, seed, rows@, i as int),
        decreases rows.len() - i,
    ))]
    while i < rows.len() {
        let row = &rows[i].1;
        let next = step(&previous, row);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(step.ensures((&previous, row), next));
            assert forall |model: Step<T>| #[trigger] bound(*step, model) implies next == ordered(model, seed, rows@, i + 1) by {
                assert(next == model(previous, rows@[i as int].1));
                assert(next == ordered(model, seed, rows@, i + 1));
            }
        }
        previous = next;
        i += 1;
    }
    previous
}

#[cfg(verus_keep_ghost)]
verus! {
#[verifier::reject_recursive_types(T)]
#[verifier::reject_recursive_types(P)]
pub(super) ghost struct Evidence<T, P> {
    pub ordered: spec_fn(Seq<P>) -> bool,
    pub packet: spec_fn(P) -> (SegmentId, AppendExpectation, Digest32),
    pub caller: spec_fn(SegmentId, Seq<(Lsn, T)>, Option<i64>) -> Option<AppendExpectation>,
    pub step: Step<T>,
}

pub(super) open spec fn projections<T, P, R: Fn(&P) -> (SegmentId, AppendExpectation, Digest32),
    C: Fn(SegmentId, &[(Lsn, T)], Option<i64>) -> Option<AppendExpectation>>(
    m: Evidence<T, P>, read: R, caller: C,
) -> bool {
    &&& forall |p: &P| #[trigger] read.requires((p,))
    &&& forall |p: &P, r: (SegmentId, AppendExpectation, Digest32)|
        #[trigger] read.ensures((p,), r) ==> r == (m.packet)(*p)
    &&& forall |s: SegmentId, group: &[(Lsn, T)], c: Option<i64>|
        group@.len() > 0 ==> #[trigger] caller.requires((s, group, c))
    &&& forall |s: SegmentId, group: &[(Lsn, T)], c: Option<i64>, r: Option<AppendExpectation>|
        #[trigger] caller.ensures((s, group, c), r) ==> r == (m.caller)(s, group@, c)
}

pub(super) open spec fn binds<T, P>(
    m: Evidence<T, P>, rows: Seq<(Lsn, T)>, g: Range<usize>, packet: P, seed: Digest32, ceiling: Option<i64>,
) -> bool {
    let group = rows.subrange(g.start as int, g.end as int);
    let (segment, receipt, sent) = (m.packet)(packet);
    let expected = (m.caller)(segment, group, ceiling);
    &&& expected is Some
    &&& receipt.request().refines(expected.unwrap().request())
    &&& sent == ordered(m.step, seed, group, group.len() as int)
}

pub(super) open spec fn prefix<T, P>(
    m: Evidence<T, P>, rows: Seq<(Lsn, T)>, groups: Seq<Range<usize>>, packets: Seq<P>,
    seed: Digest32, ceiling: Option<i64>, k: int,
) -> bool {
    forall |i: int| 0 <= i < k ==> #[trigger] binds(m, rows, groups[i], packets[i], seed, ceiling)
}
pub(super) open spec fn binds_model<T, P, F: Fn(&T) -> usize, A: Fn(&[P]) -> bool,
    R: Fn(&P) -> (SegmentId, AppendExpectation, Digest32),
    C: Fn(SegmentId, &[(Lsn, T)], Option<i64>) -> Option<AppendExpectation>,
    S: Fn(&Digest32, &T) -> Digest32>(
    packets: &[P], size: F, ordered: A, read: R, caller: C, step: S,
    width: Width<T>, model: Evidence<T, P>,
) -> bool {
    &&& readable(size, width)
    &&& bound(step, model.step)
    &&& projections(model, read, caller)
    &&& ordered.requires((packets,))
    &&& forall |b: bool| #[trigger] ordered.ensures((packets,), b) ==> b == (model.ordered)(packets@)
}
}

/// Reconstruct the entire partition before comparing any replies.
/// After count and adjacency agree, stop at the first incompatible group.
/// Only a complete match yields the last receipt position.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
    requires
        forall |row: &T| #[trigger] size.requires((row,)),
        forall |prior: &Digest32, row: &T| #[trigger] step.requires((prior, row)),
        forall |p: &P| #[trigger] read.requires((p,)),
        forall |s: SegmentId, group: &[(Lsn, T)], c: Option<i64>|
            group@.len() > 0 ==> #[trigger] caller.requires((s, group, c)),
        ordered.requires((packets,)),
    ensures
        forall|width: Width<T>, model: Evidence<T, P>|
            #[trigger] binds_model(packets, size, ordered, read, caller, step, width, model) ==>
            if records@.len() == 0 || !admitted(records@, width, records@.len() as int) {
                out is None
            } else {
                exists|gs: Seq<Range<usize>>| {
                    let ready = packets@.len() == gs.len() && (model.ordered)(packets@);
                    &&& greedy(records@, width, gs, records@.len() as int)
                    &&& (out is Some) == (ready && prefix(model, records@, gs, packets@, seed, ceiling, gs.len() as int))
                    &&& out matches Some(end) ==> gs.len() > 0
                        && end == (model.packet)(packets@.last()).1.request().last
                }
            },
))]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        forall |row: &T| #[trigger] size.requires((row,)),
        forall |prior: &Digest32, row: &T| #[trigger] step.requires((prior, row)),
        forall |p: &P| #[trigger] read.requires((p,)),
        forall |s: SegmentId, group: &[(Lsn, T)], c: Option<i64>|
            group@.len() > 0 ==> #[trigger] caller.requires((s, group, c)),
        ordered.requires((packets,)),
    ensures
        forall|width: Width<T>, model: Evidence<T, P>|
            #[trigger] binds_model(packets, size, ordered, read, caller, step, width, model) ==>
            if records@.len() == 0 || !admitted(records@, width, records@.len() as int) {
                out is None && final(matched)@ == 0 && final(ranges)@.len() == 0
            } else {
                let gs = final(ranges)@;
                let ready = packets@.len() == gs.len() && (model.ordered)(packets@);
                let i = final(matched)@ as int;
                &&& greedy(records@, width, gs, records@.len() as int)
                &&& (out is Some) == (ready && prefix(model, records@, gs, packets@, seed, ceiling, gs.len() as int))
                &&& i <= gs.len() && i <= packets@.len()
                &&& prefix(model, records@, gs, packets@, seed, ceiling, i)
                &&& !ready ==> i == 0
                &&& out matches Some(end) ==> i == gs.len() && i > 0
                    && end == (model.packet)(packets@.last()).1.request().last
                &&& out is None && ready ==> i < gs.len() && !binds(model, records@, gs[i], packets@[i], seed, ceiling)
            },
))]
pub(super) fn bind<T, P, F: Fn(&T) -> usize, A: Fn(&[P]) -> bool,
    R: Fn(&P) -> (SegmentId, AppendExpectation, Digest32),
    C: Fn(SegmentId, &[(Lsn, T)], Option<i64>) -> Option<AppendExpectation>,
    S: Fn(&Digest32, &T) -> Digest32>(
    records: &[(Lsn, T)], packets: &[P], seed: Digest32, ceiling: Option<i64>,
    size: F, ordered: A, read: R, caller: C, step: S,
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))] ranges: &mut Ghost<Seq<Range<usize>>>,
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))] matched: &mut Ghost<nat>,
) -> Option<Lsn> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        *matched = Ghost(0nat);
        *ranges = Ghost(Seq::empty());
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    let mut inspected = verus_exec_expr! { Ghost(0nat) };
    let Ok(groups) = groups::split(
        records, size, (), (),
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))] &mut inspected,
    ) else { return None; };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { *ranges = Ghost(groups@); }
    if packets.len() != groups.len() { return None; }
    let adjacent = ordered(packets);
    #[cfg(verus_keep_ghost)]
    proof! { assert(ordered.ensures((packets,), adjacent)); }
    if !adjacent { return None; }
    let mut i = 0;
    let mut through = None;
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(
        invariant
            i <= groups.len(), packets.len() == groups.len(),
            groups@.len() > 0,
            forall|k: int| 0 <= k < groups@.len() ==> (#[trigger] groups@[k]).start < groups@[k].end <= records@.len(),
            forall |row: &T| #[trigger] size.requires((row,)),
            forall |prior: &Digest32, row: &T| #[trigger] step.requires((prior, row)),
            forall |p: &P| #[trigger] read.requires((p,)),
            forall |s: SegmentId, group: &[(Lsn, T)], c: Option<i64>|
                group@.len() > 0 ==> #[trigger] caller.requires((s, group, c)),
            ordered.requires((packets,)),
            ordered.ensures((packets,), true),
            forall|width: Width<T>, model: Evidence<T, P>|
                #[trigger] binds_model(packets, size, ordered, read, caller, step, width, model) ==> {
                &&& through == if i == 0 { None } else { Some((model.packet)(packets@[i - 1]).1.request().last) }
                &&& (model.ordered)(packets@)
                &&& records@.len() > 0 && admitted(records@, width, records@.len() as int)
                &&& greedy(records@, width, groups@, records@.len() as int)
                &&& prefix(model, records@, groups@, packets@, seed, ceiling, i as int)
            },
        decreases groups.len() - i,
    ))]
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= groups.len(), matched@ == i, packets.len() == groups.len(),
            ranges@ == groups@,
            groups@.len() > 0,
            forall|k: int| 0 <= k < groups@.len() ==> (#[trigger] groups@[k]).start < groups@[k].end <= records@.len(),
            forall |row: &T| #[trigger] size.requires((row,)),
            forall |prior: &Digest32, row: &T| #[trigger] step.requires((prior, row)),
            forall |p: &P| #[trigger] read.requires((p,)),
            forall |s: SegmentId, group: &[(Lsn, T)], c: Option<i64>|
                group@.len() > 0 ==> #[trigger] caller.requires((s, group, c)),
            ordered.requires((packets,)),
            ordered.ensures((packets,), true),
            forall|width: Width<T>, model: Evidence<T, P>|
                #[trigger] binds_model(packets, size, ordered, read, caller, step, width, model) ==> {
                &&& through == if i == 0 { None } else { Some((model.packet)(packets@[i - 1]).1.request().last) }
                &&& (model.ordered)(packets@)
                &&& records@.len() > 0 && admitted(records@, width, records@.len() as int)
                &&& greedy(records@, width, groups@, records@.len() as int)
                &&& prefix(model, records@, groups@, packets@, seed, ceiling, i as int)
            },
        decreases groups.len() - i,
    ))]
    while i < groups.len() {
        let range = &groups[i];
        let group = records.split_at(range.end).0.split_at(range.start).1;
        let packet = &packets[i];
        let (segment, receipt, sent) = read(packet);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(group@ =~= records@.subrange(range.start as int, range.end as int));
            assert(read.ensures((packet,), (segment, receipt, sent)));
        }
        let expected = caller(segment, group, ceiling);
        #[cfg(verus_keep_ghost)]
        proof! { assert(caller.ensures((segment, group, ceiling), expected)); }
        let agrees = match expected {
            Some(request) if request.refine(&receipt).is_some() => {
                let actual = digest(group, seed, &step);
                let same = actual == sent;
                #[cfg(verus_keep_ghost)]
                proof! { if same { assert(actual =~= sent); } }
                same
            }
            _ => false,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|width: Width<T>, model: Evidence<T, P>|
                #[trigger] binds_model(packets, size, ordered, read, caller, step, width, model) implies
                agrees == binds(model, records@, groups@[i as int], packets@[i as int], seed, ceiling) by {
                assert(joined(records@, width, groups@, i as int));
                assert((segment, receipt, sent) == (model.packet)(*packet));
                assert(expected == (model.caller)(segment, group@, ceiling));
            }
        }
        if !agrees { return None; }
        through = Some(receipt.last());
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { *matched = Ghost(matched@ + 1); }
        i += 1;
    }
    through
}
