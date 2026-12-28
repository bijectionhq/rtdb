//! The seals of a ledger that one more seal touches, and what stands in their place afterwards.
//!
//! All of them lie on one ledger, where [`rank`] numbers the lineages in their order. A seal is a stretch of that line, and what
//! holds for a lineage is the receipt of the seal that it lies in.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::coord::DatabaseId;
use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use super::{lineage::{lower, two_lineages}, mark::sealed, spans::{Run, after, covers, describes, seals}};
use super::{lineage::{FenceLineage, FenceSpan, FenceUpper}, spans::{Stretch, sealed_runs}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One stored seal: the lineages from `from` up to `upper`, sealed at `at`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Seal {
    pub(super) from: FenceLineage,
    pub(super) upper: FenceUpper,
    pub(super) at: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The place of a lineage on its ledger.
pub(super) open spec fn rank(lineage: FenceLineage) -> int { lineage.marker * 0x1_0000_0000 + lineage.epoch }

/// The place of a cut. The end of the ledger is past every lineage.
pub(super) open spec fn place(cut: FenceUpper) -> int {
    match cut { FenceUpper::To(lineage) => rank(lineage), FenceUpper::IdEnd => 0x1_0000_0000_0000_0000_0000_0000 }
}

pub(super) open spec fn on(ledger: DatabaseId, cut: FenceUpper) -> bool { cut matches FenceUpper::To(lineage) ==> lineage.ledger == ledger }

pub(super) open spec fn within(seal: Seal, n: int) -> bool { rank(seal.from) <= n < place(seal.upper) }

/// The new seal takes the lineage at `n`.
pub(super) open spec fn takes(span: FenceSpan, n: int) -> bool { rank(span.start()) <= n < place(span.end()) }

/// The seals lie on `ledger`, none is empty, and they stand in order and apart.
pub(super) open spec fn tidy(ledger: DatabaseId, held: Seq<Seal>) -> bool {
    &&& forall|i: int| 0 <= i < held.len() ==>
        (#[trigger] held[i]).from.ledger == ledger && on(ledger, held[i].upper) && rank(held[i].from) < place(held[i].upper)
    &&& forall|i: int, j: int| 0 <= i < j < held.len() ==> place((#[trigger] held[i]).upper) <= rank((#[trigger] held[j]).from)
}

/// The lineage at `n` is sealed with the receipt `at`, or by no seal.
pub(super) open spec fn state(held: Seq<Seal>, n: int, at: Option<u64>) -> bool {
    match at {
        Some(at) => exists|i: int| 0 <= i < held.len() && within(#[trigger] held[i], n) && held[i].at == at,
        None => forall|i: int| 0 <= i < held.len() ==> !within(#[trigger] held[i], n),
    }
}

pub(super) open spec fn sound(span: FenceSpan) -> bool { on(span.start().ledger, span.end()) && rank(span.start()) < place(span.end()) }

/// The ranks of one ledger say what the line says.
pub(super) proof fn ranks_are_the_line(a: FenceLineage, b: FenceLineage)
    requires a.ledger == b.ledger,
    ensures lower(a, b) == (rank(a) < rank(b)), 0 <= rank(a) < place(FenceUpper::IdEnd), rank(a) == rank(b) <==> a == b,
{
    two_lineages(a, a);
    assert(a.epoch < 0x1_0000_0000 && b.epoch < 0x1_0000_0000);
    if rank(a) == rank(b) { assert(a.marker == b.marker && a.epoch == b.epoch); }
}

/// A span takes a lineage of its ledger exactly where it takes its rank.
pub(super) proof fn a_span_takes_ranks(span: FenceSpan, lineage: FenceLineage)
    requires sound(span), lineage.ledger == span.start().ledger,
    ensures span.takes(lineage) == takes(span, rank(lineage)),
{
    ranks_are_the_line(lineage, span.start());
    if let FenceUpper::To(end) = span.end() { ranks_are_the_line(lineage, end); }
}

/// A lineage has one state.
proof fn one_state(ledger: DatabaseId, held: Seq<Seal>, n: int, a: Option<u64>, b: Option<u64>)
    requires tidy(ledger, held), state(held, n, a), state(held, n, b),
    ensures a == b,
{
    if let Some(x) = a {
        let i = choose|i: int| 0 <= i < held.len() && within(#[trigger] held[i], n) && held[i].at == x;
        if let Some(y) = b {
            let j = choose|j: int| 0 <= j < held.len() && within(#[trigger] held[j], n) && held[j].at == y;
            if i < j { assert(place(held[i].upper) <= rank(held[j].from)); }
            if j < i { assert(place(held[j].upper) <= rank(held[i].from)); }
        }
    }
}

/// Seals that don't take the lineage at `n` leave its receipt.
proof fn unmoved(receipts: Seq<Option<u64>>, others: Seq<Seal>, n: int, from: int, to: int)
    requires
        0 <= from <= to <= others.len(), receipts.len() == others.len() + 1,
        forall|k: int| 0 <= k < others.len() ==> #[trigger] receipts[k + 1]
            == (if within(others[k], n) { Some(sealed(receipts[k], others[k].at, true)) } else { receipts[k] }),
        forall|k: int| from <= k < to ==> !within(#[trigger] others[k], n),
    ensures receipts[to] == receipts[from],
    decreases to - from,
{
    if from < to {
        unmoved(receipts, others, n, from, to - 1);
        assert(!within(others[to - 1], n));
        assert(receipts[(to - 1) + 1] == receipts[to - 1]);
    }
}

/// The join of two registers seals here with each seal of the other in turn. `receipts` are those of the lineage at `n`, before
/// the first and after each, as [`resealed`] says. It ends with the later receipt of the two, or the one that there is.
pub(super) proof fn a_join_takes_every_seal(ledger: DatabaseId, others: Seq<Seal>, n: int, theirs: Option<u64>, receipts: Seq<Option<u64>>)
    requires
        tidy(ledger, others), state(others, n, theirs), receipts.len() == others.len() + 1,
        forall|k: int| 0 <= k < others.len() ==> #[trigger] receipts[k + 1]
            == (if within(others[k], n) { Some(sealed(receipts[k], others[k].at, true)) } else { receipts[k] }),
    ensures receipts.last() == (match theirs { Some(at) => Some(sealed(receipts[0], at, true)), None => receipts[0] }),
{
    match theirs {
        None => unmoved(receipts, others, n, 0, others.len() as int),
        Some(at) => {
            let i = choose|i: int| 0 <= i < others.len() && within(#[trigger] others[i], n) && others[i].at == at;
            assert forall|k: int| 0 <= k < others.len() && k != i implies !within(#[trigger] others[k], n) by {
                if k < i { assert(place(others[k].upper) <= rank(others[i].from)); }
                if i < k { assert(place(others[i].upper) <= rank(others[k].from)); }
            }
            unmoved(receipts, others, n, 0, i);
            assert(receipts[i + 1] == Some(sealed(receipts[i], at, true)));
            unmoved(receipts, others, n, i + 1, others.len() as int);
        }
    }
}

/// The cuts ascend on `ledger`, with one stretch between two neighbours.
spec fn lined(ledger: DatabaseId, cuts: Seq<FenceUpper>, stretches: Seq<Stretch>) -> bool {
    &&& cuts.len() == stretches.len() + 1
    &&& forall|i: int| 0 <= i < cuts.len() ==> on(ledger, #[trigger] cuts[i])
    &&& forall|i: int, j: int| 0 <= i < j < cuts.len() ==> place(#[trigger] cuts[i]) < place(#[trigger] cuts[j])
}

/// Each stretch says what holds for every lineage in it.
spec fn told(cuts: Seq<FenceUpper>, stretches: Seq<Stretch>, held: Seq<Seal>, span: FenceSpan) -> bool {
    forall|i: int, n: int| 0 <= i < stretches.len() && place(cuts[i]) <= n < place(cuts[i + 1]) ==>
        #[trigger] state(held, n, (#[trigger] stretches[i]).old) && takes(span, n) == stretches[i].covered
}

/// Some stretch holds each lineage between the outer cuts.
proof fn stretch_of(ledger: DatabaseId, cuts: Seq<FenceUpper>, stretches: Seq<Stretch>, n: int, upto: int) -> (at: int)
    requires lined(ledger, cuts, stretches), 0 < upto < cuts.len(), place(cuts[0]) <= n < place(cuts[upto]),
    ensures 0 <= at < upto, place(cuts[at]) <= n < place(cuts[at + 1]),
    decreases upto,
{
    if place(cuts[upto - 1]) <= n { upto - 1 } else { stretch_of(ledger, cuts, stretches, n, upto - 1) }
}
}

/// Whether `one` stands before `other`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires exists|ledger: DatabaseId| #[trigger] on(ledger, one) && on(ledger, other),
    ensures out == (place(one) < place(other)),
))]
fn below(one: FenceUpper, other: FenceUpper) -> bool {
    match one {
        FenceUpper::IdEnd => {
            #[cfg(verus_keep_ghost)]
            proof! { if let FenceUpper::To(other) = other { ranks_are_the_line(other, other); } }
            false
        }
        FenceUpper::To(one) => match other {
            FenceUpper::To(other) => {
                #[cfg(verus_keep_ghost)]
                proof! { ranks_are_the_line(one, other); two_lineages(one, other); }
                matches!(one.cmp(&other), Ordering::Less)
            }
            FenceUpper::IdEnd => {
                #[cfg(verus_keep_ghost)]
                proof! { ranks_are_the_line(one, one); }
                true
            }
        },
    }
}

/// Whether the new seal cuts `seal` or ends where it begins, or the other way round. One that it doesn't touch loses nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires sound(span), seal.from.ledger == span.start().ledger, on(span.start().ledger, seal.upper),
    ensures
        out == (rank(seal.from) <= place(span.end()) && rank(span.start()) <= place(seal.upper)),
        !out ==> forall|n: int| #[trigger] within(seal, n) ==> !takes(span, n),
))]
pub(super) fn touches(seal: Seal, span: FenceSpan) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { assert(on(span.start().ledger, FenceUpper::To(seal.from))); assert(on(span.start().ledger, FenceUpper::To(span.start()))); }
    let apart = below(span.upper(), FenceUpper::To(seal.from)) || below(seal.upper, FenceUpper::To(span.from()));
    !apart
}

/// Goes on to `to`, over lineages that `prior` holds for. No end of the span lies between.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        sound(span), lined(span.start().ledger, old(cuts)@, old(stretches)@), on(span.start().ledger, to),
        !(place(old(cuts)@.last()) < rank(span.start()) < place(to)),
        !(place(old(cuts)@.last()) < place(span.end()) < place(to)),
    ensures
        lined(span.start().ledger, final(cuts)@, final(stretches)@),
        final(cuts)@[0] == old(cuts)@[0],
        place(final(cuts)@.last()) == (if place(old(cuts)@.last()) < place(to) { place(to) } else { place(old(cuts)@.last()) }),
        forall|held: Seq<Seal>| #[trigger] told(old(cuts)@, old(stretches)@, held, span)
            && (forall|n: int| place(old(cuts)@.last()) <= n < place(to) ==> #[trigger] state(held, n, prior))
            ==> told(final(cuts)@, final(stretches)@, held, span),
))]
fn extend(cuts: &mut Vec<FenceUpper>, stretches: &mut Vec<Stretch>, to: FenceUpper, prior: Option<u64>, span: FenceSpan) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost cut = cuts@; let ghost had = stretches@; let ghost ledger = span.start().ledger; }
    let last = cuts[cuts.len() - 1];
    #[cfg(verus_keep_ghost)]
    proof! { assert(on(ledger, last)); assert(on(ledger, FenceUpper::To(span.start()))); }
    if !below(last, to) { return; }
    let covered = !below(last, FenceUpper::To(span.from())) && below(last, span.upper());
    cuts.push(to);
    stretches.push(Stretch { old: prior, covered });
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| 0 <= i < j < cuts@.len() implies place(#[trigger] cuts@[i]) < place(#[trigger] cuts@[j]) by {
            if j == cut.len() && i < cut.len() - 1 { assert(place(cut[i]) < place(cut[cut.len() - 1])); }
        }
        assert forall|held: Seq<Seal>| #[trigger] told(cut, had, held, span)
            && (forall|n: int| place(cut.last()) <= n < place(to) ==> #[trigger] state(held, n, prior))
            implies told(cuts@, stretches@, held, span) by {
            assert forall|i: int, n: int| 0 <= i < stretches@.len() && place(cuts@[i]) <= n < place(cuts@[i + 1]) implies
                #[trigger] state(held, n, (#[trigger] stretches@[i]).old) && takes(span, n) == stretches@[i].covered by {
                if i < had.len() {
                    assert(cuts@[i] == cut[i] && cuts@[i + 1] == cut[i + 1] && stretches@[i] == had[i]);
                    assert(state(held, n, had[i].old));
                } else {
                    assert(state(held, n, prior));
                }
            }
        }
    }
}

/// Goes on to `to`, with a cut at each end of the span that lies between.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        sound(span), lined(span.start().ledger, old(cuts)@, old(stretches)@), on(span.start().ledger, to),
        place(old(cuts)@.last()) <= place(to),
    ensures
        lined(span.start().ledger, final(cuts)@, final(stretches)@),
        final(cuts)@[0] == old(cuts)@[0],
        place(final(cuts)@.last()) == place(to),
        forall|held: Seq<Seal>| #[trigger] told(old(cuts)@, old(stretches)@, held, span)
            && (forall|n: int| place(old(cuts)@.last()) <= n < place(to) ==> #[trigger] state(held, n, prior))
            ==> told(final(cuts)@, final(stretches)@, held, span),
))]
fn go_on(cuts: &mut Vec<FenceUpper>, stretches: &mut Vec<Stretch>, to: FenceUpper, prior: Option<u64>, span: FenceSpan) {
    let from = FenceUpper::To(span.from());
    #[cfg(verus_keep_ghost)]
    proof! { assert(on(span.start().ledger, from)); }
    if below(from, to) { extend(cuts, stretches, from, prior, span); }
    if below(span.upper(), to) { extend(cuts, stretches, span.upper(), prior, span); }
    extend(cuts, stretches, to, prior, span);
}

/// What stands in the place of the seals that the new one touches, `held` in their order. A new seal takes a lineage that had
/// none, and keeps the receipt that one had, or takes the later one for a `join`. Every other lineage stays as it was.
#[cfg_attr(verus_keep_ghost, verifier::rlimit(60))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires sound(span), tidy(span.start().ledger, held@),
    ensures
        tidy(span.start().ledger, out@),
        forall|n: int, old: Option<u64>| #[trigger] state(held@, n, old) ==>
            state(out@, n, if takes(span, n) { Some(sealed(old, at, join)) } else { old }),
))]
pub(super) fn resealed(held: &[Seal], span: FenceSpan, at: u64, join: bool) -> Vec<Seal> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost ledger = span.start().ledger; }
    let mut start = FenceUpper::To(span.from());
    if held.len() > 0 {
        let first = FenceUpper::To(held[0].from);
        #[cfg(verus_keep_ghost)]
        proof! { assert(on(ledger, first) && on(ledger, start)); }
        if below(first, start) { start = first; }
    }
    let mut cuts = Vec::new();
    cuts.push(start);
    let mut stretches = Vec::new();
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= held@.len(),
            ledger == span.start().ledger,
            sound(span),
            tidy(ledger, held@),
            lined(ledger, cuts@, stretches@),
            told(cuts@, stretches@, held@, span),
            place(cuts@[0]) <= rank(span.start()),
            held@.len() > 0 ==> place(cuts@[0]) <= rank(held@[0].from),
            next == 0 ==> place(cuts@.last()) == place(cuts@[0]),
            next > 0 ==> place(cuts@.last()) == place(held@[next - 1].upper),
        decreases held@.len() - next,
    ))]
    while next < held.len() {
        let seal = held[next];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(seal == held@[next as int]);
            assert(on(ledger, FenceUpper::To(seal.from)));
            if next > 0 { assert(place(held@[next - 1].upper) <= rank(held@[next as int].from)); }
            assert forall|n: int| place(cuts@.last()) <= n < rank(seal.from) implies #[trigger] state(held@, n, None) by {
                assert forall|j: int| 0 <= j < held@.len() implies !within(#[trigger] held@[j], n) by {
                    if j < next - 1 { assert(place(held@[j].upper) <= rank(held@[next - 1].from)); }
                    if j > next { assert(place(held@[next as int].upper) <= rank(held@[j].from)); }
                }
            }
        }
        go_on(&mut cuts, &mut stretches, FenceUpper::To(seal.from), None, span);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|n: int| place(cuts@.last()) <= n < place(seal.upper) implies #[trigger] state(held@, n, Some(seal.at)) by {
                assert(within(held@[next as int], n));
            }
        }
        go_on(&mut cuts, &mut stretches, seal.upper, Some(seal.at), span);
        next += 1;
    }
    let last = cuts[cuts.len() - 1];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(on(ledger, last));
        assert forall|n: int| place(cuts@.last()) <= n implies #[trigger] state(held@, n, None) by {
            assert forall|j: int| 0 <= j < held@.len() implies !within(#[trigger] held@[j], n) by {
                if j < held@.len() - 1 { assert(place(held@[j].upper) <= rank(held@[held@.len() - 1].from)); }
            }
        }
    }
    if below(last, span.upper()) { go_on(&mut cuts, &mut stretches, span.upper(), None, span); }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|j: int| 0 <= j < held@.len() implies place(cuts@[0]) <= rank((#[trigger] held@[j]).from)
            && place(held@[j].upper) <= place(cuts@.last()) by {
            if j > 0 { assert(place(held@[0].upper) <= rank(held@[j].from)); }
            if j < held@.len() - 1 { assert(place(held@[j].upper) <= rank(held@[held@.len() - 1].from)); }
        }
    }
    let runs = sealed_runs(&stretches, at, join);
    let mut out: Vec<Seal> = Vec::new();
    let mut done = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            done <= runs@.len(),
            lined(ledger, cuts@, stretches@),
            describes(runs@, stretches@, stretches@.len() as int, at, join),
            out@.len() == done,
            forall|r: int| 0 <= r < done ==> FenceUpper::To((#[trigger] out@[r]).from) == cuts@[runs@[r].from as int]
                && out@[r].upper == cuts@[runs@[r].to as int] && out@[r].at == runs@[r].at,
        decreases runs@.len() - done,
    ))]
    while done < runs.len() {
        let run = runs[done];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(runs@[done as int].from < runs@[done as int].to <= stretches@.len());
            assert(place(cuts@[run.from as int]) < place(cuts@[run.to as int]));
            if let FenceUpper::To(end) = cuts@[run.to as int] { ranks_are_the_line(end, end); }
        }
        if let FenceUpper::To(from) = cuts[run.from] { out.push(Seal { from, upper: cuts[run.to], at: run.at }); }
        done += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < out@.len() implies (#[trigger] out@[i]).from.ledger == ledger && on(ledger, out@[i].upper)
            && rank(out@[i].from) < place(out@[i].upper) by {
            assert(runs@[i].from < runs@[i].to);
            assert(on(ledger, cuts@[runs@[i].from as int]) && on(ledger, cuts@[runs@[i].to as int]));
            assert(place(cuts@[runs@[i].from as int]) < place(cuts@[runs@[i].to as int]));
        }
        assert forall|i: int, j: int| 0 <= i < j < out@.len() implies place((#[trigger] out@[i]).upper) <= rank((#[trigger] out@[j]).from) by {
            assert(runs@[i].to <= runs@[j].from && runs@[j].from < runs@[j].to);
            if runs@[i].to < runs@[j].from { assert(place(cuts@[runs@[i].to as int]) < place(cuts@[runs@[j].from as int])); }
        }
        assert forall|n: int, old: Option<u64>| #[trigger] state(held@, n, old) implies
            state(out@, n, if takes(span, n) { Some(sealed(old, at, join)) } else { old }) by {
            reseals_one(ledger, held@, span, at, join, cuts@, stretches@, runs@, out@, n, old);
        }
    }
    out
}

#[cfg(verus_keep_ghost)]
verus! {
proof fn reseals_one(
    ledger: DatabaseId, held: Seq<Seal>, span: FenceSpan, at: u64, join: bool,
    cuts: Seq<FenceUpper>, stretches: Seq<Stretch>, runs: Seq<Run>, out: Seq<Seal>, n: int, old: Option<u64>,
)
    requires
        ledger == span.start().ledger, sound(span), tidy(ledger, held),
        lined(ledger, cuts, stretches), told(cuts, stretches, held, span),
        place(cuts[0]) <= rank(span.start()), place(span.end()) <= place(cuts.last()),
        forall|j: int| 0 <= j < held.len() ==> place(cuts[0]) <= rank((#[trigger] held[j]).from) && place(held[j].upper) <= place(cuts.last()),
        describes(runs, stretches, stretches.len() as int, at, join),
        out.len() == runs.len(),
        forall|r: int| 0 <= r < out.len() ==> FenceUpper::To((#[trigger] out[r]).from) == cuts[runs[r].from as int]
            && out[r].upper == cuts[runs[r].to as int] && out[r].at == runs[r].at,
        state(held, n, old),
    ensures state(out, n, if takes(span, n) { Some(sealed(old, at, join)) } else { old }),
{
    let new = if takes(span, n) { Some(sealed(old, at, join)) } else { old };
    let ends = cuts.len() - 1;
    if place(cuts[0]) <= n < place(cuts[ends]) {
        let i = stretch_of(ledger, cuts, stretches, n, ends);
        assert(state(held, n, stretches[i].old) && takes(span, n) == stretches[i].covered);
        one_state(ledger, held, n, old, stretches[i].old);
        assert(after(stretches[i], at, join) == new);
        match new {
            Some(receipt) => {
                assert(seals(runs, i));
                let r = choose|r: int| 0 <= r < runs.len() && covers(#[trigger] runs[r], i);
                assert(runs[r].at == receipt);
                if runs[r].from < i { assert(place(cuts[runs[r].from as int]) < place(cuts[i])); }
                if i + 1 < runs[r].to { assert(place(cuts[i + 1]) < place(cuts[runs[r].to as int])); }
                assert(within(out[r], n) && out[r].at == receipt);
            }
            None => {
                assert forall|r: int| 0 <= r < out.len() implies !within(#[trigger] out[r], n) by {
                    if within(out[r], n) {
                        let run = runs[r];
                        if i < run.from { if i + 1 < run.from { assert(place(cuts[i + 1]) < place(cuts[run.from as int])); } }
                        if run.to <= i { if run.to < i { assert(place(cuts[run.to as int]) < place(cuts[i])); } }
                        assert(covers(runs[r], i));
                    }
                }
            }
        }
    } else {
        if let Some(receipt) = old {
            let j = choose|j: int| 0 <= j < held.len() && within(#[trigger] held[j], n) && held[j].at == receipt;
            assert(place(cuts[0]) <= rank(held[j].from));
        }
        assert forall|r: int| 0 <= r < out.len() implies !within(#[trigger] out[r], n) by {
            let run = runs[r];
            assert(run.from < run.to <= stretches.len());
            if 0 < run.from { assert(place(cuts[0]) < place(cuts[run.from as int])); }
            if run.to < ends { assert(place(cuts[run.to as int]) < place(cuts[ends])); }
        }
    }
}
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::coord::DatabaseId;

    const LEDGER: DatabaseId = DatabaseId([7; 16]);

    fn at(epoch: u32) -> FenceLineage { FenceLineage { ledger: LEDGER, marker: 1, epoch } }

    fn seal(from: u32, to: u32, receipt: u64) -> Seal { Seal { from: at(from), upper: FenceUpper::To(at(to)), at: receipt } }

    fn span(from: u32, to: u32) -> FenceSpan { FenceSpan { from: at(from), upper: FenceUpper::To(at(to)) } }

    #[test]
    fn joining_the_last_lineage_keeps_the_later_receipt_through_the_ledger_end() {
        let last = FenceLineage { ledger: LEDGER, marker: u64::MAX, epoch: u32::MAX };
        let before = FenceLineage { epoch: u32::MAX - 1, ..last };
        let prefix = Seal { from: before, upper: FenceUpper::To(last), at: u64::MAX };
        let tail = FenceSpan::lineage(last);
        assert!(touches(prefix, tail));
        let joined = resealed(&[prefix], tail, u64::MAX, true);
        assert_eq!(joined, [Seal { from: before, upper: FenceUpper::IdEnd, at: u64::MAX }]);
        assert_eq!(resealed(&joined, tail, 0, true), joined);
    }

    /// Unrun.
    #[test]
    fn a_seal_changes_nothing_outside_its_span() {
        let held = [seal(1, 4, 3), seal(6, 9, 5)];
        assert_eq!(resealed(&held, span(3, 7), 8, false), [seal(1, 4, 3), seal(4, 6, 8), seal(6, 9, 5)]);
        assert_eq!(resealed(&held, span(3, 7), 8, true), [seal(1, 3, 3), seal(3, 7, 8), seal(7, 9, 5)]);
        assert_eq!(resealed(&held, span(4, 6), 3, false), [seal(1, 6, 3), seal(6, 9, 5)]);
        assert_eq!(resealed(&[], FenceSpan { from: at(2), upper: FenceUpper::IdEnd }, 8, false), [Seal { from: at(2), upper: FenceUpper::IdEnd, at: 8 }]);
    }

    /// Unrun.
    #[test]
    fn a_seal_touches_those_that_end_where_it_begins() {
        assert!(touches(seal(1, 3, 1), span(3, 5)) && touches(seal(5, 6, 1), span(3, 5)));
        assert!(!touches(seal(1, 2, 1), span(3, 5)) && !touches(seal(6, 7, 1), span(3, 5)));
    }
}
