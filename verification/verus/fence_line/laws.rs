// What a seal relies on: which lineages one span takes.

use crate::lineage::*;
use crate::issuer_order::{Stand, Turned, enrolled, newer, turned};
use crate::reseal::{Seal, a_span_takes_ranks, rank, resealed, sound, state, tidy};
use vstd::prelude::*;

verus! {

/// Joining receipts updates exactly the lineages selected by the public span predicate.
fn a_join_keeps_the_later_receipt(
    held: &[Seal], span: FenceSpan, asked: FenceLineage, previous: u64, offered: u64,
)
    requires
        sound(span), asked.ledger == span.start().ledger,
        tidy(asked.ledger, held@), state(held@, rank(asked), Some(previous)),
{
    let selected = span.contains(asked);
    let next = resealed(held, span, offered, true);
    proof {
        a_span_takes_ranks(span, asked);
        assert(state(next@, rank(asked), Some(if selected && previous < offered { offered } else { previous })));
    }
}

/// An equal edition with conflicting lineages can neither act nor be installed.
fn conflicting_lineages_cannot_enroll(held: Stand, offered: Stand, was_active: bool, active: bool)
    requires
        held.store_epoch == offered.store_epoch,
        held.generation == offered.generation,
        held.lineage != offered.lineage,
{
    let refusal = turned(offered, held);
    let next = enrolled(Some((held, was_active)), offered, active);
    assert(refusal == Some(Turned::Superseded));
    assert(next is None);
}

/// Replaying a stale activation cannot grant claims under a later issuer.
fn stale_activation_has_no_effect(held: Stand, offered: Stand, was_active: bool)
    requires newer(held, offered),
{
    let next = enrolled(Some((held, was_active)), offered, true);
    assert(next is Some);
    assert(next->0.keeps && next->0.active == was_active);
    if let Some(after) = next {
        let issuer = if after.keeps { held } else { offered };
        let active = if after.active { Some(issuer.lineage) } else { None };
        let stale = offered.lineage.permits_claim(true, active);
        let closed = held.lineage.permits_claim(false, active);
        assert(stale == (was_active && offered.lineage == held.lineage));
        assert(!closed);
    }
}

// LAW: the seal of one lineage shuts out its writers alone. The lineage after it, which the owner moves to, stays open.
pub fn a_seal_of_one_lineage_takes_no_other(sealed: FenceLineage, asked: FenceLineage) -> (out: bool)
    ensures out == (asked == sealed),
{
    FenceSpan::lineage(sealed).contains(asked)
}

// LAW: two ranges that meet leave no lineage between them and share none, so sealing one after the other is sealing both at once.
pub fn ranges_that_meet_are_one_range(from: FenceLineage, middle: FenceLineage, to: FenceLineage, asked: FenceLineage)
{
    let first = FenceSpan::new(from, FenceUpper::To(middle));
    let second = FenceSpan::new(middle, FenceUpper::To(to));
    let whole = FenceSpan::new(from, FenceUpper::To(to));
    if let (Some(first), Some(second), Some(whole)) = (first, second, whole) {
        let (in_first, in_second, in_whole) = (first.contains(asked), second.contains(asked), whole.contains(asked));
        proof {
            assert(first.takes(from) && second.takes(middle));
            assert(lower(from, middle) && lower(middle, to));
            if lower(asked, middle) { three_lineages(asked, middle, to); }
            if lower(asked, from) { three_lineages(asked, from, middle); }
        }
        assert(in_whole == (in_first || in_second));
        assert(!(in_first && in_second));
    }
}

// LAW: no range takes a lineage of another ledger, also where it ends at the first lineage of the next one.
pub fn a_range_stays_on_its_ledger(from: FenceLineage, upper: FenceUpper, asked: FenceLineage)
{
    if let Some(span) = FenceSpan::new(from, upper) {
        let taken = span.contains(asked);
        assert(taken ==> asked.ledger == from.ledger);
    }
}

// LAW: a range that is refused is empty, or names a lineage of another ledger.
pub fn a_refused_range_has_no_span(from: FenceLineage, to: FenceLineage)
{
    let out = FenceSpan::new(from, FenceUpper::To(to));
    proof { two_lineages(from, to); }
    assert(out is None && from.ledger == to.ledger ==> !lower(from, to));
    assert(out is None && from.ledger != to.ledger && to.marker == 0 && to.epoch == 0
        ==> !neighbours(from.ledger.0@, to.ledger.0@));
}

// LAW: a ledger begins at its first lineage.
pub fn no_lineage_stands_before_the_first(asked: FenceLineage)
{
    let first = FenceLineage::first(asked.ledger);
    proof { two_lineages(asked, asked); }
    assert(!lower(asked, first));
}

}
