//! Composition laws for the production decisions mounted here.

use crate::{
    counts::{self, TextBounds, TextStatistics},
    revocation_carry_step as carry,
    stability_step::{self as stability, Boxing},
};
use vstd::prelude::*;

verus! {

/// Full bands admit exactly the valid integer counts of the original term width.
/// The scorer independently checks its rounded average.
fn empty_rank_admits_exactly_the_valid_counts(now: &TextStatistics, terms: usize) -> (out: bool)
    ensures out <==> (counts::valid(now) && now.frequencies@.len() == terms),
{
    let bounds = TextBounds::uniform(terms, stability::every_count());
    let admitted = bounds.admits_counts(now, terms);
    proof {
        assert(bounds.documents.max == i128::MAX);
        if counts::valid(now) && now.frequencies@.len() == terms {
            assert forall|i: int| 0 <= i < terms implies
                bounds.frequencies@[i].min <= #[trigger] now.frequencies@[i] <= bounds.frequencies@[i].max by {
                assert(bounds.frequencies@[i] == bounds.documents);
            }
        }
    }
    admitted
}

/// A rank without candidates holds in every corpus, and no other rank does.
proof fn only_an_empty_rank_is_unbounded(candidates: nat, centers: bool)
    ensures stability::boxed(candidates as int, centers) is Unbounded <==> candidates == 0,
{
}

/// A rank whose center carries no box is checked at that center alone.
proof fn an_unsound_center_admits_only_itself(candidates: nat)
    requires candidates > 0,
    ensures stability::boxed(candidates as int, false) is Exact,
{
}

/// Rechecking the original center still requires valid corpus counts.
fn a_center_admits_itself_exactly_when_valid(center: &TextStatistics) -> (accepted: bool)
    ensures accepted <==> counts::valid(center),
{
    center.exact_center(center)
}

/// The scorer's average and the integer counts must both fit the witness.
fn a_box_requires_both_checks(bounds: &TextBounds, now: &TextStatistics, terms: usize, average_inside: bool)
{
    let counts_inside = bounds.admits_counts(now, terms);
    let accepted = bounds.inside_box(now, terms, average_inside);
    assert(accepted <==> (counts_inside && average_inside));
}

/// More patience keeps a pace that fits.
proof fn more_patience_keeps_the_pace(every: u64, patience: u64, longer: u64)
    requires carry::paced(every, patience), patience <= longer,
    ensures carry::paced(every, longer),
{
}

}
