//! Composition laws for the decisions used by the six production callers.

use crate::{
    erasure_behind_step as behind, erasure_stage_step::ErasureStage, evidence_step as evidence, object_step as object,
    counts as stability, read_demand_step as demand, segment_distance_step as distance,
};
use vstd::prelude::*;

verus! {

/// The two ends of a weight take opposite corners of the box: the lowest has no more documents and no fewer holders.
proof fn a_weight_is_bounded_from_opposite_corners(least: i128, most: i128, held: (i128, i128))
    requires least <= most, 0 < held.0 <= held.1,
    ensures
        stability::lowest(least, held) matches Some(low) ==> low.0 <= stability::highest(most, held).0
            && stability::highest(most, held).1 <= low.1,
        stability::lowest(least, held) is Some,
{
}

/// The lowest average never has a longer corpus or fewer documents than the highest one.
proof fn an_average_is_bounded_from_opposite_corners(length: (i128, i128), documents: (i128, i128))
    requires length.0 <= length.1, documents.0 <= documents.1,
    ensures
        stability::corners(length, documents).0.0 <= stability::corners(length, documents).1.0,
        stability::corners(length, documents).0.1 >= stability::corners(length, documents).1.1,
{
}

/// A climb goes on exactly where the same comparison certifies the pair.
proof fn a_climb_needs_what_an_outsider_needs(tied: bool, above: bool, bound: int)
    ensures
        !(stability::climbed(tied, Some((above, bound))) is Unproved) <==> stability::certifies(tied, Some(above)),
        !(stability::climbed::<int>(tied, None) is Unproved) <==> stability::certifies(tied, None),
        stability::climbed(tied, Some((above, bound))) matches stability::Climb::Above(next) ==>
            !tied && above && next == bound,
{
}

/// A key has one first slash, so it has one split.
proof fn a_key_splits_in_one_place(key: Seq<u8>, one: usize, other: usize)
    requires object::slash_at(key, 9, Some(one)), object::slash_at(key, 9, Some(other)),
    ensures one == other,
{
    if one < other {
        assert(key[one as int] != 47);
    } else if other < one {
        assert(key[other as int] != 47);
    }
}

/// A key without a slash behind its root has no split at all.
proof fn an_unbroken_key_has_no_split(key: Seq<u8>, at: usize)
    requires object::slash_at(key, 9, None),
    ensures !object::slash_at(key, 9, Some(at)),
{
    if 9 <= at < key.len() {
        assert(key[at as int] != 47);
    }
}

/// The job hears of every change of stage, and of nothing else.
proof fn only_a_change_is_told(before: ErasureStage, after: ErasureStage)
    ensures behind::verdict(before, after) is Held <==> before == after,
{
}

/// An alert is the only news that leaves a database that was on track.
proof fn a_database_on_track_only_alerts_or_throttles(after: ErasureStage)
    requires !(after is OnTrack),
    ensures
        behind::verdict(ErasureStage::OnTrack, after) is Alerted <==> after is Reprioritized,
        !(behind::verdict(ErasureStage::OnTrack, after) is Eased),
{
}

/// Each step of the search keeps one of the two outer ends and moves the other one to a probe.
proof fn a_narrowed_interval_keeps_one_end(cuts: (f64, f64, f64, f64), lower: bool)
    ensures
        lower ==> distance::part(cuts, lower) == (cuts.0, cuts.2),
        !lower ==> distance::part(cuts, lower) == (cuts.1, cuts.3),
{
}

/// The retained sample lies in the next interval and has the smaller measured distance.
/// Ordering the input cuts is a separate obligation of the floating-point probe calculation.
fn refinement_keeps_the_nearer_sample(
    cuts: (f64, f64, f64, f64), first: f64, second: f64, left: f64, resolution: f64,
)
    requires
        crate::float::ieee(),
        crate::float::number(first), crate::float::number(second),
        cuts.0.ieee_le(cuts.1), cuts.1.ieee_le(cuts.2), cuts.2.ieee_le(cuts.3),
{
    proof { crate::float::one_is_at_most(first, second); }
    let next = distance::refine(cuts, (first, second), left, resolution);
    assert(next is Resolved <==> left.ieee_le(resolution));
    match next {
        distance::Refinement::Resolved => {},
        distance::Refinement::MeasureLower { interval, kept } => {
            assert(interval.0.ieee_le(kept.0) && kept.0.ieee_le(interval.1));
            assert(kept == (cuts.1, first));
            assert(kept.1.ieee_le(second));
        },
        distance::Refinement::MeasureUpper { interval, kept } => {
            assert(interval.0.ieee_le(kept.0) && kept.0.ieee_le(interval.1));
            assert(kept == (cuts.2, second));
            assert(kept.1.ieee_le(first));
            assert(!first.ieee_le(second));
        },
    }
}

/// A clock that stands still changes no count, so reads of one minute add up.
proof fn a_minute_rolls_once(held: (u64, u64, u64), now: u64)
    ensures demand::rolled(demand::rolled(held, now), now) == demand::rolled(held, now),
{
}

/// The last minute's reads stand for one minute more and for no longer.
proof fn a_quiet_database_is_forgotten_in_two_minutes(held: (u64, u64, u64), next: u64, later: u64)
    requires held.0 < next < later,
    ensures
        demand::rolled(demand::rolled(held, next), later).1 == 0,
        demand::rolled(demand::rolled(held, next), later).2 == 0,
{
}

/// A database without a read still has one follower.
proof fn an_idle_database_has_one_follower(each: int)
    requires each > 0,
    ensures demand::width(0, each) == 1,
{
    vstd::arithmetic::div_mod::lemma_small_mod(0nat, each as nat);
    vstd::arithmetic::div_mod::lemma_basic_div(0, each);
}

/// A root that ends before a position ends before each later one.
proof fn an_earlier_root_stays_earlier(owned: bool, through: u64, at: u64, later: u64)
    requires evidence::before(owned, through, at), at <= later,
    ensures evidence::before(owned, through, later),
{
}

/// The coordinate of a root is the published one wherever there is one, whatever the listing says.
proof fn a_published_coordinate_ignores_the_listing(published: u64, one: u64, other: u64, digest: Option<[u8; 32]>)
    ensures
        evidence::coordinate(evidence::through(Some(published), one), digest)
            == evidence::coordinate(evidence::through(Some(published), other), digest),
{
}

}
