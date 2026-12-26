//! Composition laws for the decisions used by the production callers.

use crate::{
    carry_step as carry, geodesic_step as geodesic, ledger_step as ledger, reactions_step as reactions,
    pieces::{Encounter, append, instant},
    restored_opening_step as opening,
};
use vstd::prelude::*;

verus! {

/// A meter that keeps what it counted either shows it or goes on with it, and never does both.
proof fn a_kept_count_goes_to_one_place<T>(carries: bool, counted: T, empty: T)
    requires counted != empty,
    ensures (carry::shown_after(carries, counted, empty) == counted) <==> (carry::held_after(carries, true, counted, empty) == empty),
{
}

/// A meter that does not keep starts each step from nothing.
proof fn a_forgetful_meter_starts_again<T>(carries: bool, counted: T, empty: T)
    ensures carry::held_after(carries, false, counted, empty) == empty,
{
}

/// An opening that is written opens under its own version and under no other, and gives back its salt and its fields.
proof fn what_is_written_is_opened(version: u8, other: u8, salt: Seq<u8>, fields: Seq<u8>)
    requires salt.len() == 32,
    ensures
        opening::opens(opening::written(version, salt, fields), other) <==> other == version,
        opening::written(version, salt, fields).subrange(1, 33) == salt,
        opening::written(version, salt, fields).subrange(33, (33 + fields.len()) as int) == fields,
{
    let bytes = opening::written(version, salt, fields);
    assert(bytes[0] == version);
    assert(bytes.subrange(1, 33) =~= salt);
    assert(bytes.subrange(33, (33 + fields.len()) as int) =~= fields);
}

/// Two openings with the same bytes are one opening.
proof fn bytes_name_one_opening(version: u8, salt: Seq<u8>, fields: Seq<u8>, salt2: Seq<u8>, fields2: Seq<u8>)
    requires
        salt.len() == 32,
        salt2.len() == 32,
        opening::written(version, salt, fields) == opening::written(version, salt2, fields2),
    ensures salt == salt2, fields == fields2,
{
    what_is_written_is_opened(version, version, salt, fields);
    what_is_written_is_opened(version, version, salt2, fields2);
    assert(opening::written(version, salt, fields).len() == 33 + fields.len());
    assert(opening::written(version, salt2, fields2).len() == 33 + fields2.len());
}

/// A reclaim never waits for the block of the asker, and a block that was read is not missing.
proof fn a_reclaim_waits_only_for_unread_owners(owner: u64, listed: u64)
    ensures !ledger::missing(owner, owner, false), !ledger::missing(owner, listed, true),
{
}

/// Owners that follow each other ascend over any distance, so a column never lists one owner twice.
proof fn listed_owners_ascend(one: u64, two: u64, three: u64, held: u64, granted: u64)
    requires ledger::follows(Some(one), two, held), ledger::follows(Some(two), three, granted),
    ensures ledger::follows(Some(one), three, granted), !ledger::follows(Some(three), one, held),
{
}

/// A column that lists nothing has its version byte alone, and each owner adds two numbers.
proof fn each_owner_adds_two_numbers(owners: int)
    ensures ledger::column_len(0) == 1, ledger::column_len(owners + 1) == ledger::column_len(owners) + 16,
{
}

/// An enrollment that observes a version observes each later one.
proof fn an_enrollment_stays(enrolled_at: u64, at: u64, later: u64)
    requires reactions::enrolled(enrolled_at, at), at <= later,
    ensures reactions::enrolled(enrolled_at, later),
{
}

/// An erase with no single coordinate reaches every lane and remains so after any further change.
pub fn an_erase_reaches_every_lane<H>(prior: Option<H>, later: reactions::Wake)
{
    let erase = reactions::wake_for(None, true);
    assert(erase == Some(reactions::Wake::Every));
    if let Some(wake) = erase {
        let all = reactions::combine(prior, wake);
        assert(all is None);
        let after = reactions::combine(all, later);
        assert(after is None);
    }
}

/// A signed coordinate adds exactly that coordinate even when the signed address names an erase.
pub fn a_signed_address_keeps_its_coordinate<H>(prior: H, h: u32, erase: bool)
{
    let signed = reactions::wake_for(Some(h), erase);
    assert(signed == Some(reactions::Wake::One(h)));
    if let Some(wake) = signed {
        let next = reactions::combine(Some(prior), wake);
        assert(next == Some((prior, h)));
    }
}

/// A cut at an end of the paths is never tangent. It may still be an encounter of its own.
proof fn an_end_is_never_tangent(after: Option<(bool, bool)>, near: bool)
    ensures !geodesic::tangent(None, after, near), !geodesic::tangent(after, None, near), geodesic::bounded(None),
{
}

/// The neighbours of a tangent cut bound it on both sides.
proof fn a_tangent_cut_is_bounded(before: Option<(bool, bool)>, after: Option<(bool, bool)>, near: bool)
    requires geodesic::tangent(before, after, near),
    ensures geodesic::bounded(before), geodesic::bounded(after),
{
}

/// A tangent generates its own contact and cannot also be an inside end of the next piece.
fn a_tangent_stays_out_of_the_inside_span(
    before: f64, current: f64, after: f64, radius: f64, near: bool, next_inside: bool,
)
    requires crate::float::ieee(),
{
    let left = Some(geodesic::compare_neighbour(current, before, radius));
    let right = Some(geodesic::compare_neighbour(current, after, radius));
    let touches = geodesic::is_tangent(left, right, near);
    let inside = geodesic::inside_cut(touches, current, radius);
    let contact = geodesic::is_lone_contact(touches, false, left, right);
    let span = geodesic::crossing(inside, next_inside, false, false);
    if touches {
        assert(near && contact && !inside);
        assert(crate::float::above(before, radius) && crate::float::above(after, radius));
        assert(current.ieee_le(before) && current.ieee_le(after));
        assert(span is Outside || span is Enters);
    }
}

/// Both directions select the same closer cut unless the two distances tie.
fn the_minimum_is_independent_of_direction(from: f64, to: f64, first: f64, second: f64)
    requires crate::float::ieee(), crate::float::number(first), crate::float::number(second),
{
    proof { crate::float::one_is_at_most(first, second); }
    let forward = geodesic::closest_cut(from, to, first, second);
    let reverse = geodesic::closest_cut(to, from, second, first);
    assert(forward != reverse ==> first.ieee_le(second) && second.ieee_le(first));
    assert(forward != reverse ==> forward == from && reverse == to);
}

/// A point exactly at the end neither splits the encounter nor moves a tied minimum.
fn touching_preserves_the_first_minimum(start: f64, end: f64, closest: f64, distance: f64)
    requires crate::float::ieee(), crate::float::number(end),
{
    let mut answer = Vec::new();
    append(&mut answer, Encounter { from: start, to: end, closest, distance_m: distance });
    append(&mut answer, instant(end, distance));
    assert(answer@.len() == 1);
    assert(answer@[0].from == start && answer@[0].to == end);
    assert(answer@[0].closest == closest && answer@[0].distance_m == distance);
}

/// Halving ends: an interval at the deepest level is never halved.
proof fn halving_ends(limit: u32, exhausted: bool)
    ensures !geodesic::halved(limit, limit, exhausted),
{
}

}
