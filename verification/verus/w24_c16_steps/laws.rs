//! Composition laws for the register, typed values, clocks and resolution records.

use crate::{declared, domain_step, effects_step, founder_authority_step, owner_counters_step, place_step, resolve_step};
use crate::{key::{is_at, one_row, row_key_spec}, range::{complete, holds, place_key_range, place_of_range, places_of_ranges, selected, whole_range}};
use crate::selector::{Selector, digest_prefix, lists};
use std::collections::BTreeSet;
use vstd::std_specs::btree::btree_set_inv;
use vstd::{prelude::*, view::DeepView};

verus! {

fn only_an_acquired_turn_separates_the_policies(acquired: bool, waiting: u32) {
    let first = effects_step::timed_wait(true, acquired, waiting);
    let each = effects_step::timed_wait(false, acquired, waiting);
    assert(first ==> each);
    assert((each != first) <==> acquired && waiting > 0);
}

proof fn bounds_round_trip(bound: founder_authority_step::StaleWorkBound)
    ensures founder_authority_step::opened(founder_authority_step::encoded(bound)) == bound,
{
}

proof fn no_declaration_is_distinct_from_declared_zero()
    ensures founder_authority_step::opened(None) != founder_authority_step::opened(Some(0u64)),
{
}

proof fn a_domain_name_fits_the_column_length(name: Seq<u8>)
    requires declared::well_formed(name),
    ensures domain_step::bucketable(name, true), !domain_step::bucketable(name, false),
{
}

proof fn a_repeated_column_is_never_admissible(columns: Vec<String>, first: int, second: int)
    requires 0 <= first < second < columns@.len(), columns@[first]@ == columns@[second]@,
    ensures !domain_step::permitted(Some(columns)),
{
}

proof fn wall_labels_recover_the_reading(micros: i64)
    ensures
        effects_step::wall_parts(micros).0 * 1_000_000_000 + effects_step::wall_parts(micros).1 == micros * 1_000,
        0 <= effects_step::wall_parts(micros).1 < 1_000_000_000,
{
}

/// The returned parts identify the original reading even before the epoch.
fn query_labels_have_a_unique_second(micros: i64, other_second: i64, other_nanos: u32) {
    let (seconds, nanos) = effects_step::query_parts(micros);
    proof { wall_labels_recover_the_reading(micros); }
    assert((seconds as int) * 1_000_000_000 + nanos == (micros as int) * 1_000);
    assert(other_nanos < 1_000_000_000 &&
        (other_second as int) * 1_000_000_000 + other_nanos == (micros as int) * 1_000
        ==> seconds == other_second && nanos == other_nanos);
}

proof fn a_new_counter_is_first_due_after_the_add(amount: u128, at: i64, end: i64, closes: i64)
    requires owner_counters_step::can_add(true, at, end), end < closes,
    ensures
        owner_counters_step::index_of(Some(owner_counters_step::fresh(amount, closes))) == (Some(closes), true),
        at < closes,
        !owner_counters_step::can_add(true, closes, end),
{
}

proof fn revisions_never_return(first: u64, next: u64)
    requires owner_counters_step::advances(Some(first), next),
    ensures !owner_counters_step::advances(Some(next), first),
{
}

proof fn a_missing_namespace_cannot_authorize_replay(expected: [u8; 32], receipt: u64)
    ensures resolve_step::replay_receipt_spec(resolve_step::in_namespace_spec(None, expected), receipt) is None,
{
}

proof fn framing_preserves_the_signed_body(domain: Seq<u8>, revision: u64, body: Seq<u8>)
    ensures
        resolve_step::tagged(founder_authority_step::prefix(domain, revision), body).len()
            == domain.len() + 8 + body.len(),
{
}

proof fn a_place_list_never_starts_like_a_family(count: usize)
    ensures place_step::header(Some(count))[0] != place_step::header(None)[0],
{
}

/// The range includes every id of this place and excludes even a longer place with the same prefix.
fn a_range_selects_exactly_its_place(place: &[u8], other: &[u8], id: &[u8])
    requires place@.len() <= 65535, other@.len() <= 65535,
{
    let range = place_key_range(place).unwrap();
    let key = place_step::owned_key(other, id);
    proof {
        assert(holds(range, key@) == is_at(key@, place@));
        if holds(range, key@) {
            let second = choose|second: Seq<u8>| key@ == #[trigger] row_key_spec(place@, second);
            one_row(other@, id@, place@, second);
        }
        if place@ == other@ {
            assert(key@ == row_key_spec(place@, id@));
            assert(is_at(key@, place@));
        }
        assert(holds(range, key@) == (place@ == other@));
    }
}

/// Every place the writer can encode is recovered, including the one with no successor.
fn a_whole_place_round_trips(place: &[u8])
    requires place@.len() <= 65535,
{
    let range = place_key_range(place).unwrap();
    let found = place_of_range(&range);
    assert(whole_range(range, place@));
    assert(found matches Some(named) && named@ == place@);
}

/// The place of any accepted range is present even when the same place occurs elsewhere.
fn every_accepted_range_names_a_member(ranges: &[(Vec<u8>, Option<Vec<u8>>)], at: usize, place: &[u8])
    requires
        at < ranges@.len(), whole_range(ranges@[at as int], place@),
        forall|i: int| 0 <= i < ranges@.len() ==> complete(#[trigger] ranges@[i]),
{
    let places = places_of_ranges(ranges).unwrap();
    assert(selected(ranges@, ranges@.len() as int, place@));
    assert(places.deep_view().contains(place@));
}

/// Once both checks succeed, reversing a conflict check preserves its witness.
fn checked_overlap_is_symmetric(left: &Selector, right: &Selector)
    requires left.kept(), right.kept(),
{
    if left.check().is_ok() && right.check().is_ok() {
        let forward = left.overlaps(right);
        let reverse = right.overlaps(left);
        proof {
            if forward {
                let p = choose|p: Seq<u8>| #[trigger] left.admitted(p) && #[trigger] right.admitted(p);
                assert(right.admitted(p) && left.admitted(p));
            }
            if reverse {
                let p = choose|p: Seq<u8>| #[trigger] right.admitted(p) && #[trigger] left.admitted(p);
                assert(left.admitted(p) && right.admitted(p));
            }
            assert(forward == reverse);
        }
    }
}

proof fn place_fields_preserve_the_tag(all: Seq<&Vec<u8>>, count: usize, end: int)
    requires 0 <= end <= all.len(),
    ensures
        digest_prefix(all, count, end).len() > 0,
        digest_prefix(all, count, end)[0] == place_step::tag(false),
    decreases end,
{
    if end > 0 {
        place_fields_preserve_the_tag(all, count, end - 1);
    }
}

fn digest_separates_families(places: BTreeSet<Vec<u8>>, family: Vec<u8>)
    requires btree_set_inv(&places),
{
    let named = Selector::Places(places);
    let group = Selector::Family(family);
    let explicit = named.digest_bytes();
    let by_family = group.digest_bytes();
    proof {
        let all = choose|all: Seq<&Vec<u8>>| #[trigger] lists(all, places@)
            && explicit@ == digest_prefix(all, places@.len() as usize, all.len() as int);
        place_fields_preserve_the_tag(all, places@.len() as usize, all.len() as int);
        assert(explicit@[0] != by_family@[0]);
        assert(explicit@ != by_family@);
    }
}

proof fn a_family_digest_includes_the_length_and_every_byte(family: Seq<u8>)
    ensures (place_step::header(None) + place_step::framed(family)).len() == 9 + family.len(),
{
}

}
