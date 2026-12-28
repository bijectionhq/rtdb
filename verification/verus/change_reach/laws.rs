//! What a guard's seek of the change index returns.

use super::index_key::{ordered_spec, KeyRange};
use super::posting::{changes_key_spec, position_spec};
use super::reach::{changed_after, expiring_at, prefix_entries, prefixed, reaches};
use super::row_postings::{expired, expires_spec, posts, put_postings, swept, units_spec, unneeded};
use super::posting::Entry;
use super::row_key::{one_row, row_key_spec};
use super::filter::Compare;
use super::term::{expiry_window, inside, satisfies_all};
use vstd::prelude::*;

verus! {

/// CHANGE-REACH-1: the ranges sought for a place and for a family hold the change entry of every batch after the basis
/// that wrote a row there. `RTDB.Core.ChangePosting.batch_posts_each` says every put, delete and erase posts one.
fn a_guards_ranges_hold_every_later_change(place: &[u8], family: &[u8], since: u64) -> (out: (KeyRange, KeyRange))
    ensures
        forall|position: u64, id: Seq<u8>| position > since
            ==> #[trigger] reaches(out.0, changes_key_spec(place@, position, id)),
        forall|held: Seq<u8>, position: u64, id: Seq<u8>| super::index_key::extends(held, family@)
            ==> #[trigger] reaches(out.1, changes_key_spec(held, position, id)),
{
    let at = changed_after(place, since);
    let under = prefix_entries(family);
    proof {
        assert forall|held: Seq<u8>, position: u64, id: Seq<u8>| super::index_key::extends(held, family@)
            implies #[trigger] reaches(under, changes_key_spec(held, position, id)) by {
            let tail = position_spec(position as nat) + id;
            assert(changes_key_spec(held, position, id) =~= ordered_spec(held) + tail);
        }
    }
    (at, under)
}

/// The stamped key written for a change decodes to the row that changed.
/// The linked relation gives the same result in RTDB.Link.change_posting.posted_entry_recovers_row.
fn posted_entry_recovers_row(place: &[u8], position: u64, id: &[u8]) {
    let posted = super::posting::changes_key(place, position, id);
    let skip = 8usize;
    let read = super::keys::entry_row(&posted, skip);
    proof {
        let rest = position_spec(position as nat) + id@;
        assert(rest.len() == 8 + id@.len());
        assert(posted@ =~= row_key_spec(place@, rest));
        assert(read is Some);
        let row = read.unwrap();
        let (p, tail) = choose|p: Seq<u8>, tail: Seq<u8>|
            posted@ == #[trigger] row_key_spec(p, tail) && skip <= tail.len()
                && row@ == row_key_spec(p, tail.skip(skip as int));
        one_row(place@, rest, p, tail);
        assert(rest.skip(skip as int) =~= id@);
        assert(row@ == row_key_spec(place@, id@));
    }
}

/// CHANGE-REACH-2: a put posts an entry for each unit and for its expiry, and the range sought for a unit, for a window of
/// expiries at the row's place or for a family of places holds the entry.
fn a_put_is_found_by_its_unit_and_its_expiry<Table>(
    units: Vec<(Table, [u8; 32])>, expires: Option<(Table, i64)>, place: &[u8], id: &[u8], key: &[u8], sought: Vec<u8>,
    from: Option<i64>, to: Option<i64>, family: &[u8],
) -> (out: (Vec<Entry<Table>>, KeyRange, KeyRange, KeyRange))
    ensures
        forall|u: int| 0 <= u < units@.len() ==> posts(#[trigger] out.0@[u], units@[u].0, units_spec(units@[u].1@, key@), key@),
        forall|u: int| 0 <= u < units@.len() && units@[u].1@ == sought@
            ==> #[trigger] reaches(out.1, units_spec(units@[u].1@, key@)),
        expires matches Some((index, at)) ==> {
            &&& posts(out.0@[units@.len() as int], index, expires_spec(place@, at, id@), key@)
            &&& (from matches Some(from) ==> from <= at) && (to matches Some(to) ==> at < to)
                ==> reaches(out.2, expires_spec(place@, at, id@))
            &&& super::index_key::extends(place@, family@) ==> reaches(out.3, expires_spec(place@, at, id@))
        },
{
    let ghost named = sought@;
    let ghost all = units@;
    let ghost exp = expires;
    let by_unit = prefixed(sought);
    let by_expiry = expiring_at(place, from, to);
    let under = prefix_entries(family);
    let entries = put_postings(units, expires, place, id, key);
    proof {
        assert forall|u: int| 0 <= u < all.len() && all[u].1@ == named
            implies #[trigger] reaches(by_unit, units_spec(all[u].1@, key@)) by {
            assert(super::index_key::extends(units_spec(all[u].1@, key@), named));
        }
        if let Some((_, at)) = exp {
            let tail = super::big_endian::bytes(super::signed_word::signed_spec(at)) + id@;
            assert(expires_spec(place@, at, id@) =~= ordered_spec(place@) + tail);
        }
    }
    (entries, by_unit, by_expiry, under)
}

/// CHANGE-REACH-3: a sweep ends no expiry entry that a version it leaves visible needs. Where it removes the row, each
/// visible version had expired, and none is left.
fn a_sweep_ends_only_unneeded_entries(visible: Vec<Option<i64>>, now: i64, nominated: i64) -> (out: (bool, bool))
    ensures
        out.0 ==> forall|v: int| 0 <= v < visible@.len() ==> expired(#[trigger] visible@[v], now),
        !out.0 && out.1 ==> forall|v: int| 0 <= v < visible@.len() ==> #[trigger] visible@[v] != Some(nominated),
{
    let ghost before = visible@;
    let mut left = visible;
    let removes = swept(&left, now);
    if removes { left.clear(); }
    let ends = unneeded(nominated, &left);
    (removes, ends)
}

/// CHANGE-REACH-4: where a filter's comparisons choose a seek of the expiries at a place, the range holds the entry of
/// every row there that satisfies them all.
fn a_selected_expiry_is_sought(terms: &[(Compare, i64)], place: &[u8]) -> (out: Option<KeyRange>)
    ensures out matches Some(range) ==> forall|at: i64, id: Seq<u8>| satisfies_all(terms@, at)
        ==> #[trigger] reaches(range, expires_spec(place@, at, id)),
{
    match expiry_window(terms) {
        Some((from, to)) => Some(expiring_at(place, from, to)),
        None => None,
    }
}

}
