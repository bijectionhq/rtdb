//! From the cells of a page to the choice of a read: a page that the read leaves out holds no row that it looks for.

use crate::key_bound::{self, known};
use crate::page_bounds::{a_count_speaks_of_each_row, byte_bounds, count_present, holds_bytes, holds_number, latest_end, later_end, may_close, over_by, reads_bytes, reads_present, shown};
use crate::page_choice::{current_until, IdSummary, Looks, PageSeen, Stored};
use crate::page_ids;
use crate::page_instants::{enclosed, within, LeafTimes};
use crate::page_times::{Held, PageTimes};
use rtdb_value::float_bits::{key_of, nan};
use vstd::prelude::*;

verus! {

/// PAGE-BOUNDS-1. One page from end to end. `row_id`, `key` and `has_key` read the cells of its rows, and the three slices
/// are its times. The writer takes the bounds from them and refuses times that `leaf` does not enclose, whatever `leaf` is.
/// The reader makes of the bounds what it knows of the page. Where a read then leaves the page out, no row of the page is one
/// that it looks for. `ends` are the ends of the rows, `upper` is the ceiling of the branch above the page, which the writer holds
/// against them, and `file` is what the page's file records of them.
fn a_page_left_out_holds_no_wanted_row<'a, E, I, K, P>(
    looks: &Looks<'_>, row_id: I, key: K, has_key: P, valid_from: &[i64], valid_to: &[i64], system_from: &[i64],
    leaf: LeafTimes, ends: &[i64], upper: i64, file: Option<i64>, rows: Ghost<Seq<Stored>>,
) -> (opened: Option<bool>)
    where
        I: Fn(usize) -> Result<Option<&'a [u8]>, E>,
        K: Fn(usize) -> Result<Option<&'a [u8]>, E>,
        P: Fn(usize) -> Result<bool, E>,
    requires
        looks.sound(),
        rows@.len() == valid_from@.len(), valid_to@.len() == valid_from@.len(), system_from@.len() == valid_from@.len(),
        ends@.len() == valid_from@.len(),
        forall|row: usize| row < rows@.len() ==> #[trigger] call_requires(row_id, (row,)),
        forall|row: usize| row < rows@.len() ==> #[trigger] call_requires(key, (row,)),
        forall|row: usize| row < rows@.len() ==> #[trigger] call_requires(has_key, (row,)),
        forall|row: usize, found: Result<Option<&'a [u8]>, E>| row < rows@.len() && #[trigger] call_ensures(row_id, (row,), found)
            && found is Ok ==> shown(found->Ok_0) == Some(rows@[row as int].id),
        forall|row: usize, found: Result<Option<&'a [u8]>, E>| row < rows@.len() && #[trigger] call_ensures(key, (row,), found)
            && found is Ok ==> shown(found->Ok_0) == rows@[row as int].key,
        forall|row: usize, found: Result<bool, E>| row < rows@.len() && #[trigger] call_ensures(has_key, (row,), found)
            && found is Ok ==> found->Ok_0 == (rows@[row as int].key is Some),
        forall|row: int| 0 <= row < rows@.len() ==> {
            &&& (#[trigger] rows@[row]).id.len() == 16
            &&& rows@[row].times == (Held {
                system_from: system_from@[row] as int, valid_from: valid_from@[row] as int, valid_to: valid_to@[row] as int,
            })
            &&& rows@[row].until == ends@[row]
            &&& (file matches Some(last) ==> rows@[row].until <= last)
        },
    ensures opened == Some(false) ==> forall|row: int| 0 <= row < rows@.len() ==> !looks.wants(#[trigger] rows@[row]),
{
    let count = valid_from.len();
    let ghost ids = Seq::new(count as nat, |row: int| Some(rows@[row].id));
    let ghost keys = Seq::new(count as nat, |row: int| rows@[row].key);
    let ghost named = Seq::new(count as nat, |row: int| rows@[row].key is Some);
    let id_ends = byte_bounds(None, 0, count, row_id);
    let key_ends = byte_bounds(None, 0, count, key);
    let with_key = count_present(0, count, has_key);
    proof {
        assert(reads_bytes(0, count, row_id, ids));
        assert(reads_bytes(0, count, key, keys));
        assert(reads_present(0, count, has_key, named));
    }
    let id_ends = match id_ends { Ok(ends) => ends, Err(_) => return None };
    let key_ends = match key_ends { Ok(ends) => ends, Err(_) => return None };
    let with_key = match with_key { Ok(found) => found, Err(_) => return None };
    if with_key > i32::MAX as usize { return None; }
    if !enclosed(leaf.least_valid_from, None, valid_from) || !enclosed(None, leaf.most_valid_to, valid_to)
        || !enclosed(leaf.least_system_from, leaf.most_system_from, system_from) {
        return None;
    }
    let latest = later_end(None, latest_end(ends));
    if !may_close(upper, latest) { return None; }
    let iids = page_ids::of_column(match &id_ends { Some(ends) => Some(ends.parts()), None => None });
    let summary = IdSummary::Column(Some(with_key as i64));
    let page = PageSeen {
        keys: match &key_ends { Some(ends) => Some(ends.parts()), None => None },
        iids,
        times: PageTimes { min_system_from: leaf.least_system_from, max_system_from: leaf.most_system_from, valid: leaf.valid() },
        until: current_until(file, Some(upper)),
        names_keys: summary.may_name(),
    };
    let opens = looks.opens(&page);
    proof {
        a_count_speaks_of_each_row(named, 0, count as int);
        assert(summary.fits(with_key as nat));
        assert forall|row: int| 0 <= row < rows@.len() implies page.encloses(#[trigger] rows@[row]) by {
            let version = rows@[row];
            assert(ids[row] == Some(version.id));
            assert(holds_bytes(known(id_ends), version.id));
            assert(key_bound::cut(version.id) == version.id);
            assert(page_ids::admits(iids, version.id));
            assert(keys[row] == version.key);
            assert(named[row] == (version.key is Some));
            if version.key is Some { assert(holds_bytes(known(key_ends), version.key->Some_0)); }
            assert(within(leaf.least_valid_from, None, valid_from@[row]));
            assert(within(None, leaf.most_valid_to, valid_to@[row]));
            assert(within(leaf.least_system_from, leaf.most_system_from, system_from@[row]));
            assert(leaf.encloses(valid_from@[row], valid_to@[row], system_from@[row]));
            assert(page.times.encloses(version.times));
            assert(over_by(latest, ends@[row] as int));
            if let Some(until) = page.until { assert(crate::page_choice::at_most(version.until, until)); }
        }
    }
    Some(opens)
}

/// PAGE-BOUNDS-2. A number between the two that a comparison asks for stands in no column whose recorded ends lie wholly to
/// one side of them. A column with a NaN has no such ends.
proof fn a_number_that_is_asked_for_is_not_beside_the_ends(ends: (u64, u64), value: u64, least: u64, most: u64)
    requires
        holds_number(Some(ends), value), !nan(value),
        key_of(least) <= key_of(value), key_of(value) <= key_of(most),
    ensures nan(ends.0) || nan(ends.1) || (key_of(least) <= key_of(ends.1) && key_of(ends.0) <= key_of(most)),
{
}

}
