// What a review that passes says of the keys in the expiry indexes.
//
// Left open: that the caller gives every entry of a reached row, that it asks each end which the erase took, that what an erase reached is what the ledger entries say, and that
// the read of the newest root shows every version that stands and no other.

use crate::named_rows::{Ended, combine_end, counted_row_stands, counter_needed, retains_name, NamedEnd, Reached, RootVersion, holds_erase, is_standing, may_stay, named_end};
use vstd::prelude::*;

verus! {

fn unknown_expiry_evidence_needs_the_exact_end(at: i64, left: Vec<i64>) {
    let entry = named_end(at, left, None);
    assert(may_stay(entry) <==> left@.contains(at));
}

fn any_whole_erase_needs_a_later_sighting(left: Ended, right: Ended, reflected: u64, version: u64, shown: bool) {
    let combined = combine_end(left, right);
    let reversed = combine_end(right, left);
    assert(combined == reversed);
    let live = counted_row_stands(combined, reflected, version, shown);
    let held = retains_name(Some(live));
    assert(!held <==> (shown && ((left is Whole || right is Whole) ==> reflected < version)));
}

fn an_excluded_counter_has_no_reached_row(reached: Option<usize>, sighting: Option<bool>) {
    let review = counter_needed(reached);
    let held = retains_name(sighting);
    assert(!(review && held) ==> (reached == Some(0usize) || sighting == Some(true)));
}

/// LAW: where the review passes, each entry that it asks belongs to a version that is left, by the end of that version.
pub(crate) fn a_passed_review_names_no_ended_row(entries: &[NamedEnd], at: usize)
    requires at < entries@.len(), entries@[at as int].asked,
{
    if holds_erase(entries).is_none() {
        assert(may_stay(entries@[at as int]));
        assert(entries@[at as int].left@.contains(entries@[at as int].at));
    }
}

/// LAW: an entry of a row that has no version left holds the erase.
pub(crate) fn a_named_row_without_a_version_holds(entries: &[NamedEnd], at: usize)
    requires at < entries@.len(), entries@[at as int].asked, entries@[at as int].left@.len() == 0,
{
    let held = holds_erase(entries);
    assert(!may_stay(entries@[at as int]));
    assert(held is Some);
}

/// LAW: a first version has an end, a second one replaces it from now on, and the second one is erased. The entry of the first
/// version's end holds nothing, though that version is not the newest and its valid time can be over. The entry of the
/// erased version's end holds the erase, though the row has a version left.
pub(crate) fn an_entry_goes_by_the_end_of_its_version(entries: &[NamedEnd], first: i64, erased: i64)
    requires
        first != erased, entries@.len() == 2, entries@[1].asked,
        entries@[0].at == first, entries@[0].left@ == seq![first],
        entries@[1].at == erased, entries@[1].left@ == seq![first],
{
    let held = holds_erase(entries);
    assert(entries@[0].left@[0] == first);
    assert(may_stay(entries@[0]));
    assert(!may_stay(entries@[1]));
    assert(held == Some(1usize));
}

/// LAW: a row that moves its end with each write does not put an erase off. Where the erase took none of the ends that the live
/// index names, none of them holds it, however far the index is ahead of the newest root.
pub(crate) fn a_busy_row_holds_no_erase(entries: &[NamedEnd])
    requires forall|i: int| 0 <= i < entries@.len() ==> !(#[trigger] entries@[i]).asked,
{
    let held = holds_erase(entries);
    assert(forall|i: int| 0 <= i < entries@.len() ==> may_stay(#[trigger] entries@[i]));
    assert(held is None);
}

/// LAW: a counted row that was written again after an erase of the whole row is a live row, and one from before it is not.
pub(crate) fn a_counted_row_is_live_from_its_erase_on(version: u64, erase: u64) {
    let live = is_standing(RootVersion { version, shown: true, reached: Reached::Through(erase) });
    assert(live == (version > erase));
}

}
