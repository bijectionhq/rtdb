// A page of a pool's deadlines that leaves out one which stands says so, and no database ends the page of the others.
use crate::listing_step::{AfterRefusal, EntryLeft, EntrySeen, KeyNames, after_refusal, entry_left, key_names, page_ends};
use vstd::prelude::*;

verus! {

/// An entry that could still be a fired deadline here keeps its place in the index, and the page names its database.
fn a_deadline_that_may_stand_is_kept_and_named(seen: EntrySeen)
    requires seen is Incoming || seen is NoHead || (seen is Elsewhere && !seen->routed_away),
{
    let left = entry_left(seen);
    assert(left is Unjudged);
}

/// A database that is damaged, or whose head keeps moving, never ends the page of the others.
fn one_database_ends_no_page(damaged: bool, moved: bool, tries: u32)
    requires damaged || moved,
{
    let after = after_refusal(damaged, moved, tries);
    assert(after is Names || (after is ReadAgain && after->left < tries));
}

/// The last reading of a database ends in a name or in its refusal, so a page reads no database without end.
fn the_last_reading_decides(damaged: bool, moved: bool) {
    let after = after_refusal(damaged, moved, 0);
    assert(!(after is ReadAgain));
    assert(moved ==> after is Names);
}

/// A key that this build cannot read is passed in silence only where it says that it is of another kind.
fn a_key_that_may_be_a_deadline_is_counted(reads: bool)
    requires !reads,
{
    let unkind = key_names(reads, false);
    let other = key_names(reads, true);
    assert(unkind is Nothing && other is OtherKind);
}

/// A page that goes on has room for a deadline and an entry to examine.
fn a_page_goes_on_only_with_room(listed: usize, limit: usize, examined: usize, scan: usize) {
    let ends = page_ends(listed, limit, examined, scan);
    assert(!ends ==> listed + 1 <= limit && examined + 1 <= scan);
}

}
