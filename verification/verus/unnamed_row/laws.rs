use crate::{searched_step::{self, Relative}, unnamed_step::{self, missed, CarryingRow}};
use vstd::prelude::*;

verus! {

/// UNNAMED-1: a row that stands in the issuer's history, carries a closed unit and has no name in the ledger is found, wherever
/// it lies.
fn a_row_that_the_index_missed_is_found(rows: &[CarryingRow], Ghost(at): Ghost<int>)
    requires 0 <= at < rows@.len(), rows@[at].version <= rows@[at].shared_through, !rows@[at].named,
{
    proof { assert(missed(rows@[at])); }
    let found = unnamed_step::any_missed(rows);
    assert(found);
}

/// UNNAMED-2: rows that the ledger names, and rows that another line wrote after the fork, hold up no erase.
fn a_named_or_foreign_row_is_no_miss(rows: &[CarryingRow])
    requires forall|i: int| 0 <= i < rows@.len() ==>
        (#[trigger] rows@[i]).named || rows@[i].version > rows@[i].shared_through,
{
    let found = unnamed_step::any_missed(rows);
    assert(!found);
}

/// UNNAMED-3: every file that the index serves and that may hold a row of a closed unit is read, unless it is searched by unit
/// already.
fn every_file_that_may_carry_the_unit_is_read(attached: bool) {
    let read = unnamed_step::is_read(true, attached, true);
    assert(read || attached);
}

/// UNNAMED-4: every root that shows the erase is asked, the first one too.
fn the_first_root_past_the_erase_is_asked(covers: u64, erased_at: u64)
    requires covers >= erased_at,
{
    let asked = searched_step::is_asked(covers, erased_at);
    assert(asked);
}

/// UNNAMED-5: of an erase whose rows several entries name, the first answers for none, and the last, which closes the same
/// units, for all.
fn the_last_entry_answers_for_the_rows(units: usize)
    requires units > 0,
{
    let (first, last) = (searched_step::answers_for_rows(units, true), searched_step::answers_for_rows(units, false));
    assert(!first && last);
}

/// UNNAMED-6: an erase that answers for its rows, and whose issuer still stands, owes nothing only where an audit that passed
/// read a root at or past it. The receipt, its review and the due item ask this.
fn no_receipt_without_a_search_past_the_erase(units: usize, erased_at: u64, searched: Option<u64>)
    requires units > 0,
{
    let owed = searched_step::search_owed(units, false, erased_at, searched, false);
    assert(!owed ==> searched is Some && searched->0 >= erased_at);
}

/// UNNAMED-7: the usual first pass, which finds only roots from before the erase, leaves the search owed.
fn a_pass_over_older_roots_leaves_the_search_owed(units: usize, first: u64, second: u64, erased_at: u64)
    requires units > 0, first < erased_at, second < erased_at,
{
    let read = searched_step::read_through(None, first, erased_at);
    let read = searched_step::read_through(read, second, erased_at);
    let owed = searched_step::search_owed(units, false, erased_at, read, false);
    assert(owed);
}

/// UNNAMED-8: one root at or past the erase ends it, whatever older or newer roots the same audit read around it.
fn one_root_past_the_erase_ends_the_search(units: usize, before: Option<u64>, past: u64, after: u64, erased_at: u64)
    requires past >= erased_at, before matches Some(newest) ==> newest >= erased_at,
{
    let read = searched_step::read_through(before, past, erased_at);
    let read = searched_step::read_through(read, after, erased_at);
    let owed = searched_step::search_owed(units, false, erased_at, read, false);
    assert(!owed);
}

/// UNNAMED-9: while a root of the issuer is listed or an upload of it is open, something is left to search, however its
/// relatives stand.
fn a_listed_root_or_an_open_upload_keeps_the_search_owed(roots: usize, open_upload: bool, relatives: &[Relative])
    requires roots > 0 || open_upload,
{
    let left = searched_step::nothing_left(true, roots, open_upload, relatives);
    assert(!left);
}

/// UNNAMED-10: the search never ends over a file that somebody still reads and nobody searched. `reads[i]` are the files of
/// the issuer that relative `i` can open. One that is gone opens none, and one that counts as searched only searched files.
fn no_file_that_somebody_reads_escapes_its_search(
    roots: usize, open_upload: bool, relatives: &[Relative], Ghost(reads): Ghost<Seq<Set<int>>>, Ghost(searched): Ghost<Set<int>>,
    Ghost(who): Ghost<int>, Ghost(file): Ghost<int>,
)
    requires
        reads.len() == relatives@.len(),
        forall|i: int| 0 <= i < relatives@.len() ==> match #[trigger] relatives@[i] {
            Relative::Gone => reads[i] == Set::<int>::empty(),
            Relative::Searched => reads[i].subset_of(searched),
            Relative::Unsearched => true,
        },
        0 <= who < reads.len(), reads[who].contains(file), !searched.contains(file),
{
    let left = searched_step::nothing_left(true, roots, open_upload, relatives);
    proof { assert(relatives@[who] is Unsearched); }
    assert(!left);
}

/// UNNAMED-11: a fork whose own search is missing, or whose entry leaves out a unit of the erase, keeps the search owed.
fn a_fork_without_its_own_search_keeps_the_search_owed(closes: bool, owed: bool)
    requires !closes || owed,
{
    let relatives = [searched_step::by_own_entry(closes, owed)];
    let left = searched_step::nothing_left(true, 0, false, &relatives);
    proof { assert(relatives@[0] is Unsearched); }
    assert(!left);
}

}
