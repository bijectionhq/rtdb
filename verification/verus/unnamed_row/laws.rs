use crate::{searched_step::{self, Judged, Relative, is_judged}, unnamed_step::{self, missed, CarryingRow}};
use vstd::prelude::*;

verus! {

/// A surviving root in any source requires a search until disposal has settled.
fn a_live_root_keeps_the_relative_in_the_search(live: usize, pending: usize, birth: bool, listed: usize) {
    let roots = searched_step::roots_remain(live, pending, birth, listed);
    let gone = searched_step::relative_gone(false, Some(roots));
    let unknown = searched_step::relative_gone(false, None);
    assert(!unknown);
    assert(gone <==> (live == 0 && pending == 0 && !birth && listed == 0));
}

/// Only a complete search with no misses clears a relative that still reads the issuer's files.
fn a_shared_search_never_clears_an_unfinished_read(missed: usize, unfinished: bool) {
    let found = searched_step::shared_findings(missed, unfinished);
    let result = searched_step::by_shared_search(found);
    assert((result matches Ok(Relative::Searched)) == (!unfinished && missed == 0));
    assert(missed > 0 ==> (result matches Err(count) && count == missed));
}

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

/// UNNAMED-14: curing a live search debt with this pass alone requires a passed audit at a covering root.
fn only_a_passing_audit_clears_the_search(units: usize, position: u64, passed: bool, read: Option<u64>)
    requires units > 0,
{
    let credit = searched_step::search_credit(passed, read);
    let owed = searched_step::search_owed(units, false, position, credit, false);
    assert(!owed <==> (passed && (read matches Some(through) && position <= through)));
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

/// UNNAMED-9: while a root of the issuer is listed, an upload of it is open or its writers can claim one, something is left to
/// search, however its relatives stand.
fn an_issuer_that_is_not_over_keeps_the_search_owed(
    claims_closed: bool, open_upload: bool, roots: bool, issuer: u128, judged: &[Judged], again: &[u128],
)
    requires roots || open_upload || !claims_closed,
{
    let over = searched_step::issuer_is_over(true, claims_closed, open_upload, roots);
    let left = searched_step::nothing_left(over, issuer, judged, again);
    assert(!left);
}

/// UNNAMED-13: neither closing writers nor an empty listing discharges a retained root.
fn every_root_source_blocks_the_end(live: usize, pending: usize, birth: bool, listed: usize) {
    let roots = searched_step::roots_remain(live, pending, birth, listed);
    let over = searched_step::issuer_is_over(true, true, false, roots);
    assert(over <==> (live == 0 && pending == 0 && !birth && listed == 0));
}

/// UNNAMED-10: the search never ends over a file that somebody still reads and nobody searched. `reads` are the files of the
/// issuer that a database can open. One that is gone opens none, and one that counts as searched only searched files. `who` is
/// any database that the second reading of the scope names, one that was born during the search included.
fn no_file_that_somebody_reads_escapes_its_search(
    over: bool, issuer: u128, judged: &[Judged], again: &[u128], Ghost(reads): Ghost<spec_fn(u128) -> Set<int>>,
    Ghost(searched): Ghost<Set<int>>, Ghost(who): Ghost<int>, Ghost(file): Ghost<int>,
)
    requires
        forall|i: int| 0 <= i < judged@.len() ==> match (#[trigger] judged@[i]).relative {
            Relative::Gone => reads(judged@[i].database) == Set::<int>::empty(),
            Relative::Searched => reads(judged@[i].database).subset_of(searched),
            Relative::Unsearched => true,
        },
        0 <= who < again@.len(), again@[who] != issuer, reads(again@[who]).contains(file), !searched.contains(file),
{
    let left = searched_step::nothing_left(over, issuer, judged, again);
    proof {
        if left {
            assert(is_judged(judged@, again@[who]));
            let i = choose|i: int| 0 <= i < judged@.len() && (#[trigger] judged@[i]).database == again@[who];
            assert(!(judged@[i].relative is Unsearched));
        }
    }
    assert(!left);
}

/// UNNAMED-11: a fork whose own search is missing, or whose entry leaves out a unit of the erase, keeps the search owed.
fn a_fork_without_its_own_search_keeps_the_search_owed(issuer: u128, fork: u128, closes: bool, owed: bool, again: &[u128])
    requires !closes || owed,
{
    let judged = [Judged { database: fork, relative: searched_step::by_own_entry(closes, owed) }];
    let left = searched_step::nothing_left(true, issuer, &judged, again);
    proof { assert(judged@[0].relative is Unsearched); }
    assert(!left);
}

/// UNNAMED-12: a fork that only the second reading of the scope names keeps the search owed, however the others stand.
fn a_fork_that_was_born_during_the_search_keeps_it_owed(issuer: u128, judged: &[Judged], again: &[u128], Ghost(who): Ghost<int>)
    requires 0 <= who < again@.len(), again@[who] != issuer, !is_judged(judged@, again@[who]),
{
    let left = searched_step::nothing_left(true, issuer, judged, again);
    assert(!left);
}

}
