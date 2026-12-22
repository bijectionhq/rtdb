use crate::account::{Accounted, Grants, Tally, granted};
use crate::decision_step::{Key, KeyAdvance, advance, before};
use crate::fate_step::{all_closed, date_holds, end_of, CellsSeen};
use crate::horizon_step::cell_closed_by_horizon;
use crate::page_statement::{defined_by, keeps_newest, newest};
use vstd::prelude::*;

verus! {

pub proof fn strict_key_is_total(left: Key, right: Key)
    ensures
        !before(left, left),
        left != right <==> (before(left, right) || before(right, left)),
        before(left, right) ==> !before(right, left),
{
}

pub proof fn ordered_keys_are_transitive(first: Key, second: Key, third: Key)
    requires before(first, second), before(second, third),
    ensures before(first, third),
{
}

pub fn duplicate_leaves_the_prior_key_unchanged(key: Key) {
    let outcome = advance(Some(key), key);
    assert(outcome == KeyAdvance::DuplicateKey(key));
}

/// A merge drops a version only when each of its cells is closed. `horizon` is the last time before the first readable
/// one, so no read at a valid and a system time finds a closed cell current.
pub proof fn a_closed_cell_is_never_read(lower: int, upper: int, system_to: int, horizon: int, valid: int, system: int)
    requires cell_closed_by_horizon(lower, upper, system_to, horizon), horizon < system,
    ensures !(lower <= valid < upper && system < system_to),
{
}

/// A rewrite of the receipt register settles only when it dropped no receipt for an erase. What is left out is past a
/// recorded floor, hidden by a birth's cut, read from another file, or replaced by a later receipt of the same key.
pub fn no_erase_drops_a_receipt(account: Accounted, tally: Tally, grants: Grants, held: Option<u64>) {
    let ghost counted = tally;
    let settled = account.settle(tally, grants.of_receipts(), held);
    assert(settled is Some ==> counted.masked == 0 && counted.marked == 0);
}

/// One version of a merge, as `MergeStep::visit` folds its cells and `historical_partition` dates it: left out only when
/// every cell is closed, and otherwise current until a time that passes every cell and that a date it is given passes too.
fn a_dated_output_bounds_its_rows(
    cells: &[(i64, i64, i64)], last_prunable: Option<i64>, marker: bool, placed: Option<i64>, days: i64,
) -> (out: Option<bool>)
    ensures match out {
        None => !marker && all_closed(cells@, last_prunable),
        Some(dated) => dated ==> forall|i: int| 0 <= i < cells@.len() ==> end_of(#[trigger] cells@[i]) <= days * 86_400_000_000,
    },
{
    let mut seen = CellsSeen::none(last_prunable);
    let mut count: usize = 0;
    proof { assert(cells@.subrange(0, 0) =~= Seq::empty()); }
    while count < cells.len()
        invariant count <= cells@.len(), seen.tells(cells@.subrange(0, count as int), last_prunable),
        decreases cells@.len() - count,
    {
        let cell = cells[count];
        seen = seen.with(cell.0, cell.1, cell.2);
        proof {
            assert(cells@.subrange(0, count as int).push((cell.0, cell.1, cell.2)) =~= cells@.subrange(0, count + 1));
        }
        count += 1;
    }
    proof { assert(cells@.subrange(0, count as int) =~= cells@); }
    match seen.current_until(marker, placed) {
        None => None,
        Some(end) => Some(date_holds(days, end)),
    }
}

/// The cells of each version, against the versions before it in the merge: a cell covers each instant the version
/// defines, and where it is closed, it closed at the time of a newer version that defines the instant.
pub open spec fn cells_tell(
    versions: Seq<(i64, i64, bool, u64)>, times: Seq<i64>, cells: spec_fn(int) -> Seq<(i64, i64, i64)>,
) -> bool {
    forall|index: int, at: int| 0 <= index && index < versions.len() && !versions[index].2
        && #[trigger] defined_by(versions[index], at) ==> cell_tells(versions, times, cells(index), index, at)
}

pub open spec fn cell_tells(
    versions: Seq<(i64, i64, bool, u64)>, times: Seq<i64>, cells: Seq<(i64, i64, i64)>, index: int, at: int,
) -> bool {
    exists|c: int| 0 <= c && c < cells.len() && (#[trigger] cells[c]).0 <= at && at < cells[c].1
        && (cells[c].2 < i64::MAX ==> closed_by(versions, times, index, at, cells[c].2))
}

pub open spec fn closed_by(versions: Seq<(i64, i64, bool, u64)>, times: Seq<i64>, index: int, at: int, closed: i64) -> bool {
    exists|newer: int| 0 <= newer && newer < index && defined_by(#[trigger] versions[newer], at) && times[newer] == closed
}

/// A newer erase that the cut admits covers the version.
pub open spec fn erased(versions: Seq<(i64, i64, bool, u64)>, cut: u64, index: int) -> bool {
    exists|newer: int| 0 <= newer && newer < index && (#[trigger] versions[newer]).2 && versions[newer].3 <= cut
}

/// The versions a merge keeps are the newest of every instant, at every cut a read may still ask for: one that admits
/// each version from before the first readable time. `versions` are the key's versions among the merge's inputs, newest
/// first, and `times` their system times.
proof fn a_merge_keeps_the_newest(
    versions: Seq<(i64, i64, bool, u64)>, times: Seq<i64>, cells: spec_fn(int) -> Seq<(i64, i64, i64)>,
    kept: spec_fn(int) -> bool, last_prunable: Option<i64>, cut: u64, from: int, to: int,
)
    requires
        cells_tell(versions, times, cells),
        last_prunable is Some ==> forall|i: int| 0 <= i < versions.len() && #[trigger] times[i] <= last_prunable->0
            ==> versions[i].3 <= cut,
        forall|i: int| 0 <= i < versions.len() && !#[trigger] kept(i)
            ==> erased(versions, cut, i) || (!versions[i].2 && all_closed(cells(i), last_prunable)),
    ensures keeps_newest(versions, cut, kept, from, to),
{
    assert forall|index: int, at: int| from <= at && at < to && #[trigger] newest(versions, cut, index, at)
        implies kept(index) by {
        if !kept(index) {
            if erased(versions, cut, index) {
                let newer = choose|newer: int| 0 <= newer && newer < index && (#[trigger] versions[newer]).2 && versions[newer].3 <= cut;
                assert(defined_by(versions[newer], at));
            } else {
                assert(defined_by(versions[index], at));
                assert(cell_tells(versions, times, cells(index), index, at));
                let c = choose|c: int| 0 <= c && c < cells(index).len() && (#[trigger] cells(index)[c]).0 <= at && at < cells(index)[c].1
                    && (cells(index)[c].2 < i64::MAX ==> closed_by(versions, times, index, at, cells(index)[c].2));
                let cell = cells(index)[c];
                assert(cell_closed_by_horizon(cell.0 as int, cell.1 as int, cell.2 as int, last_prunable->0 as int));
                assert(closed_by(versions, times, index, at, cell.2));
                let newer = choose|newer: int| 0 <= newer && newer < index && defined_by(#[trigger] versions[newer], at) && times[newer] == cell.2;
                assert(times[newer] <= last_prunable->0);
                assert(versions[newer].3 <= cut);
            }
        }
    }
}

}
