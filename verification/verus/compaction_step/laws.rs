use crate::account::{Accounted, Grants, Reason, Tally, Written, closed, count_of, granted, kept_of_first, settled};
use crate::coord::DatabaseId;
use crate::decision_step::{Key, KeyAdvance, advance, before};
use crate::fate_step::{all_closed, date_holds, end_of, CellsSeen};
use crate::floor_step::{CatalogFloor, trailing};
use crate::horizon_step::{cell_closed_by_horizon, horizon_of_whole};
use crate::mask_step::{Slot, grown, reads};
use crate::page_statement::{defined_by, keeps_newest, newest};
use crate::rebuild_account::{RebuildAccount, RebuildScope, RebuildTally, excused, left_out};
use crate::row_fate::{Fate, Found, added, excuses, judge, keeps};
use crate::same_time_step::{PartsSeen, some_part_stays};
use crate::publication_step::{Bounds, bounds, permits_drop, permits_reclaim};
use crate::time::EventOp;
use vstd::prelude::*;

verus! {

/// Missing evidence permits exactly an absent claim, including at the minimum representable bounds.
/// With evidence, every omitted retry and generation is strictly below the corresponding witnessed cut.
fn publication_omissions(
    required: Option<i64>, witnessed: Option<i64>, claim: Option<u64>, dead: Option<u64>,
    retry: i64, position: u64,
) {
    let unobserved = permits_reclaim(required, None);
    let unknown = permits_drop(claim, None);
    assert(unobserved == (required is None));
    assert(unknown == (claim is None));
    let receipts = permits_reclaim(required, witnessed);
    let generations = permits_drop(claim, dead);
    if let Some(floor) = required {
        assert(receipts && retry < floor ==> (witnessed matches Some(time) && retry < time));
    }
    if let Some(below) = claim {
        assert(generations && position < below ==> (dead matches Some(stop) && position < stop));
    }
}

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

/// A merge with a horizon leaves no live file unread. `taken` are the files it takes, which its planner chose among the
/// `live` ones of the table. So no other file holds half of a pair that it leaves out.
fn a_merge_with_a_horizon_reads_every_file(
    horizon: Option<i64>, inputs: usize, files: usize, Ghost(taken): Ghost<Set<nat>>, Ghost(live): Ghost<Set<nat>>,
)
    requires taken.subset_of(live), taken.len() == inputs, live.len() == files,
{
    let out = horizon_of_whole(horizon, inputs, files);
    proof {
        if out is Some {
            vstd::set_lib::lemma_subset_equality(taken, live);
            assert(forall|file: nat| #[trigger] live.contains(file) ==> taken.contains(file));
        }
    }
    assert(out is Some ==> live.subset_of(taken));
}

/// A publication that passes its bounds drops no cell a read may still find current: `kept` is at or below the time of every
/// read, hold and pin, and the merge closed its cells before the horizon (`RTDB.Read.MaintenanceStep`).
fn an_admitted_publication_drops_nothing_readable(horizon: i64, kept: i64, base: u64, restore: Option<u64>) {
    let out = bounds(Some(horizon), kept, true, base, restore);
    if let Bounds::Kept = out {
        let ghost last = horizon as int - 1;
        assert forall|lower: int, upper: int, system_to: int, valid: int, system: int|
            #[trigger] cell_closed_by_horizon(lower, upper, system_to, last) && lower <= valid < upper && kept <= system
            implies !#[trigger] within(valid, system, system_to) by {}
        assert(restore matches Some(at) ==> at <= base);
    }
}

/// A cell that covers `valid` is current at `system` until it closes.
pub open spec fn within(valid: int, system: int, system_to: int) -> bool { system < system_to }

/// A rewrite of the receipt register settles only when it dropped no receipt for an erase. What is left out is past a
/// recorded floor, hidden by a birth's cut, or replaced by a later receipt of the same key.
pub fn no_erase_drops_a_receipt<S>(account: Accounted<S>, source: S, tally: Tally, grants: Grants, held: Option<u64>) {
    let ghost counted = tally;
    let settled = account.settle(source, tally, grants.of_receipts(), held);
    assert(settled is Some ==> counted.masked == 0 && counted.marked == 0);
}

/// A rewrite of one file retires it only when every row it read was kept or left out for a granted reason, and its files
/// record the rows kept.
pub fn a_retired_file_is_accounted_for<S>(
    database: DatabaseId, source: S, tally: Tally, grants: Grants, held: Option<u64>, rows: u64, recorded: Option<u64>,
    claimed: Option<DatabaseId>,
) {
    let ghost (counted, reasons, named) = (tally, grants, source);
    let kept = match Accounted::none(database).settle(source, tally, grants, held) {
        Some(accounted) => match accounted.written(1, rows) {
            Some(written) => written.recorded(recorded, claimed),
            None => None,
        },
        None => None,
    };
    assert(kept matches Some(all) ==> settled(counted, reasons, held) && recorded == Some(counted.kept)
        && all.sources_of() == Seq::<S>::empty().push(named) && all.tallies_of() == Seq::<Tally>::empty().push(counted));
}

/// What the first `n` sources leave to the files: the `held` rows of each and those a split added, without those left out.
pub open spec fn net(tallies: Seq<Tally>, held: Seq<u64>, n: int) -> int
    decreases n,
{
    if n <= 0 {
        0
    } else {
        let tally = tallies[n - 1];
        net(tallies, held, n - 1) + held[n - 1] + tally.split - (tally.capped + tally.overwritten
            + tally.expired + tally.masked + tally.marked + tally.superseded + tally.dropped)
    }
}

pub proof fn the_net_is_what_was_kept(tallies: Seq<Tally>, grants: Seq<Grants>, held: Seq<u64>, n: int)
    requires
        0 <= n <= tallies.len(), grants.len() == tallies.len(), held.len() == tallies.len(),
        forall|i: int| 0 <= i < tallies.len() ==> settled(#[trigger] tallies[i], grants[i], Some(held[i])),
    ensures net(tallies, held, n) == kept_of_first(tallies, n),
    decreases n,
{
    if n > 0 {
        the_net_is_what_was_kept(tallies, grants, held, n - 1);
        assert(settled(tallies[n - 1], grants[n - 1], Some(held[n - 1])));
    }
}

/// The writer did not see the merge. It has the record, whose counts close, and the rows `held` that its own catalog
/// records of each input. Where they agree, the files record exactly the rows it held, those a split added, and none of
/// those left out. Which rows these are, and that a reason fits its row, no count says.
pub proof fn what_the_catalog_held_is_in_the_files(tallies: Seq<Tally>, grants: Seq<Grants>, held: Seq<u64>, recorded: int)
    requires
        closed(tallies, recorded), grants.len() == tallies.len(), held.len() == tallies.len(),
        forall|i: int| 0 <= i < tallies.len() ==> settled(#[trigger] tallies[i], grants[i], Some(held[i])),
    ensures recorded == net(tallies, held, tallies.len() as int),
{
    the_net_is_what_was_kept(tallies, grants, held, tallies.len() as int);
}

/// The log may end below a flush only when the file records every frozen row.
pub fn a_flushed_tail_is_whole<S>(
    database: DatabaseId, tail: S, frozen: u64, rows: u64, recorded: Option<u64>, claimed: Option<DatabaseId>,
) {
    let kept = match Written::of_flush(database, tail, frozen, rows) {
        Some(written) => written.recorded(recorded, claimed),
        None => None,
    };
    assert(kept is Some ==> recorded == Some(frozen));
}

/// A replacement or a loss successor keeps no second copy of a row that its rebuild missed. Where the account of a table's
/// two sources closes, the new file holds as many rows as they record, without those left out for a reason that a rebuild
/// of this scope may have. A page not read, a file not opened and a kept row not written each leave it open.
pub fn a_rebuilt_table_holds_what_its_sources_held(
    first: &RebuildTally, second: &RebuildTally, scope: &RebuildScope, held_first: u64, held_second: u64, rows: u64,
) {
    let whole = match RebuildAccount::over(2).settle(first, scope, held_first) {
        Some(one) => match one.settle(second, scope, held_second) {
            Some(both) => both.closes(rows),
            None => false,
        },
        None => false,
    };
    assert(whole ==> rows == held_first - left_out(*first) + held_second - left_out(*second)
        && excused(*first, *scope) && excused(*second, *scope));
}

/// A table with a source that was never settled is refused, whatever was kept of the others.
pub fn a_rebuild_forgets_no_source(tally: &RebuildTally, scope: &RebuildScope, held: u64, rows: u64) {
    if let Some(one) = RebuildAccount::over(2).settle(tally, scope, held) {
        let whole = one.closes(rows);
        assert(!whole);
    }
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

/// A row an archived run also holds is merged without a horizon, so no version of it is superseded.
fn a_row_held_outside_loses_no_version(cells: &[(i64, i64, i64)], marker: bool, placed: Option<i64>, days: i64) {
    let out = a_dated_output_bounds_its_rows(cells, None, marker, placed, days);
    assert(out is Some);
}

/// The cells of each version, against the versions before it in the merge: a cell covers each instant the version
/// defines, and where it is closed, it closed at the time of a newer version that defines the instant.
pub open spec fn cells_tell(
    versions: Seq<(i64, i64, bool, u64)>, times: Seq<i64>, cells: spec_fn(int) -> Seq<(i64, i64, i64)>,
) -> bool {
    forall|index: int, at: int| 0 <= index && index < versions.len() && !versions[index].2
        && #[trigger] defined_by(versions[index], at) ==> cell_tells(versions, times, cells(index), index, at)
}

// lean-link: compaction_step
pub open spec fn cell_tells(
    versions: Seq<(i64, i64, bool, u64)>, times: Seq<i64>, cells: Seq<(i64, i64, i64)>, index: int, at: int,
) -> bool {
    exists|c: int| 0 <= c && c < cells.len() && (#[trigger] cells[c]).0 <= at && at < cells[c].1
        && (cells[c].2 < i64::MAX ==> closed_by(versions, times, index, at, cells[c].2))
}

// lean-link: compaction_step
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

/// A newer erase is among the versions, whatever its position. A reader applies an erase at every cut
/// (`event_step::admit`), so it shows no version behind one.
// lean-link: compaction_step
pub open spec fn behind(versions: Seq<(i64, i64, bool, u64)>, index: int) -> bool {
    exists|newer: int| 0 <= newer && newer < index && (#[trigger] versions[newer]).2
}

/// [`cells_tell`] for the versions a merge still reads the cells of: those no erase it met covers.
// lean-link: compaction_step
pub open spec fn cells_tell_ahead(
    versions: Seq<(i64, i64, bool, u64)>, times: Seq<i64>, cells: spec_fn(int) -> Seq<(i64, i64, i64)>,
) -> bool {
    forall|index: int, at: int| 0 <= index && index < versions.len() && !versions[index].2 && !behind(versions, index)
        && #[trigger] defined_by(versions[index], at) ==> cell_tells(versions, times, cells(index), index, at)
}

/// The newest version of every instant is kept, unless an erase hides it from every reader. This is `keeps_newest` for an
/// erase after the cut as well, and `RTDB.Read.Removal.KeepsShown` in Lean.
pub open spec fn keeps_shown(
    versions: Seq<(i64, i64, bool, u64)>, cut: u64, kept: spec_fn(int) -> bool, from: int, to: int,
) -> bool {
    forall|index: int, at: int| from <= at && at < to && #[trigger] newest(versions, cut, index, at) && !behind(versions, index)
        ==> kept(index)
}

/// A merge leaves a version out behind an erase it read, or because nothing of it is current from the horizon on. No read
/// loses a version it would show, and the erase itself stays, so what it hides stays hidden when an older file joins later.
proof fn a_merge_loses_only_what_an_erase_hides(
    versions: Seq<(i64, i64, bool, u64)>, times: Seq<i64>, cells: spec_fn(int) -> Seq<(i64, i64, i64)>,
    kept: spec_fn(int) -> bool, last_prunable: Option<i64>, cut: u64, from: int, to: int,
)
    requires
        cells_tell_ahead(versions, times, cells),
        last_prunable is Some ==> forall|i: int| 0 <= i < versions.len() && #[trigger] times[i] <= last_prunable->0
            ==> versions[i].3 <= cut,
        forall|i: int| 0 <= i < versions.len() && !#[trigger] kept(i)
            ==> behind(versions, i) || (!versions[i].2 && all_closed(cells(i), last_prunable)),
    ensures
        keeps_shown(versions, cut, kept, from, to),
        forall|i: int| 0 <= i < versions.len() && (#[trigger] versions[i]).2 && !behind(versions, i) ==> kept(i),
{
    assert forall|index: int, at: int| from <= at && at < to && #[trigger] newest(versions, cut, index, at)
        && !behind(versions, index) implies kept(index) by {
        if !kept(index) {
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

/// A merge keeps every version written from the first readable time on, also one that a later write replaced at once, and
/// every version that no newer one replaced at some instant, whenever it was written. An erase alone takes one. So a history
/// read from the files has each version from the floor on, which is more than the newest of every instant.
///
/// `times` fall along the merge order. This is `RTDB.Read.MaintenanceStep.Step.KeepsFrom` for one key.
proof fn a_version_from_the_floor_on_stays(
    versions: Seq<(i64, i64, bool, u64)>, times: Seq<i64>, cells: spec_fn(int) -> Seq<(i64, i64, i64)>,
    kept: spec_fn(int) -> bool, last_prunable: Option<i64>, index: int, at: int,
)
    requires
        cells_tell_ahead(versions, times, cells),
        times.len() == versions.len(),
        forall|i: int, j: int| 0 <= i && i < j && j < times.len() ==> #[trigger] times[j] <= #[trigger] times[i],
        forall|i: int| 0 <= i < versions.len() && !#[trigger] kept(i)
            ==> behind(versions, i) || (!versions[i].2 && all_closed(cells(i), last_prunable)),
        0 <= index < versions.len(),
        defined_by(versions[index], at),
        !behind(versions, index),
        (last_prunable is Some ==> last_prunable->0 < times[index])
            || forall|newer: int| 0 <= newer < index ==> !defined_by(#[trigger] versions[newer], at),
    ensures kept(index),
{
    if !kept(index) {
        assert(cell_tells(versions, times, cells(index), index, at));
        let c = choose|c: int| 0 <= c && c < cells(index).len() && (#[trigger] cells(index)[c]).0 <= at && at < cells(index)[c].1
            && (cells(index)[c].2 < i64::MAX ==> closed_by(versions, times, index, at, cells(index)[c].2));
        let cell = cells(index)[c];
        assert(cell_closed_by_horizon(cell.0 as int, cell.1 as int, cell.2 as int, last_prunable->0 as int));
        assert(closed_by(versions, times, index, at, cell.2));
        let newer = choose|newer: int| 0 <= newer && newer < index && defined_by(#[trigger] versions[newer], at) && times[newer] == cell.2;
        assert(times[index] <= times[newer]);
        assert(last_prunable->0 < times[index]);
        assert(false);
    }
}

/// The parts [`crate::same_time_step::part_stays`] keeps cover the instant.
pub open spec fn part_left(cells: Seq<(i64, i64, i64)>, time: i64, at: int) -> bool {
    exists|c: int| 0 <= c && c < cells.len() && (#[trigger] cells[c]).0 <= at && at < cells[c].1 && time < cells[c].2
}

/// A row of a level-0 file loses an instant only to a newer row of its own time that every cut admits with it. `whole` is
/// [`crate::same_time_step::stays_whole`]: the rows that lose nothing. `cells` are a row's parts against the rows of its own
/// time, and the rows of one key come newest first.
proof fn a_same_time_row_goes_only_where_a_newer_one_decides(
    versions: Seq<(i64, i64, bool, u64)>, times: Seq<i64>, cells: spec_fn(int) -> Seq<(i64, i64, i64)>,
    whole: spec_fn(int) -> bool, cut: u64, index: int, at: int,
)
    requires
        cells_tell_ahead(versions, times, cells),
        times.len() == versions.len(),
        forall|i: int, j: int| 0 <= i && i < j && j < times.len() ==> #[trigger] times[j] <= #[trigger] times[i],
        !whole(index) ==> forall|newer: int| 0 <= newer < index && #[trigger] times[newer] == times[index]
            ==> versions[newer].3 <= cut,
        newest(versions, cut, index, at),
        !versions[index].2,
        !behind(versions, index),
        times[index] < i64::MAX,
    ensures whole(index) || part_left(cells(index), times[index], at),
{
    if !whole(index) {
        assert(defined_by(versions[index], at));
        assert(cell_tells(versions, times, cells(index), index, at));
        let c = choose|c: int| 0 <= c && c < cells(index).len() && (#[trigger] cells(index)[c]).0 <= at && at < cells(index)[c].1
            && (cells(index)[c].2 < i64::MAX ==> closed_by(versions, times, index, at, cells(index)[c].2));
        let end = cells(index)[c].2;
        if end <= times[index] {
            assert(closed_by(versions, times, index, at, end));
            let newer = choose|newer: int| 0 <= newer && newer < index && defined_by(#[trigger] versions[newer], at) && times[newer] == end;
            assert(times[index] <= times[newer]);
            assert(versions[newer].3 <= cut);
            assert(false);
        }
        assert(part_left(cells(index), times[index], at));
    }
}

/// A row of a level-0 file is left out for the rows of its own time only when an erase covers it, or when it may be split and
/// none of its parts stays: the law above then leaves no instant to it.
fn a_same_time_row_goes_only_without_a_part(
    cells: &[(i64, i64, i64)], system_from: i64, behind: bool, whole: bool, tally: Tally,
) -> (out: Fate)
    ensures
        out matches Fate::Left(why) ==> (why == Reason::Marked && behind)
            || (why == Reason::Overwritten && !behind && !whole && forall|at: int| !part_left(cells@, system_from, at)),
{
    let mut seen = PartsSeen::none(system_from);
    let mut count: usize = 0;
    proof { assert(cells@.subrange(0, 0) =~= Seq::empty()); }
    while count < cells.len()
        invariant count <= cells@.len(), seen.tells(cells@.subrange(0, count as int), system_from),
        decreases cells@.len() - count,
    {
        let cell = cells[count];
        let next = seen.with(cell.2);
        proof {
            let before = cells@.subrange(0, count as int);
            assert(next.tells(before.push((cell.0, cell.1, cell.2)), system_from));
            assert(before.push((cell.0, cell.1, cell.2)) =~= cells@.subrange(0, count + 1));
        }
        seen = next;
        count += 1;
    }
    proof { assert(cells@.subrange(0, count as int) =~= cells@); }
    let parts = seen.staying();
    let (_, out) = judge(tally, &Found::SameTime { behind, whole, parts });
    proof {
        if parts == 0 {
            assert(!some_part_stays(cells@, system_from));
            assert forall|at: int| !part_left(cells@, system_from, at) by {
                if part_left(cells@, system_from, at) {
                    let c = choose|c: int| 0 <= c && c < cells@.len() && (#[trigger] cells@[c]).0 <= at && at < cells@[c].1
                        && system_from < cells@[c].2;
                    assert(system_from < cells@[c].2);
                }
            }
        }
    }
    out
}

/// A merged row is left out only behind an erase, or when it is no erase and every cell of it is closed. `behind` is what
/// the walk of the entity says: it met an erase before this row.
pub(crate) fn a_merged_row_goes_only_where_no_read_finds_it(
    cells: &[(i64, i64, i64)], last_prunable: Option<i64>, behind: bool, erase: bool, same_time_erase: bool,
    placed: Option<i64>, tally: Tally,
) -> (out: Fate)
    ensures
        !(out is Stays),
        out is Left ==> behind || (!erase && all_closed(cells@, last_prunable)),
        out matches Fate::Kept(until) ==> forall|i: int| 0 <= i < cells@.len() ==> end_of(#[trigger] cells@[i]) <= until,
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
    let until = seen.current_until(erase || same_time_erase, placed);
    let found = Found::Merged { behind, erase, until };
    let (_, out) = judge(tally, &found);
    proof {
        if out is Stays {
            assert(excuses(Reason::Marked, found) || excuses(Reason::Superseded, found) || keeps(found));
        }
    }
    out
}

pub(crate) open spec fn kept_by(fates: spec_fn(int) -> Fate) -> spec_fn(int) -> bool { |i: int| fates(i) is Kept }

/// A rewrite keeps every row that a read of its outputs can show. `fates` are what [`judge`] gave the versions of one key in
/// the merge, and each left out has what the law above gives. An erase that no newer one covers is kept too.
/// `visit_cells::a_merge_keeps_what_a_read_can_show` has no premise on `cells` left.
///
/// The rows that went before the merge have their own facts. A cap, the cells of another file, a passed retry horizon and
/// the lineage's mask hide a row from every read, whatever else the files hold. For the rows of one time see
/// `a_same_time_row_goes_only_where_a_newer_one_decides`.
pub(crate) proof fn a_rewrite_keeps_every_row(
    versions: Seq<(i64, i64, bool, u64)>, times: Seq<i64>, cells: spec_fn(int) -> Seq<(i64, i64, i64)>,
    fates: spec_fn(int) -> Fate, last_prunable: Option<i64>, cut: u64, from: int, to: int,
)
    requires
        cells_tell_ahead(versions, times, cells),
        last_prunable is Some ==> forall|i: int| 0 <= i < versions.len() && #[trigger] times[i] <= last_prunable->0
            ==> versions[i].3 <= cut,
        forall|i: int| 0 <= i < versions.len() ==> !(#[trigger] fates(i) is Stays)
            && (fates(i) is Left ==> behind(versions, i) || (!versions[i].2 && all_closed(cells(i), last_prunable))),
    ensures
        keeps_shown(versions, cut, kept_by(fates), from, to),
        forall|i: int| 0 <= i < versions.len() && (#[trigger] versions[i]).2 && !behind(versions, i) ==> fates(i) is Kept,
{
    let kept = kept_by(fates);
    assert forall|i: int| 0 <= i < versions.len() && !#[trigger] kept(i)
        implies behind(versions, i) || (!versions[i].2 && all_closed(cells(i), last_prunable)) by {
        assert(!(fates(i) is Stays));
    }
    a_merge_loses_only_what_an_erase_hides(versions, times, cells, kept, last_prunable, cut, from, to);
    assert forall|i: int| 0 <= i < versions.len() && (#[trigger] versions[i]).2 && !behind(versions, i)
        implies fates(i) is Kept by { assert(kept(i)); }
}

/// How many of the first `n` answers left a row out for `why`.
pub(crate) open spec fn left_for(found: Seq<Found>, why: Reason, n: int) -> int
    decreases n,
{
    if n <= 0 { 0 } else { left_for(found, why, n - 1) + if excuses(why, found[n - 1]) { 1int } else { 0 } }
}

/// How many of the first `n` answers kept a row.
pub(crate) open spec fn kept_in(found: Seq<Found>, n: int) -> int
    decreases n,
{
    if n <= 0 { 0 } else { kept_in(found, n - 1) + if keeps(found[n - 1]) { 1int } else { 0 } }
}

/// How many rows the first `n` answers added.
pub(crate) open spec fn added_in(found: Seq<Found>, n: int) -> int
    decreases n,
{
    if n <= 0 { 0 } else { added_in(found, n - 1) + added(found[n - 1]) }
}

pub(crate) proof fn more_answers_add_no_fewer(found: Seq<Found>, few: int, many: int)
    requires 0 <= few <= many <= found.len(),
    ensures added_in(found, few) <= added_in(found, many),
    decreases many - few,
{
    if few < many { more_answers_add_no_fewer(found, few, many - 1); }
}

/// The numbers that a rewrite publishes by are those of the fates: each count is that of the rows left out for its reason,
/// and `kept` that of the rows kept. This is what `RTDB.Repr.Account.nothing_lost` takes of the merge.
fn the_counts_are_those_of_the_fates(found: &[Found], read: u64) -> (out: Tally)
    requires added_in(found@, found@.len() as int) <= u64::MAX,
    ensures
        out.read == read, out.split == added_in(found@, found@.len() as int), out.kept == kept_in(found@, found@.len() as int),
        forall|why: Reason| #[trigger] count_of(out, why) == left_for(found@, why, found@.len() as int),
{
    let mut tally = Tally {
        read, split: 0, kept: 0, capped: 0, overwritten: 0, expired: 0, masked: 0, marked: 0, superseded: 0,
        dropped: 0,
    };
    let mut count: usize = 0;
    while count < found.len()
        invariant
            count <= found@.len(), added_in(found@, found@.len() as int) <= u64::MAX, tally.read == read,
            tally.split == added_in(found@, count as int), tally.kept == kept_in(found@, count as int), tally.kept <= count,
            forall|why: Reason| #[trigger] count_of(tally, why) == left_for(found@, why, count as int)
                && count_of(tally, why) <= count,
        decreases found@.len() - count,
    {
        proof { more_answers_add_no_fewer(found@, count + 1, found@.len() as int); }
        let ghost before = tally;
        let (next, _) = judge(tally, &found[count]);
        proof {
            assert forall|why: Reason| #[trigger] count_of(next, why) == left_for(found@, why, count + 1)
                && count_of(next, why) <= count + 1 by {
                assert(count_of(before, why) == left_for(found@, why, count as int));
            }
        }
        tally = next;
        count += 1;
    }
    tally
}

/// A version stored under one mask reads, under any later one, as the version it replaced would. What an erase took is
/// gone for good: no later mask gives a payload back.
proof fn a_masked_version_never_comes_back(op: EventOp, slot: Option<Slot>, closed: bool, later: Option<Slot>, later_closed: bool)
    requires grown(slot, later), closed ==> later_closed,
    ensures
        reads(op, slot, closed) matches Some(stored) ==> reads(stored, later, later_closed) == reads(op, later, later_closed),
        reads(op, slot, closed) is None ==> reads(op, later, later_closed) is None,
        (slot is Some || closed) ==> !(reads(op, later, later_closed) matches Some(shown) && shown is Put),
{
}

/// The floors of one catalog in the order it took them. `kept` is the bound that a publication there was admitted under,
/// where one was, and it is never above the floor of its catalog.
pub open spec fn floors_follow(floors: Seq<i64>, kept: Seq<Option<i64>>) -> bool {
    &&& kept.len() == floors.len()
    &&& forall|i: int| 0 <= i && i + 1 < floors.len() ==> #[trigger] floors[i] <= floors[i + 1]
    &&& forall|i: int| 0 <= i < floors.len() && (#[trigger] kept[i]) is Some ==> kept[i]->0 <= floors[i]
}

/// No rewrite of the files a catalog holds dropped a version that was still readable at or above its floor. This is the
/// premise `floor` of `RTDB.Read.MaintenanceStep.an_admitted_run_keeps_every_version_from_the_floor`.
pub proof fn no_rewrite_dropped_from_the_floor_on(floors: Seq<i64>, kept: Seq<Option<i64>>, at: int, last: int, time: i64)
    requires floors_follow(floors, kept), 0 <= at <= last < floors.len(), kept[at] is Some, floors[last] <= time,
    ensures kept[at]->0 <= time,
    decreases last - at,
{
    if at < last {
        assert(floors[last - 1] <= floors[last - 1 + 1]);
        no_rewrite_dropped_from_the_floor_on(floors, kept, at, last - 1, time);
    }
}

/// One root and one raise after it, then the image of them: the floor is at least what it was, and the image opens with it.
fn the_floor_never_falls(floor: CatalogFloor, start: i64, pin: Option<i64>, raise: i64) {
    let mut floor = floor;
    let before = floor.at();
    floor.raise(trailing(start, pin));
    floor.raise(raise);
    floor.record();
    let opened = floor.at();
    let whole = floor.is_recorded();
    assert(whole);
    assert(opened >= before);
    assert(opened >= raise);
    assert(pin is Some && pin->Some_0 >= before && raise <= before ==> opened <= pin->Some_0);
}

}
