// From live rows to a published root, over the two production decisions: `decide` in
// `fold-persisted/src/live/coverage.rs` and `Stored::outlasting` in `durable_roots/publication/stored.rs`.
//
// The statements are those of Bijection's `RootAdmission`: `rootable_iff`, `flush` (with `flush_empty`), `group_safe`,
// `lands`, `Landed.tip` and `cold`, and the `window` of `CheckpointLife`. They hold for any number of tables. A table is
// the set of positions it holds live, the set its files hold and the position its catalog counts as flushed.
//
// Contracts at the boundary, stated and not proved here:
// - `applied_at`: `written.rs` gives it from the rows that staging a record writes.
// - `views`: `HeadState::coverage` and `flush_cut` pass each table's oldest live position and flushed position. For the
//   live index this follows from its segments (`segments_view`), where `lists` says what `LiveIndex::oldest_rows` answers.
// - `views` over `lost`: `Rewritten::oldest_missing` passes every live row of a table to `oldest_lost`, with whether the
//   rebuilt file holds its version or an erase hides it. `the_oldest_lost_row_is_told` states what the walk then answers.
// - `filed`: a published file holds the rows its table had live through the cut and no other, and moves its flushed position
//   there.
// - `moved`: the rows leave with that record. For a table of the live index it follows from `table_leaving` and
//   `TableLeaving::stays` (`a_published_table_moves`): `LiveIndex::leave_table` takes the table out of each segment that
//   `stays` does not keep, and a segment holds rows within its span only (`within`).
// - `left`: for what is still live of a table it follows from `Leaving::stays` (`segments_leave`): `LiveIndex::leave` keeps
//   the segments that `stays` names. For the batch times it is the
//   split of an ordered map at `Leaving::timed`.
// - `let_go`: a rewrite, an erase or a restore takes a row out of the files only for a reason (`compact/account.rs`).
// - `put`: a name enters an `InStore` after its put was confirmed, or after the provider answered for the object.
// - `applied`: a `CatalogPublish` leaves the catalog the names it had, less those it takes out, and the record's own.
// - `lapsed`: a collector ends a claim only as `rtdb_value::lapse::lapsed` says, on a keeper's floor.
use crate::coverage::{Cover, Coverage, Covered, Extent, Leaving, Span, above, aside, clear, decide, is_lost, met, natural, oldest_lost, rebuilt, selects, table_leaving, timed_spec, told_lost, unfiled};
use crate::page_statement::stores_every;
use crate::coord::{DatabaseId, WriterEpoch};
use crate::stored::{Name, PublishableNow, Stored, all_stored, names_agree, outlasts};
use vstd::prelude::*;

verus! {

/// Link the header position and both kinds of evidence to the live row loss walk.
fn a_rebuilt_row_is_lost_exactly_on_a_double_miss(
    position: Option<i64>, cut: u64, written: bool, erased: bool,
) {
    let (at, owed) = crate::coverage::rebuild_row(position, cut);
    let file = if owed { Some(written) } else { None };
    let row = crate::rewritten_step::counted_at(at, file, erased);
    let gap = crate::coverage::lacking(None, row.0, cut, row.1);
    assert(gap == if owed && !written && !erased { Some(at) } else { None });
    assert(position is None ==> at == 0 && owed);
}

pub ghost struct Table {
    pub live: ISet<nat>,
    pub held: ISet<nat>,
    pub flushed: Option<u64>,
}

pub ghost struct Head {
    pub times: Table,
    pub tables: Seq<Table>,
}

/// Everything ever written: the batch times, and the rows of each table.
pub ghost struct Wrote {
    pub times: ISet<nat>,
    pub tables: Seq<ISet<nat>>,
}

pub open spec fn low(t: Table, cut: u64) -> bool {
    exists|p: nat| #[trigger] t.live.contains(p) && p <= cut
}

pub open spec fn view_of(e: Extent, t: Table, cut: u64) -> bool {
    &&& e.flushed == t.flushed
    &&& forall|p: nat| #[trigger] t.live.contains(p) ==> e.oldest is Some && e.oldest->0 <= p
    &&& e.oldest is Some && e.oldest->0 <= cut ==> low(t, cut)
}

pub open spec fn views(times: Extent, tables: Seq<Extent>, h: Head, cut: u64) -> bool {
    &&& view_of(times, h.times, cut)
    &&& tables.len() == h.tables.len()
    &&& forall|i: int| 0 <= i < tables.len() ==> view_of(#[trigger] tables[i], h.tables[i], cut)
}

/// Every row is live or in a file, and what the table counts as flushed is in a file.
pub open spec fn kept(t: Table, wrote: ISet<nat>) -> bool {
    &&& forall|p: nat| #[trigger] wrote.contains(p) ==> t.live.contains(p) || t.held.contains(p)
    &&& forall|p: nat| #[trigger] wrote.contains(p) && t.flushed is Some && p <= t.flushed->0 ==> t.held.contains(p)
}

pub open spec fn safe(h: Head, w: Wrote) -> bool {
    &&& kept(h.times, w.times)
    &&& h.tables.len() == w.tables.len()
    &&& forall|i: int| 0 <= i < h.tables.len() ==> kept(#[trigger] h.tables[i], w.tables[i])
}

/// No row of any table, and no batch time, is live at or below the cut.
pub open spec fn rootable(h: Head, cut: u64) -> bool {
    &&& !low(h.times, cut)
    &&& forall|i: int| 0 <= i < h.tables.len() ==> !low(#[trigger] h.tables[i], cut)
}

/// The files of a table after one applied `Publish` of the cut's group.
pub open spec fn filed(t: Table, next: Table, cut: u64) -> bool {
    &&& next.flushed == Some(cut)
    &&& t.flushed is None || t.flushed->0 < cut
    &&& forall|p: nat| #[trigger] next.held.contains(p) == (t.held.contains(p) || (t.live.contains(p) && p <= cut))
}

/// The `Publish` of the batch times. They stay live until the whole group landed.
pub open spec fn landed(t: Table, next: Table, cut: u64) -> bool {
    next.live == t.live && filed(t, next, cut)
}

/// The `Publish` of a table. Its rows through the cut leave the live index in the same step. A node whose files reached the
/// cut before, as one that opened from a root, gains no file by it.
pub open spec fn moved(t: Table, next: Table, cut: u64) -> bool {
    &&& forall|p: nat| #[trigger] next.live.contains(p) == (t.live.contains(p) && cut < p)
    &&& filed(t, next, cut) || (t.flushed is Some && cut <= t.flushed->0 && next.flushed == t.flushed && next.held == t.held)
}

/// The live index without the positions through `through`.
pub open spec fn left(t: Table, next: Table, through: nat) -> bool {
    &&& next.held == t.held
    &&& next.flushed == t.flushed
    &&& forall|p: nat| #[trigger] next.live.contains(p) == (t.live.contains(p) && through < p)
}

/// The head after the absorption that `leaving` admits.
pub open spec fn absorbed(h: Head, next: Head, leaving: Option<u64>, cut: u64) -> bool {
    match leaving {
        None => next == h,
        Some(through) => {
            &&& left(h.times, next.times, through as nat)
            &&& next.tables.len() == h.tables.len()
            &&& forall|i: int| 0 <= i < h.tables.len() ==> left(h.tables[i], #[trigger] next.tables[i], cut as nat)
        },
    }
}

pub proof fn seen(e: Extent, t: Table, cut: u64)
    requires view_of(e, t, cut),
    ensures e.live(cut) == low(t, cut),
{
    if low(t, cut) {
        let p = choose|p: nat| #[trigger] t.live.contains(p) && p <= cut;
        assert(t.live.contains(p));
    }
}

/// `clear` is the live-row half of `rootable`.
proof fn cleared(times: Extent, tables: Seq<Extent>, h: Head, cut: u64)
    requires views(times, tables, h, cut),
    ensures
        times.live(cut) == low(h.times, cut),
        clear(tables, tables.len() as int, cut) ==
            (forall|i: int| 0 <= i < h.tables.len() ==> !low(#[trigger] h.tables[i], cut)),
{
    seen(times, h.times, cut);
    assert forall|i: int| 0 <= i < tables.len() implies (#[trigger] tables[i]).live(cut) == low(h.tables[i], cut) by {
        seen(tables[i], h.tables[i], cut);
    }
    if clear(tables, tables.len() as int, cut) {
        assert forall|i: int| 0 <= i < h.tables.len() implies !low(#[trigger] h.tables[i], cut) by {
            assert(!tables[i].live(cut));
        }
    }
    if (forall|i: int| 0 <= i < h.tables.len() ==> !low(#[trigger] h.tables[i], cut)) {
        assert forall|i: int| 0 <= i < tables.len() implies !(#[trigger] tables[i]).live(cut) by {
            assert(!low(h.tables[i], cut));
        }
    }
}

/// `RootAdmission.rootable_iff`: the root is complete exactly when no live row of any table lies at or below its cut.
pub fn rootable_iff(database: DatabaseId, times: Extent, tables: &[Extent], cut: u64, Ghost(h): Ghost<Head>) -> (out: Coverage)
    requires views(times, tables@, h, cut),
    ensures
        (out.root is Complete) == rootable(h, cut),
        out.root matches Cover::Complete(covered) ==> covered.owner() == database && covered.cut() == cut,
{
    let out = decide(database, times, tables, cut);
    proof { cleared(times, tables@, h, cut); }
    out
}

/// A root rebuilt from a whole state. `lost` is the head with only the live rows and batch times that no rebuilt file
/// holds: the root is admitted exactly when none of them lies at or below its cut.
pub fn rebuilt_iff(database: DatabaseId, times: Extent, tables: &[Extent], cut: u64, Ghost(lost): Ghost<Head>) -> (out: Option<Covered>)
    requires
        views(times, tables@, lost, cut),
        times.flushed is None,
        forall|i: int| 0 <= i < tables@.len() ==> (#[trigger] tables@[i]).flushed is None,
    ensures
        (out is Some) == rootable(lost, cut),
        out matches Some(covered) ==> covered.owner() == database && covered.cut() == cut,
{
    let out = rebuilt(database, times, tables, cut);
    proof {
        cleared(times, tables@, lost, cut);
        assert(times.due(cut) == times.live(cut));
        if out is Some {
            assert forall|i: int| 0 <= i < tables@.len() implies !(#[trigger] tables@[i]).live(cut) by {
                assert(!tables@[i].due(cut));
                assert(tables@[i].flushed is None);
            }
            assert(clear(tables@, tables@.len() as int, cut));
        }
        if rootable(lost, cut) {
            assert(clear(tables@, tables@.len() as int, cut));
            assert forall|i: int| 0 <= i < tables@.len() implies !(#[trigger] tables@[i]).due(cut) by {
                assert(!tables@[i].live(cut));
            }
        }
    }
    out
}

/// The walk of `Rewritten::oldest_missing`: `rows` are the live rows of a table in any order, each with whether it was
/// found. The answer is the oldest one lost, and there is none exactly when the file holds every row the root owes.
pub fn the_oldest_lost_row_is_told(rows: &[(u64, bool)], cut: u64) -> (out: Option<u64>)
    ensures
        out is Some ==> exists|k: int| 0 <= k < rows@.len() && is_lost(#[trigger] rows@[k], cut) && rows@[k].0 == out->0,
        forall|k: int| 0 <= k < rows@.len() && is_lost(#[trigger] rows@[k], cut) ==> out is Some && out->0 <= rows@[k].0,
{
    let row = |index: usize| -> (said: Result<(u64, bool), ()>)
        requires index < rows@.len(),
        ensures said == Ok::<(u64, bool), ()>(rows@[index as int]),
    { Ok(rows[index]) };
    let ghost told = row;
    let out = match oldest_lost(rows.len(), None, cut, row) {
        Ok(out) => out,
        Err(_) => { assert(false); None }
    };
    proof {
        if out is Some {
            let index = choose|index: usize| index < rows@.len() && #[trigger] told_lost(told, index, cut, out->0);
            assert(rows@[index as int] == (out->0, false));
        }
        assert forall|k: int| 0 <= k < rows@.len() && is_lost(#[trigger] rows@[k], cut)
            implies out is Some && out->0 <= rows@[k].0 by {
            assert(met(told, k as usize, cut, out));
        }
    }
    out
}

/// The names of a catalog and its cold archives after one file record, the manifest it installs included: the names it had less those the record takes out, and the record's own.
pub open spec fn applied(before: Set<Name>, removed: Set<Name>, named: Seq<Name>, next: Set<Name>) -> bool {
    forall|n: Name| #[trigger] next.contains(n) == ((before.contains(n) && !removed.contains(n)) || named.contains(n))
}

/// A root claims the names of its catalog, and each is stored. `stored` is the store's objects when the record is
/// appended. The catalog's own names are in it (they are kept while a root or the log tail names them), and so is every
/// object put for the record. `FileRecords::of` admits the record, with the manifest it installs, only then, so the next catalog names nothing else.
pub fn names_stored(
    named: &[Name], put: &[Name],
    Ghost(before): Ghost<Set<Name>>, Ghost(removed): Ghost<Set<Name>>, Ghost(next): Ghost<Set<Name>>, Ghost(stored): Ghost<Set<Name>>,
) -> (out: bool)
    requires
        forall|n: Name| #[trigger] before.contains(n) ==> stored.contains(n),
        forall|n: Name| #[trigger] put@.contains(n) ==> stored.contains(n),
        applied(before, removed, named@, next),
    ensures
        out ==> forall|n: Name| #[trigger] next.contains(n) ==> stored.contains(n),
        !out ==> exists|i: int| 0 <= i < named@.len() && !put@.contains(#[trigger] named@[i]),
{
    let out = all_stored(named, put);
    proof {
        if out {
            assert forall|n: Name| #[trigger] next.contains(n) implies stored.contains(n) by {
                if named@.contains(n) {
                    let i = choose|i: int| 0 <= i < named@.len() && named@[i] == n;
                    assert(put@.contains(named@[i]));
                } else {
                    assert(before.contains(n));
                }
            }
        }
    }
    out
}

/// A rebuilt root's catalog starts empty. It is admitted exactly when it names each object put for it and no other, so
/// every name is stored and no object was put in vain.
pub fn rebuilt_names(named: &[Name], put: &[Name], Ghost(stored): Ghost<Set<Name>>) -> (out: bool)
    requires forall|n: Name| #[trigger] put@.contains(n) ==> stored.contains(n),
    ensures
        out == (forall|n: Name| #[trigger] named@.contains(n) == put@.contains(n)),
        out ==> forall|n: Name| #[trigger] named@.contains(n) ==> stored.contains(n),
{
    names_agree(named, put)
}

/// `RootAdmission.flush`: the group is the batch times, then exactly the tables with a live row through the cut that no
/// file reaches, in order.
pub fn flush(database: DatabaseId, times: Extent, tables: &[Extent], cut: u64, Ghost(h): Ghost<Head>) -> (out: Coverage)
    requires views(times, tables@, h, cut),
    ensures
        out.group.times == (low(h.times, cut) && !times.reached(cut)),
        forall|k: int| 0 <= k < out.group.tables@.len() ==>
            (#[trigger] out.group.tables@[k]) < h.tables.len()
                && low(h.tables[out.group.tables@[k] as int], cut)
                && !tables@[out.group.tables@[k] as int].reached(cut),
        forall|j: int, k: int| 0 <= j < k < out.group.tables@.len() ==>
            (#[trigger] out.group.tables@[j]) < (#[trigger] out.group.tables@[k]),
        forall|i: int| 0 <= i < h.tables.len() && low(#[trigger] h.tables[i], cut) && !tables@[i].reached(cut) ==>
            exists|k: int| 0 <= k < out.group.tables@.len() && (#[trigger] out.group.tables@[k]) as int == i,
{
    let out = decide(database, times, tables, cut);
    proof {
        seen(times, h.times, cut);
        assert forall|i: int| 0 <= i < tables@.len() implies
            (#[trigger] tables@[i]).live(cut) == low(h.tables[i], cut) by {
            seen(tables@[i], h.tables[i], cut);
        }
        assert forall|i: int| 0 <= i < h.tables.len() && low(#[trigger] h.tables[i], cut) && !tables@[i].reached(cut)
            implies exists|k: int| 0 <= k < out.group.tables@.len() && (#[trigger] out.group.tables@[k]) as int == i by {
            assert(tables@[i].due(cut));
        }
    }
    out
}

/// `RootAdmission.flush_empty`: a cut with nothing live has an empty group, and its root is admitted as it stands.
pub fn flush_empty(database: DatabaseId, times: Extent, tables: &[Extent], cut: u64, Ghost(h): Ghost<Head>)
    requires views(times, tables@, h, cut), rootable(h, cut),
{
    let out = decide(database, times, tables, cut);
    proof {
        cleared(times, tables@, h, cut);
        if out.group.tables@.len() > 0 {
            let i = out.group.tables@[0] as int;
            assert(tables@[i].due(cut));
            assert(!tables@[i].live(cut));
        }
    }
    assert(!out.group.times && out.group.tables@.len() == 0);
    assert(out.root is Complete);
}

/// A cut that froze no row still owes the batch times that an earlier group left in no file. Its group is their file
/// alone, and no root is complete before it lands.
pub fn owed_times(database: DatabaseId, times: Extent, tables: &[Extent], cut: u64, Ghost(h): Ghost<Head>)
    requires
        views(times, tables@, h, cut),
        forall|i: int| 0 <= i < h.tables.len() ==> !low(#[trigger] h.tables[i], cut),
        low(h.times, cut),
        !times.reached(cut),
{
    let out = decide(database, times, tables, cut);
    proof {
        cleared(times, tables@, h, cut);
        if out.group.tables@.len() > 0 {
            let i = out.group.tables@[0] as int;
            assert(tables@[i].due(cut));
            assert(!tables@[i].live(cut));
        }
    }
    assert(out.group.times && out.group.tables@.len() == 0);
    assert(out.root is TimesLive);
}

/// One applied row keeps every row of its table. The rows of a group are these steps, in any order and any number.
pub proof fn row_safe(t: Table, next: Table, cut: u64, wrote: ISet<nat>)
    requires kept(t, wrote), landed(t, next, cut) || moved(t, next, cut),
    ensures kept(next, wrote),
{
    assert forall|p: nat| #[trigger] wrote.contains(p) implies next.live.contains(p) || next.held.contains(p) by {
        assert(t.live.contains(p) || t.held.contains(p));
    }
    assert forall|p: nat| #[trigger] wrote.contains(p) && next.flushed is Some && p <= next.flushed->0
        implies next.held.contains(p) by {
        assert(t.live.contains(p) || t.held.contains(p));
    }
}

/// Any part of any group landed: each table is as it was, or one row further.
pub open spec fn partly(h: Head, next: Head, cut: u64) -> bool {
    &&& next.times == h.times || landed(h.times, next.times, cut)
    &&& next.tables.len() == h.tables.len()
    &&& forall|i: int| 0 <= i < h.tables.len() ==>
        #[trigger] next.tables[i] == h.tables[i] || moved(h.tables[i], next.tables[i], cut)
}

/// The absorptions `decide` can answer: the rows may leave exactly when no table needs a file.
pub open spec fn decided(times: Extent, tables: Seq<Extent>, cut: u64, leaving: Option<u64>) -> bool {
    match leaving {
        Some(through) => through as nat == timed_spec(natural(times.flushed), cut as nat)
            && forall|i: int| 0 <= i < tables.len() ==> !(#[trigger] tables[i]).due(cut),
        None => exists|i: int| 0 <= i < tables.len() && (#[trigger] tables[i]).due(cut),
    }
}

/// How far the batch times leave under production's answer. Its rows leave at the cut that was asked about.
pub open spec fn times_leaving(out: Coverage) -> Option<u64> {
    match out.leaving { Some(leaving) => Some(leaving.times()), None => None }
}

/// Production's answer is one of them. `group_safe`, `lands` and `every_row_stays_live_or_stored` take it from here.
pub fn answers(database: DatabaseId, times: Extent, tables: &[Extent], cut: u64) -> (out: Coverage)
    ensures
        decided(times, tables@, cut, times_leaving(out)),
        out.leaving matches Some(leaving) ==> leaving.cut() == cut,
{
    let out = decide(database, times, tables, cut);
    proof {
        let group = out.group.tables@;
        if group.len() > 0 {
            assert(tables@[group[0] as int].due(cut));
        } else {
            assert forall|i: int| 0 <= i < tables@.len() implies !(#[trigger] tables@[i]).due(cut) by {
                if tables@[i].due(cut) {
                    let k = choose|k: int| 0 <= k < group.len() && (#[trigger] group[k]) as int == i;
                    assert(false);
                }
            }
        }
    }
    out
}

/// `RootAdmission.group_safe`, with no condition on which rows of the group landed. `h` is the head at the cut, `g` the
/// head after a crash inside a group or after its files landed in any order, and `next` that head after the absorption
/// production decides on it. No row and no batch time is lost. No batch lies at position zero: a log starts at one.
pub proof fn group_safe(
    times: Extent, tables: Seq<Extent>, h: Head, g: Head, next: Head, w: Wrote, cut: u64, leaving: Option<u64>,
)
    requires
        safe(h, w), partly(h, g, cut), views(times, tables, g, cut), !w.times.contains(0),
        decided(times, tables, cut, leaving), absorbed(g, next, leaving, cut),
    ensures safe(g, w), safe(next, w),
{
    if g.times != h.times { row_safe(h.times, g.times, cut, w.times); }
    assert forall|i: int| 0 <= i < g.tables.len() implies kept(#[trigger] g.tables[i], w.tables[i]) by {
        assert(kept(h.tables[i], w.tables[i]));
        if g.tables[i] != h.tables[i] { row_safe(h.tables[i], g.tables[i], cut, w.tables[i]); }
    }
    if leaving is Some {
        let through = leaving->0;
        assert forall|p: nat| #[trigger] w.times.contains(p) implies
            next.times.live.contains(p) || next.times.held.contains(p) by {
            if g.times.live.contains(p) && p <= through {
                assert(p != 0);
                assert(g.times.flushed is Some && p <= g.times.flushed->0);
            }
        }
        assert forall|i: int| 0 <= i < next.tables.len() implies kept(#[trigger] next.tables[i], w.tables[i]) by {
            assert(left(g.tables[i], next.tables[i], cut as nat));
            assert(kept(g.tables[i], w.tables[i]));
            seen(tables[i], g.tables[i], cut);
            assert(!tables[i].due(cut));
            assert forall|p: nat| #[trigger] w.tables[i].contains(p) implies
                next.tables[i].live.contains(p) || next.tables[i].held.contains(p) by {
                if g.tables[i].live.contains(p) && p <= cut {
                    assert(low(g.tables[i], cut));
                    assert(p <= g.tables[i].flushed->0);
                }
            }
        }
    }
}

/// Every row that `group` lists landed, and no other.
pub open spec fn whole(h: Head, g: Head, times: bool, group: Seq<usize>, cut: u64) -> bool {
    &&& if times { landed(h.times, g.times, cut) } else { g.times == h.times }
    &&& g.tables.len() == h.tables.len()
    &&& forall|k: int| 0 <= k < group.len() ==>
        moved(h.tables[(#[trigger] group[k]) as int], g.tables[group[k] as int], cut)
    &&& forall|i: int| 0 <= i < h.tables.len() && !group.contains(i as usize) ==> #[trigger] g.tables[i] == h.tables[i]
}

/// `RootAdmission.lands`: once the whole group of a cut landed, its rows and times leave the live index, and the root at
/// the cut is complete. The group can be empty, and can skip any table with no row.
pub proof fn lands(
    before: (Extent, Seq<Extent>), after: (Extent, Seq<Extent>), group: Seq<usize>, times: bool,
    h: Head, g: Head, next: Head, cut: u64, leaving: Option<u64>,
)
    requires
        h.tables.len() <= usize::MAX,
        views(before.0, before.1, h, cut),
        times == before.0.due(cut),
        selects(group, before.1, before.1.len() as int, cut),
        whole(h, g, times, group, cut),
        views(after.0, after.1, g, cut),
        decided(after.0, after.1, cut, leaving),
        absorbed(g, next, leaving, cut),
    ensures leaving is Some, rootable(next, cut),
{
    assert forall|i: int| 0 <= i < after.1.len() implies !(#[trigger] after.1[i]).due(cut) by {
        seen(after.1[i], g.tables[i], cut);
        seen(before.1[i], h.tables[i], cut);
        if group.contains(i as usize) {
            let k = choose|k: int| 0 <= k < group.len() && group[k] == i as usize;
            assert(moved(h.tables[group[k] as int], g.tables[group[k] as int], cut));
        } else {
            assert(g.tables[i] == h.tables[i]);
            if before.1[i].due(cut) {
                let k = choose|k: int| 0 <= k < group.len() && (#[trigger] group[k]) as int == i;
                assert(group.contains(i as usize));
            }
        }
    }
    seen(before.0, h.times, cut);
    seen(after.0, g.times, cut);
    let through = leaving->0;
    if low(next.times, cut) {
        let p = choose|p: nat| #[trigger] next.times.live.contains(p) && p <= cut;
        assert(g.times.live.contains(p));
        assert(low(g.times, cut));
        assert(through == cut);
    }
    assert forall|i: int| 0 <= i < next.tables.len() implies !low(#[trigger] next.tables[i], cut) by {
        assert(left(g.tables[i], next.tables[i], cut as nat));
    }
}

/// The files of a complete cut hold every row and batch time written at or below it: a reader at the cut that opens every
/// file of a table misses none.
pub proof fn inventory_whole(h: Head, w: Wrote, cut: u64)
    requires safe(h, w), rootable(h, cut),
    ensures
        forall|p: nat| #[trigger] w.times.contains(p) && p <= cut ==> h.times.held.contains(p),
        forall|i: int, p: nat| 0 <= i < h.tables.len() && #[trigger] w.tables[i].contains(p) && p <= cut ==>
            h.tables[i].held.contains(p),
{
    assert forall|p: nat| #[trigger] w.times.contains(p) && p <= cut implies h.times.held.contains(p) by {
        if h.times.live.contains(p) { assert(low(h.times, cut)); }
    }
    assert forall|i: int, p: nat| 0 <= i < h.tables.len() && #[trigger] w.tables[i].contains(p) && p <= cut implies
        h.tables[i].held.contains(p) by {
        assert(kept(h.tables[i], w.tables[i]));
        if h.tables[i].live.contains(p) { assert(low(h.tables[i], cut)); }
    }
}

/// `inventory_whole` as a page says it: every key a table was given at or below the cut is in a file of a complete cut, or
/// among its live rows otherwise. `written` says where each key was written, and a position a layer holds brings every
/// key written there: a flush takes the rows of a position together, and the live index drops them together.
pub proof fn every_written_key_is_stored(
    h: Head, w: Wrote, cut: u64, table: int, written: spec_fn(Seq<u8>, nat) -> bool, stored: spec_fn(Seq<u8>) -> bool,
)
    requires
        safe(h, w), 0 <= table < h.tables.len(),
        forall|key: Seq<u8>, position: nat| #[trigger] written(key, position) ==> w.tables[table].contains(position),
        forall|key: Seq<u8>, position: nat| #[trigger] written(key, position)
            && (h.tables[table].held.contains(position) || h.tables[table].live.contains(position)) ==> stored(key),
    ensures stores_every(written, stored, cut),
{
    assert(kept(h.tables[table], w.tables[table]));
}

/// `RootAdmission.Landed.tip`: the root covers the tip, which can lie above the cut, when nothing is live between.
pub proof fn tip(h: Head, cut: u64, tip: u64)
    requires
        rootable(h, cut),
        forall|p: nat| #[trigger] h.times.live.contains(p) && p <= tip ==> p <= cut,
        forall|i: int, p: nat| 0 <= i < h.tables.len() && #[trigger] h.tables[i].live.contains(p) && p <= tip ==> p <= cut,
    ensures rootable(h, tip),
{
    if low(h.times, tip) {
        let p = choose|p: nat| #[trigger] h.times.live.contains(p) && p <= tip;
        assert(low(h.times, cut));
    }
    assert forall|i: int| 0 <= i < h.tables.len() implies !low(#[trigger] h.tables[i], tip) by {
        if low(h.tables[i], tip) {
            let p = choose|p: nat| #[trigger] h.tables[i].live.contains(p) && p <= tip;
            assert(low(h.tables[i], cut));
        }
    }
}

/// A cold start at `cut`: the files the root names, and the rows the log holds above it.
pub open spec fn opened(t: Table, next: Table, wrote: ISet<nat>, cut: u64) -> bool {
    &&& next.held == t.held
    &&& next.flushed == t.flushed
    &&& forall|p: nat| #[trigger] next.live.contains(p) == (wrote.contains(p) && cut < p)
}

/// `RootAdmission.cold`, by table: what a root claims is in its files, so a cold start from it has every row. A complete
/// root gives this for every table and the batch times. A root over live times gives it for every table, which is why a
/// replay may open over one, and not for the times, which is why no segment goes for it.
pub fn cold(database: DatabaseId, times: Extent, tables: &[Extent], cut: u64, Ghost(h): Ghost<Head>, Ghost(next): Ghost<Head>, Ghost(w): Ghost<Wrote>)
    -> (out: Coverage)
    requires
        views(times, tables@, h, cut), safe(h, w),
        opened(h.times, next.times, w.times, cut),
        next.tables.len() == h.tables.len(),
        forall|i: int| 0 <= i < h.tables.len() ==> opened(h.tables[i], #[trigger] next.tables[i], w.tables[i], cut),
    ensures
        out.root is Complete ==> safe(next, w),
        out.root is TimesLive ==>
            forall|i: int| 0 <= i < next.tables.len() ==> kept(#[trigger] next.tables[i], w.tables[i]),
{
    let out = decide(database, times, tables, cut);
    proof {
        cleared(times, tables@, h, cut);
        if !(out.root is RowsLive) {
            assert forall|i: int| 0 <= i < next.tables.len() implies kept(#[trigger] next.tables[i], w.tables[i]) by {
                assert(kept(h.tables[i], w.tables[i]));
                assert(!low(h.tables[i], cut));
                reopened(h.tables[i], next.tables[i], w.tables[i], cut);
            }
        }
        if out.root is Complete { reopened(h.times, next.times, w.times, cut); }
    }
    out
}

proof fn reopened(t: Table, next: Table, wrote: ISet<nat>, cut: u64)
    requires kept(t, wrote), !low(t, cut), opened(t, next, wrote, cut),
    ensures kept(next, wrote),
{
    assert forall|p: nat| #[trigger] wrote.contains(p) implies next.live.contains(p) || next.held.contains(p) by {
        if p <= cut && t.live.contains(p) { assert(low(t, cut)); }
    }
}

/// The live rows of one table by segment: the span of the segment, and the positions where it holds a row of the table.
pub struct Piece {
    pub span: Span,
    pub ghost rows: ISet<nat>,
}

pub open spec fn within(piece: Piece) -> bool {
    forall|p: nat| #[trigger] piece.rows.contains(p) ==> piece.span is Some && (piece.span->0).0 <= p <= (piece.span->0).1
}

pub open spec fn rows_of(pieces: Seq<Piece>) -> ISet<nat> {
    ISet::new(|p: nat| exists|i: int| 0 <= i < pieces.len() && (#[trigger] pieces[i]).rows.contains(p))
}

/// The rows of the segments that `stays` keeps.
pub open spec fn rows_kept(pieces: Seq<Piece>, stays: Seq<bool>) -> ISet<nat> {
    ISet::new(|p: nat| exists|i: int| 0 <= i < pieces.len() && stays[i] && (#[trigger] pieces[i]).rows.contains(p))
}

proof fn split_at(pieces: Seq<Piece>, stays: Seq<bool>, cut: u64)
    requires
        stays.len() == pieces.len(),
        forall|i: int| 0 <= i < pieces.len() ==> within(#[trigger] pieces[i]) && aside(pieces[i].span, cut)
            && stays[i] == above(pieces[i].span, cut),
    ensures forall|p: nat| #[trigger] rows_kept(pieces, stays).contains(p) == (rows_of(pieces).contains(p) && cut < p),
{
    assert forall|p: nat| #[trigger] rows_kept(pieces, stays).contains(p) == (rows_of(pieces).contains(p) && cut < p) by {
        if rows_kept(pieces, stays).contains(p) {
            let i = choose|i: int| 0 <= i < pieces.len() && stays[i] && (#[trigger] pieces[i]).rows.contains(p);
            assert(within(pieces[i]));
            assert(above(pieces[i].span, cut));
        }
        if rows_of(pieces).contains(p) && cut < p {
            let i = choose|i: int| 0 <= i < pieces.len() && (#[trigger] pieces[i]).rows.contains(p);
            assert(within(pieces[i]));
            assert(aside(pieces[i].span, cut));
            assert(stays[i]);
        }
    }
}

/// `moved` for a table of the live index, over the two production steps of `absorbed` in `head.rs`. `filed_as` is the table
/// once its catalog has the file, its rows still live. After it the live index has none of the rows that the file has. The
/// record is refused only where its cut splits a segment that has rows of the table.
pub fn a_published_table_moves(
    database: DatabaseId, flushed: Option<u64>, cut: u64, pieces: &[Piece], Ghost(t): Ghost<Table>, Ghost(filed_as): Ghost<Table>,
) -> (out: Option<Vec<bool>>)
    requires
        forall|i: int| 0 <= i < pieces@.len() ==> within(#[trigger] pieces@[i]),
        t.live == rows_of(pieces@), filed(t, filed_as, cut), flushed == filed_as.flushed,
    ensures
        out matches Some(stays) ==>
            moved(t, Table { live: rows_kept(pieces@, stays@), held: filed_as.held, flushed: filed_as.flushed }, cut),
        out is None ==> exists|i: int| 0 <= i < pieces@.len() && !aside((#[trigger] pieces@[i]).span, cut),
{
    let ghost span_of = |piece: Piece| piece.span;
    match table_leaving(database, flushed, cut) {
        Some(leaving) => {
            let out = #[verus_spec(with Ghost(span_of))]
                leaving.stays(pieces, |piece: &Piece| -> (found: Option<(u64, u64)>) ensures found == piece.span { piece.span });
            proof {
                if let Some(stays) = &out {
                    assert forall|i: int| 0 <= i < pieces@.len() implies within(#[trigger] pieces@[i])
                        && aside(pieces@[i].span, cut) && stays@[i] == above(pieces@[i].span, cut) by {
                        assert(aside(span_of(pieces@[i]), leaving.cut()));
                    }
                    split_at(pieces@, stays@, cut);
                    let next = Table { live: rows_kept(pieces@, stays@), held: filed_as.held, flushed: filed_as.flushed };
                    assert(filed(t, next, cut));
                } else {
                    let i = choose|i: int| 0 <= i < pieces@.len() && !aside(span_of(#[trigger] pieces@[i]), leaving.cut());
                    assert(!aside(pieces@[i].span, cut));
                }
            }
            out
        },
        None => None,
    }
}

/// `left` for the rows of a table: the segments that `stays` keeps hold exactly its rows above the cut.
pub fn segments_leave(leaving: &Leaving, pieces: &[Piece]) -> (out: Option<Vec<bool>>)
    requires forall|i: int| 0 <= i < pieces@.len() ==> within(#[trigger] pieces@[i]),
    ensures
        out matches Some(stays) ==> forall|p: nat| #[trigger] rows_kept(pieces@, stays@).contains(p)
            == (rows_of(pieces@).contains(p) && leaving.cut() < p),
{
    let ghost span_of = |piece: Piece| piece.span;
    let out = #[verus_spec(with Ghost(span_of))]
        leaving.stays(pieces, |piece: &Piece| -> (found: Option<(u64, u64)>) ensures found == piece.span { piece.span });
    proof {
        if let Some(stays) = &out {
            assert forall|i: int| 0 <= i < pieces@.len() implies within(#[trigger] pieces@[i])
                && aside(pieces@[i].span, leaving.cut()) && stays@[i] == above(pieces@[i].span, leaving.cut()) by {
                assert(aside(span_of(pieces@[i]), leaving.cut()));
            }
            split_at(pieces@, stays@, leaving.cut());
        }
    }
    out
}

/// What `LiveIndex::oldest_rows` answers for a table: the first position of the first segment that holds a row of it.
pub open spec fn lists(oldest: Option<u64>, pieces: Seq<Piece>) -> bool {
    &&& forall|i: int, p: nat| 0 <= i < pieces.len() && #[trigger] pieces[i].rows.contains(p) && pieces[i].span is Some
        ==> oldest is Some && oldest->0 <= (pieces[i].span->0).0
    &&& oldest is Some ==> exists|i: int, p: nat| 0 <= i < pieces.len() && #[trigger] pieces[i].rows.contains(p)
        && pieces[i].span is Some && (pieces[i].span->0).0 == oldest->0
}

/// `views` for a table of the live index, when the cut splits no segment. A cut that splits one is refused by `stays`,
/// and no row leaves.
pub proof fn segments_view(pieces: Seq<Piece>, e: Extent, t: Table, cut: u64)
    requires
        forall|i: int| 0 <= i < pieces.len() ==> within(#[trigger] pieces[i]) && aside(pieces[i].span, cut),
        t.live == rows_of(pieces), lists(e.oldest, pieces), e.flushed == t.flushed,
    ensures view_of(e, t, cut),
{
    assert forall|p: nat| #[trigger] t.live.contains(p) implies e.oldest is Some && e.oldest->0 <= p by {
        let i = choose|i: int| 0 <= i < pieces.len() && (#[trigger] pieces[i]).rows.contains(p);
        assert(within(pieces[i]));
        assert(pieces[i].rows.contains(p));
    }
    if e.oldest is Some && e.oldest->0 <= cut {
        let (i, p) = choose|i: int, p: nat| 0 <= i < pieces.len() && #[trigger] pieces[i].rows.contains(p)
            && pieces[i].span is Some && (pieces[i].span->0).0 == e.oldest->0;
        assert(within(pieces[i]) && aside(pieces[i].span, cut));
        assert(p <= cut);
        assert(t.live.contains(p));
    }
}

/// No table counts as flushed above the head's position.
pub open spec fn marked(t: Table, at: nat) -> bool {
    t.flushed is Some ==> t.flushed->0 <= at
}

/// Between two records: every row written is live or in a file, a table's files hold what it counts as flushed, and no
/// table counts more than the head has applied.
pub open spec fn sound(h: Head, w: Wrote, at: nat) -> bool {
    &&& safe(h, w)
    &&& marked(h.times, at)
    &&& forall|i: int| 0 <= i < h.tables.len() ==> marked(#[trigger] h.tables[i], at)
    &&& !w.times.contains(0)
}

pub open spec fn grows(t: Table, next: Table, wrote: ISet<nat>, then: ISet<nat>, at: nat) -> bool {
    &&& next.held == t.held
    &&& next.flushed == t.flushed
    &&& forall|p: nat| #[trigger] then.contains(p) ==> wrote.contains(p) || p == at
    &&& forall|p: nat| #[trigger] next.live.contains(p) == (t.live.contains(p) || (p == at && then.contains(p)))
}

/// `LiveIndex::apply` of the decision at `at`: `install::install` puts every row that it holds into the live index.
pub open spec fn applied_at(h: Head, next: Head, w: Wrote, then: Wrote, at: nat) -> bool {
    &&& grows(h.times, next.times, w.times, then.times, at)
    &&& next.tables.len() == h.tables.len() && then.tables.len() == w.tables.len()
    &&& forall|i: int| 0 <= i < h.tables.len() ==> grows(h.tables[i], #[trigger] next.tables[i], w.tables[i], then.tables[i], at)
}

/// `HeadState::step` on a file record at `at` with the tail through `cut`: one table gains the file and its rows leave, and
/// then goes what `decide` lets go. `attaches_tail` admits the record only for a cut below it.
pub open spec fn published_at(h: Head, next: Head, at: nat, cut: u64) -> bool {
    exists|landing: Head, times: Extent, tables: Seq<Extent>, leaving: Option<u64>| {
        &&& cut < at
        &&& partly(h, landing, cut)
        &&& views(times, tables, landing, cut)
        &&& decided(times, tables, cut, leaving)
        &&& #[trigger] absorbed_as(landing, next, times, tables, leaving, cut)
    }
}

pub open spec fn absorbed_as(
    landing: Head, next: Head, times: Extent, tables: Seq<Extent>, leaving: Option<u64>, cut: u64,
) -> bool {
    absorbed(landing, next, leaving, cut)
}

pub open spec fn lets_go(t: Table, next: Table, then: ISet<nat>, wrote: ISet<nat>) -> bool {
    &&& next.live == t.live
    &&& next.flushed == t.flushed
    &&& forall|p: nat| #[trigger] then.contains(p) ==> wrote.contains(p) && (t.held.contains(p) ==> next.held.contains(p))
    &&& forall|p: nat| #[trigger] next.held.contains(p) ==> t.held.contains(p)
}

/// Any other record: the live rows and the flushed positions stay. The files keep each row that no reason lets go and gain
/// none.
/// `then` is what was written less the rows let go.
pub open spec fn let_go(h: Head, next: Head, w: Wrote, then: Wrote) -> bool {
    &&& lets_go(h.times, next.times, then.times, w.times)
    &&& next.tables.len() == h.tables.len() && then.tables.len() == w.tables.len()
    &&& forall|i: int| 0 <= i < h.tables.len() ==> lets_go(h.tables[i], #[trigger] next.tables[i], then.tables[i], w.tables[i])
}

/// The state of a replay after some record: the head, what was written and not let go, and the position applied.
pub ghost struct Moment {
    pub head: Head,
    pub wrote: Wrote,
    pub at: nat,
}

pub open spec fn stepped(a: Moment, b: Moment) -> bool {
    &&& a.at < b.at
    &&& {
        ||| applied_at(a.head, b.head, a.wrote, b.wrote, b.at)
        ||| b.wrote == a.wrote && exists|cut: u64| #[trigger] published_at(a.head, b.head, b.at, cut)
        ||| let_go(a.head, b.head, a.wrote, b.wrote)
    }
}

proof fn a_step_is_sound(a: Moment, b: Moment)
    requires sound(a.head, a.wrote, a.at), stepped(a, b),
    ensures sound(b.head, b.wrote, b.at),
{
    let (h, next, w, then) = (a.head, b.head, a.wrote, b.wrote);
    if applied_at(h, next, w, then, b.at) {
        assert forall|i: int| 0 <= i < next.tables.len() implies
            kept(#[trigger] next.tables[i], then.tables[i]) && marked(next.tables[i], b.at) by {
            assert(kept(h.tables[i], w.tables[i]) && marked(h.tables[i], a.at));
            assert(grows(h.tables[i], next.tables[i], w.tables[i], then.tables[i], b.at));
        }
    } else if let_go(h, next, w, then) {
        assert forall|i: int| 0 <= i < next.tables.len() implies
            kept(#[trigger] next.tables[i], then.tables[i]) && marked(next.tables[i], b.at) by {
            assert(kept(h.tables[i], w.tables[i]) && marked(h.tables[i], a.at));
            assert(lets_go(h.tables[i], next.tables[i], then.tables[i], w.tables[i]));
        }
    } else {
        let cut = choose|cut: u64| #[trigger] published_at(h, next, b.at, cut);
        let (landing, times, tables, leaving) = choose|landing: Head, times: Extent, tables: Seq<Extent>, leaving: Option<u64>| {
            &&& cut < b.at
            &&& partly(h, landing, cut)
            &&& views(times, tables, landing, cut)
            &&& decided(times, tables, cut, leaving)
            &&& #[trigger] absorbed_as(landing, next, times, tables, leaving, cut)
        };
        group_safe(times, tables, h, landing, next, w, cut, leaving);
        assert forall|i: int| 0 <= i < next.tables.len() implies marked(#[trigger] next.tables[i], b.at) by {
            assert(marked(h.tables[i], a.at));
            assert(landing.tables[i] == h.tables[i] || moved(h.tables[i], landing.tables[i], cut));
            if leaving is Some { assert(left(landing.tables[i], next.tables[i], cut as nat)); }
        }
    }
}

/// The other half of `Installed`: along a whole replay no row that a record wrote is lost. After every record it is live
/// or in a file, unless a record let it go. No table counts as flushed above the head, and what a table counts as flushed
/// is in its files. The opening is `cold`: a complete root has every row at or below its cut in a file.
pub proof fn every_row_stays_live_or_stored(run: Seq<Moment>, k: int)
    requires
        0 <= k < run.len(), sound(run[0].head, run[0].wrote, run[0].at),
        forall|i: int| 0 < i < run.len() ==> stepped(run[i - 1], #[trigger] run[i]),
    ensures
        sound(run[k].head, run[k].wrote, run[k].at),
        forall|i: int, p: nat| 0 <= i < run[k].head.tables.len() && #[trigger] run[k].wrote.tables[i].contains(p) ==>
            run[k].head.tables[i].live.contains(p) || run[k].head.tables[i].held.contains(p),
    decreases k,
{
    if k > 0 {
        every_row_stays_live_or_stored(run, k - 1);
        assert(stepped(run[k - 1], run[k]));
        a_step_is_sound(run[k - 1], run[k]);
    }
    assert forall|i: int, p: nat| 0 <= i < run[k].head.tables.len() && #[trigger] run[k].wrote.tables[i].contains(p) implies
        run[k].head.tables[i].live.contains(p) || run[k].head.tables[i].held.contains(p) by {
        assert(kept(run[k].head.tables[i], run[k].wrote.tables[i]));
    }
}

/// No version of the table is live and in a file, and no file is ahead of the head.
pub open spec fn once(t: Table, at: nat) -> bool {
    forall|p: nat| #[trigger] t.held.contains(p) ==> !t.live.contains(p) && p <= at
}

pub open spec fn single(h: Head, at: nat) -> bool {
    forall|i: int| 0 <= i < h.tables.len() ==> once(#[trigger] h.tables[i], at)
}

proof fn a_step_keeps_each_version_once(a: Moment, b: Moment)
    requires single(a.head, a.at), stepped(a, b),
    ensures single(b.head, b.at),
{
    let (h, next, w, then) = (a.head, b.head, a.wrote, b.wrote);
    if applied_at(h, next, w, then, b.at) {
        assert forall|i: int| 0 <= i < next.tables.len() implies once(#[trigger] next.tables[i], b.at) by {
            assert(once(h.tables[i], a.at));
            assert(grows(h.tables[i], next.tables[i], w.tables[i], then.tables[i], b.at));
        }
    } else if let_go(h, next, w, then) {
        assert forall|i: int| 0 <= i < next.tables.len() implies once(#[trigger] next.tables[i], b.at) by {
            assert(once(h.tables[i], a.at));
            assert(lets_go(h.tables[i], next.tables[i], then.tables[i], w.tables[i]));
        }
    } else {
        let cut = choose|cut: u64| #[trigger] published_at(h, next, b.at, cut);
        let (landing, times, tables, leaving) = choose|landing: Head, times: Extent, tables: Seq<Extent>, leaving: Option<u64>| {
            &&& cut < b.at
            &&& partly(h, landing, cut)
            &&& views(times, tables, landing, cut)
            &&& decided(times, tables, cut, leaving)
            &&& #[trigger] absorbed_as(landing, next, times, tables, leaving, cut)
        };
        assert forall|i: int| 0 <= i < next.tables.len() implies once(#[trigger] next.tables[i], b.at) by {
            assert(once(h.tables[i], a.at));
            assert(landing.tables[i] == h.tables[i] || moved(h.tables[i], landing.tables[i], cut));
            assert(once(landing.tables[i], b.at));
            if leaving is Some { assert(left(landing.tables[i], next.tables[i], cut as nat)); }
        }
    }
}

/// At each head of a replay, also between two records of a flush group, a version that was written and not let go is live or
/// in a file and never both. So a reader that adds up the live rows and the files of a table counts it once, and a cut that
/// is made there, which writes live rows only, puts none of them in a second file. The opening is `opened`: the files of a
/// root hold nothing above its cut, and only rows above it are live.
pub proof fn every_version_counts_once(run: Seq<Moment>, k: int)
    requires
        0 <= k < run.len(), sound(run[0].head, run[0].wrote, run[0].at), single(run[0].head, run[0].at),
        forall|i: int| 0 < i < run.len() ==> stepped(run[i - 1], #[trigger] run[i]),
    ensures
        single(run[k].head, run[k].at),
        forall|i: int, p: nat| 0 <= i < run[k].head.tables.len() && #[trigger] run[k].wrote.tables[i].contains(p) ==>
            run[k].head.tables[i].live.contains(p) != run[k].head.tables[i].held.contains(p),
    decreases k,
{
    if k > 0 {
        every_version_counts_once(run, k - 1);
        assert(stepped(run[k - 1], run[k]));
        a_step_keeps_each_version_once(run[k - 1], run[k]);
    }
    every_row_stays_live_or_stored(run, k);
    assert forall|i: int, p: nat| 0 <= i < run[k].head.tables.len() && #[trigger] run[k].wrote.tables[i].contains(p) implies
        run[k].head.tables[i].live.contains(p) != run[k].head.tables[i].held.contains(p) by {
        assert(once(run[k].head.tables[i], run[k].at));
        assert(run[k].head.tables[i].live.contains(p) || run[k].head.tables[i].held.contains(p));
    }
}

/// A read keeps one view. It holds one head, whose live rows and files are one value (`IndexRows` in `head.rs`), and a record
/// that is folded meanwhile makes another. A read that goes on at a later head, as a page after a page does, has the same
/// rows of its cut: the ones that it had at `k` and that no record let go since, each once, wherever the group of a flush
/// stood at either head. A replica and a rebuild from a root are such runs too (`a_root_opens_with_each_version_once`).
pub proof fn a_later_head_shows_the_same_rows(run: Seq<Moment>, k: int, j: int)
    requires
        0 <= k <= j < run.len(), sound(run[0].head, run[0].wrote, run[0].at), single(run[0].head, run[0].at),
        forall|i: int| 0 < i < run.len() ==> stepped(run[i - 1], #[trigger] run[i]),
    ensures
        run[k].at <= run[j].at,
        run[k].head.tables.len() == run[j].head.tables.len(),
        forall|i: int, p: nat| 0 <= i < run[j].head.tables.len() && p <= run[k].at
            && #[trigger] run[j].wrote.tables[i].contains(p) ==> {
                &&& run[k].wrote.tables[i].contains(p)
                &&& run[k].head.tables[i].live.contains(p) != run[k].head.tables[i].held.contains(p)
                &&& run[j].head.tables[i].live.contains(p) != run[j].head.tables[i].held.contains(p)
            },
    decreases j - k,
{
    every_version_counts_once(run, k);
    every_version_counts_once(run, j);
    if k < j {
        a_later_head_shows_the_same_rows(run, k, j - 1);
        every_row_stays_live_or_stored(run, j - 1);
        let (a, b) = (run[j - 1], run[j]);
        assert(stepped(a, b));
        assert forall|i: int, p: nat| 0 <= i < b.head.tables.len() && p <= run[k].at && #[trigger] b.wrote.tables[i].contains(p)
            implies a.wrote.tables[i].contains(p) by {
            if applied_at(a.head, b.head, a.wrote, b.wrote, b.at) {
                assert(grows(a.head.tables[i], b.head.tables[i], a.wrote.tables[i], b.wrote.tables[i], b.at));
            } else if let_go(a.head, b.head, a.wrote, b.wrote) {
                assert(lets_go(a.head.tables[i], b.head.tables[i], b.wrote.tables[i], a.wrote.tables[i]));
            }
        }
    }
}

/// A node that opens from a root at `cut` starts a run with each version once: the files of the root hold nothing above the
/// cut, and only rows above it are read from the log.
pub proof fn a_root_opens_with_each_version_once(h: Head, next: Head, w: Wrote, cut: u64, at: nat)
    requires
        single(h, cut as nat), cut <= at, next.tables.len() == h.tables.len(),
        forall|i: int| 0 <= i < h.tables.len() ==> opened(h.tables[i], #[trigger] next.tables[i], w.tables[i], cut),
    ensures single(next, at),
{
    assert forall|i: int| 0 <= i < next.tables.len() implies once(#[trigger] next.tables[i], at) by {
        assert(once(h.tables[i], cut as nat));
        assert(opened(h.tables[i], next.tables[i], w.tables[i], cut));
    }
}

/// Separating case. A file record that leaves its rows live has them twice, and each sum over live rows and files counts them
/// twice.
pub proof fn rows_that_stay_beside_their_file_count_twice(t: Table, next: Table, cut: u64, p: nat, at: nat)
    requires landed(t, next, cut), t.live.contains(p), p <= cut,
    ensures !once(next, at),
{
    assert(next.held.contains(p) && next.live.contains(p));
}

/// `flush_cut` over the batch times, which are live beside their file until the group landed: a time is written exactly where
/// no file has it.
pub fn a_time_is_written_once(at: u64, flushed: Option<u64>, Ghost(t): Ghost<Table>, Ghost(wrote): Ghost<ISet<nat>>) -> (out: bool)
    requires
        kept(t, wrote), wrote.contains(at as nat), t.flushed == flushed,
        forall|p: nat| #[trigger] t.held.contains(p) ==> flushed is Some && p <= flushed->0,
    ensures out == !t.held.contains(at as nat),
{
    unfiled(at, flushed)
}

/// Separating case. A step that drops the rows of a table without a file of theirs loses them: the head after it is not
/// sound. So `decided` is needed in `published_at`.
pub proof fn rows_that_leave_early_are_lost(t: Table, next: Table, wrote: ISet<nat>, p: nat, cut: nat)
    requires left(t, next, cut), wrote.contains(p), p <= cut, !t.held.contains(p),
    ensures !kept(next, wrote),
{
    assert(!next.live.contains(p) && !next.held.contains(p));
}

/// The collector's end of a claim: a keeper's floor at or past its deadline (`rtdb_value::lapse::lapsed`, called by
/// `claim_evidence`, which has no deadline for zero and reads one past the keeper range as its last instant).
pub open spec fn lapsed(expires: nat, floor: int) -> bool {
    expires > 0 && (if expires <= i64::MAX { expires as int } else { i64::MAX as int }) <= floor
}

/// `CheckpointLife.window`: an object that was put and may be published is protected from the check to the end of the
/// margin. `ceiling` is at or above the time of the check, and no keeper's floor passes the present time.
pub fn window<T>(put: Stored<T>, needed: i64, Ghost(ceiling): Ghost<int>, Ghost(margin): Ghost<int>)
    -> (out: Option<PublishableNow<T>>)
    requires needed as int == ceiling + margin, 0 <= margin,
    ensures
        (out is Some) == outlasts(put.deadline() as nat, needed as int),
        out matches Some(ready) ==> {
            &&& ready.object() == put.object() && ready.terms() == put.terms()
            &&& forall|now: int, floor: int| floor <= now <= ceiling + margin ==> !#[trigger] at(put.deadline(), now, floor)
        },
{
    put.outlasting(needed)
}

/// What reaches an append. Only the writer that claimed the object, in the claim's own database, appends its name, and it
/// is told the deadline: a time later than the margin that was asked for, and none only where the claim has none.
pub fn appended<T>(put: Stored<T>, needed: i64, database: DatabaseId, epoch: WriterEpoch) -> (out: Option<(T, Option<i64>)>)
    ensures
        (out is Some) == (outlasts(put.deadline() as nat, needed as int)
            && put.terms().database == database && put.terms().epoch == epoch),
        out matches Some((named, until)) ==> named == put.object() && match until {
            Some(at) => needed < at && at as int == put.deadline() as int,
            None => put.deadline() == 0,
        },
{
    match put.outlasting(needed) {
        Some(ready) => ready.append_by(database, epoch),
        None => None,
    }
}

pub open spec fn at(deadline: u64, now: int, floor: int) -> bool { lapsed(deadline as nat, floor) }

}
