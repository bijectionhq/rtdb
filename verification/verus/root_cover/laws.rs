// From live rows to a published root, over the two production decisions: `decide` in
// `fold-persisted/src/live/coverage.rs` and `Stored::outlasting` in `durable_roots/publication/stored.rs`.
//
// The statements are those of Bijection's `RootAdmission`: `rootable_iff`, `flush` (with `flush_empty`), `group_safe`,
// `lands`, `Landed.tip` and `cold`, and the `window` of `CheckpointLife`. They hold for any number of tables. A table is
// the set of positions it holds live, the set its files hold and the position its catalog counts as flushed.
//
// Contracts at the boundary, stated and not proved here:
// - `views`: `HeadState::coverage` and `flush_cut` pass each table's oldest live position and flushed position.
// - `views` over `lost`: `Rewritten::oldest_missing` passes every live row of a table to `lacking`, with whether the
//   rebuilt file holds its version or an erase hides it. `oldest_lost` states what the walk then answers.
// - `landed`: a published file holds the rows its table had live through the cut, and moves its flushed position there.
// - `left`: `LiveIndex::absorb_timed` drops exactly the rows through the cut and the batch times through `leaving`.
// - `put`: a name enters an `InStore` after its put was confirmed, or after the provider answered for the object.
// - `applied`: a `CatalogPublish` leaves the catalog the names it had, less those it takes out, and the record's own.
// - `lapsed`: a collector ends a claim only as `rtdb_value::lapse::lapsed` says, on a keeper's floor.
use crate::coverage::{Cover, Coverage, Covered, Extent, clear, decide, lacking, natural, rebuilt, selects, timed};
use crate::page_statement::stores_every;
use crate::stored::{Name, Publishable, Stored, all_stored, names_agree, outlasts};
use vstd::prelude::*;

verus! {

pub ghost struct Table {
    pub live: Set<nat>,
    pub held: Set<nat>,
    pub flushed: Option<u64>,
}

pub ghost struct Head {
    pub times: Table,
    pub tables: Seq<Table>,
}

/// Everything ever written: the batch times, and the rows of each table.
pub ghost struct Wrote {
    pub times: Set<nat>,
    pub tables: Seq<Set<nat>>,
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
pub open spec fn kept(t: Table, wrote: Set<nat>) -> bool {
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

/// One applied `Publish` of the cut's group.
pub open spec fn landed(t: Table, next: Table, cut: u64) -> bool {
    &&& next.live == t.live
    &&& next.flushed == Some(cut)
    &&& t.flushed is None || t.flushed->0 < cut
    &&& forall|p: nat| #[trigger] t.held.contains(p) ==> next.held.contains(p)
    &&& forall|p: nat| #[trigger] t.live.contains(p) && p <= cut ==> next.held.contains(p)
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

proof fn seen(e: Extent, t: Table, cut: u64)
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
pub fn rootable_iff(times: Extent, tables: &[Extent], cut: u64, Ghost(h): Ghost<Head>) -> (out: Coverage)
    requires views(times, tables@, h, cut),
    ensures
        (out.root is Complete) == rootable(h, cut),
        out.root matches Cover::Complete(covered) ==> covered.cut() == cut,
{
    let out = decide(times, tables, cut);
    proof { cleared(times, tables@, h, cut); }
    out
}

/// A root rebuilt from a whole state. `lost` is the head with only the live rows and batch times that no rebuilt file
/// holds: the root is admitted exactly when none of them lies at or below its cut.
pub fn rebuilt_iff(times: Extent, tables: &[Extent], cut: u64, Ghost(lost): Ghost<Head>) -> (out: Option<Covered>)
    requires
        views(times, tables@, lost, cut),
        times.flushed is None,
        forall|i: int| 0 <= i < tables@.len() ==> (#[trigger] tables@[i]).flushed is None,
    ensures
        (out is Some) == rootable(lost, cut),
        out matches Some(covered) ==> covered.cut() == cut,
{
    let out = rebuilt(times, tables, cut);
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

/// A row that the root owes and its rebuilt file lacks.
pub open spec fn is_lost(row: (u64, bool), cut: u64) -> bool {
    row.0 <= cut && !row.1
}

/// The walk of `Rewritten::oldest_missing`: `rows` are the live rows of a table in any order, each with whether it was
/// found. The answer is the oldest one lost, and there is none exactly when the file holds every row the root owes.
pub fn oldest_lost(rows: &[(u64, bool)], cut: u64) -> (out: Option<u64>)
    ensures
        out is Some ==> exists|k: int| 0 <= k < rows@.len() && is_lost(#[trigger] rows@[k], cut) && rows@[k].0 == out->0,
        forall|k: int| 0 <= k < rows@.len() && is_lost(#[trigger] rows@[k], cut) ==> out is Some && out->0 <= rows@[k].0,
{
    let mut oldest: Option<u64> = None;
    let mut i: usize = 0;
    while i < rows.len()
        invariant
            i <= rows@.len(),
            oldest is Some ==> exists|k: int| 0 <= k < i && is_lost(#[trigger] rows@[k], cut) && rows@[k].0 == oldest->0,
            forall|k: int| 0 <= k < i && is_lost(#[trigger] rows@[k], cut) ==> oldest is Some && oldest->0 <= rows@[k].0,
        decreases rows@.len() - i,
    {
        let row = rows[i];
        let ghost prior = oldest;
        oldest = lacking(oldest, row.0, cut, row.1);
        proof {
            assert(row == rows@[i as int]);
            if oldest is Some {
                if oldest == prior {
                    let k = choose|k: int| 0 <= k < i && is_lost(#[trigger] rows@[k], cut) && rows@[k].0 == prior->0;
                    assert(is_lost(rows@[k], cut) && rows@[k].0 == oldest->0);
                } else {
                    assert(is_lost(rows@[i as int], cut) && rows@[i as int].0 == oldest->0);
                }
            }
        }
        i += 1;
    }
    oldest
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
pub fn flush(times: Extent, tables: &[Extent], cut: u64, Ghost(h): Ghost<Head>) -> (out: Coverage)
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
    let out = decide(times, tables, cut);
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
pub fn flush_empty(times: Extent, tables: &[Extent], cut: u64, Ghost(h): Ghost<Head>)
    requires views(times, tables@, h, cut), rootable(h, cut),
{
    let out = decide(times, tables, cut);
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
pub fn owed_times(times: Extent, tables: &[Extent], cut: u64, Ghost(h): Ghost<Head>)
    requires
        views(times, tables@, h, cut),
        forall|i: int| 0 <= i < h.tables.len() ==> !low(#[trigger] h.tables[i], cut),
        low(h.times, cut),
        !times.reached(cut),
{
    let out = decide(times, tables, cut);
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
pub proof fn row_safe(t: Table, next: Table, cut: u64, wrote: Set<nat>)
    requires kept(t, wrote), landed(t, next, cut),
    ensures kept(next, wrote),
{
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
        #[trigger] next.tables[i] == h.tables[i] || landed(h.tables[i], next.tables[i], cut)
}

/// The absorptions `decide` can answer: the rows may leave exactly when no table needs a file.
pub open spec fn decided(times: Extent, tables: Seq<Extent>, cut: u64, leaving: Option<u64>) -> bool {
    match leaving {
        Some(through) => through as nat == timed(natural(times.flushed), cut as nat)
            && forall|i: int| 0 <= i < tables.len() ==> !(#[trigger] tables[i]).due(cut),
        None => exists|i: int| 0 <= i < tables.len() && (#[trigger] tables[i]).due(cut),
    }
}

/// Production's answer is one of them. `group_safe` and `lands` take it from here.
pub fn answers(times: Extent, tables: &[Extent], cut: u64) -> (out: Coverage)
    ensures decided(times, tables@, cut, out.leaving),
{
    let out = decide(times, tables, cut);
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
        landed(h.tables[(#[trigger] group[k]) as int], g.tables[group[k] as int], cut)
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
            assert(landed(h.tables[group[k] as int], g.tables[group[k] as int], cut));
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
pub open spec fn opened(t: Table, next: Table, wrote: Set<nat>, cut: u64) -> bool {
    &&& next.held == t.held
    &&& next.flushed == t.flushed
    &&& forall|p: nat| #[trigger] next.live.contains(p) == (wrote.contains(p) && cut < p)
}

/// `RootAdmission.cold`, by table: what a root claims is in its files, so a cold start from it has every row. A complete
/// root gives this for every table and the batch times. A root over live times gives it for every table, which is why a
/// replay may open over one, and not for the times, which is why no segment goes for it.
pub fn cold(times: Extent, tables: &[Extent], cut: u64, Ghost(h): Ghost<Head>, Ghost(next): Ghost<Head>, Ghost(w): Ghost<Wrote>)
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
    let out = decide(times, tables, cut);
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

proof fn reopened(t: Table, next: Table, wrote: Set<nat>, cut: u64)
    requires kept(t, wrote), !low(t, cut), opened(t, next, wrote, cut),
    ensures kept(next, wrote),
{
    assert forall|p: nat| #[trigger] wrote.contains(p) implies next.live.contains(p) || next.held.contains(p) by {
        if p <= cut && t.live.contains(p) { assert(low(t, cut)); }
    }
}

/// The collector's end of a claim: a keeper's floor at or past its deadline (`rtdb_value::lapse::lapsed`, called by
/// `claim_evidence`, which has no deadline for zero and reads one past the keeper range as its last instant).
pub open spec fn lapsed(expires: nat, floor: int) -> bool {
    expires > 0 && (if expires <= i64::MAX { expires as int } else { i64::MAX as int }) <= floor
}

/// `CheckpointLife.window`: an object that was put and may be published is protected from the check to the end of the
/// margin. `ceiling` is at or above the time of the check, and no keeper's floor passes the present time.
pub fn window<T>(put: Stored<T>, needed: i64, Ghost(ceiling): Ghost<int>, Ghost(margin): Ghost<int>)
    -> (out: Option<Publishable<T>>)
    requires needed as int == ceiling + margin, 0 <= margin,
    ensures
        (out is Some) == outlasts(put.deadline() as nat, needed as int),
        out matches Some(ready) ==> {
            &&& ready.object() == put.object()
            &&& forall|now: int, floor: int| floor <= now <= ceiling + margin ==> !#[trigger] at(put.deadline(), now, floor)
        },
{
    put.outlasting(needed)
}

pub open spec fn at(deadline: u64, now: int, floor: int) -> bool { lapsed(deadline as nat, floor) }

}
