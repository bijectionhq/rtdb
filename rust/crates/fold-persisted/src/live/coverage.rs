//! What the files through one cut still lack, decided once for the group that writes them, the live rows that leave
//! with them and the root that names them.
//!
//! A flush cut writes one file per table it owes, a `Publish` appends each, the live index then drops what the files
//! hold, and a root claims every row at or below its cut. Each of these asks the same question of the same data: which
//! table has a live row at or below the cut that its files do not reach. [`decide`] answers it for the writer
//! (`rtdb_writer::flush_cut`, `FlushWriter::checkpoint`, `cut_root`) and for every node that replays the log
//! (`HeadState::step`, `Committed::admit_publication`). `HeadState::coverage` projects a head onto its arguments.
//!
//! A row leaves the live index with the file record of its own table: [`table_leaving`] forms a [`TableLeaving`], and
//! `LiveIndex::leave_table` takes it. So no version of a table is live and in a file at once, also where a writer stopped
//! between two records of a group, and a later cut writes no version again. The batch times, the clock and what a segment
//! holds besides rows leave once: [`decide`] forms a [`Leaving`] when no table owes a file, and `LiveIndex::leave` takes it.
//! What both rest on is the catalog of the head, whose flushed positions only a file record moves. The writer appends
//! such a record only from `KeptRows`, the evidence that the file holds every frozen row. A node that replays the log has
//! the record and no such value, so it asks the same question of the same catalog.
//!
//! The batch times are one more table. Their file comes first in the group, so a crash inside it leaves either nothing
//! or a head whose times are in a file. The absorption asks for them again, by their own flushed position, so no group,
//! whatever its order, can drop a time that no file holds.
//!
//! `verification/verus/root_cover` mounts this file. Its laws are Bijection's `RootAdmission` (`rootable_iff`, `flush`,
//! `group_safe`, `lands`) over these functions.

#![allow(unexpected_cfgs)]

use rtdb_value::coord::DatabaseId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One table at a cut: the oldest row it still holds live, and the position its files reach.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Extent {
    /// A position at or below every live row, and at or below the cut only if some live row is. None without a row.
    pub oldest: Option<u64>,
    pub flushed: Option<u64>,
}

/// The files a cut owes. The batch times come first, then the tables by their index in the caller's order.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Group {
    pub times: bool,
    pub tables: Vec<usize>,
}

/// Evidence that no row or batch time through its cut is live and in no file. [`decide`] forms one where none is live at
/// or below the cut, and [`rebuilt`] where every one that is live was found in the root's own files. Which of the rows
/// already in files a root names is not its claim: a filtered fork's root holds the selected ones.
///
/// It names the database of the head it was decided on, because the cut is a version of that database's line. It stays
/// true, because later records lie above the cut, so it is `Copy`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Covered {
    database: DatabaseId,
    through: u64,
}

/// Whether a root may claim the cut.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Cover {
    Complete(Covered),
    /// Every row is in a file and a batch time is not. A writer publishes no such root. A replay opens over one, and
    /// lets no segment go for it.
    TimesLive,
    RowsLive,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Coverage {
    pub group: Group,
    pub root: Cover,
    pub leaving: Option<Leaving>,
}

/// Evidence that the rows through its cut may leave the live index: every table that has one there has it in a file, and
/// files hold the batch times through `timed`. Only [`decide`] forms one. The step that drops the rows takes it, and it
/// has no copy, because a later record can add a row that no file holds. It names the database of the head it was decided
/// on, because the cut is a version of that database's line.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Leaving {
    database: DatabaseId,
    through: u64,
    timed: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A live row lies at or below the cut.
// lean-link: root_cover = RTDB.System.Compose.CutCoverage.liveThrough
pub open spec fn lives(oldest: Option<nat>, cut: nat) -> bool {
    match oldest { Some(at) => at <= cut, None => false }
}

/// The files hold every row through the cut.
// lean-link: root_cover = RTDB.System.Compose.CutCoverage.reachesCut
pub open spec fn reaches(flushed: Option<nat>, cut: nat) -> bool {
    match flushed { Some(at) => cut <= at, None => false }
}

/// The table needs a file at this cut.
// lean-link: root_cover = RTDB.System.Compose.CutCoverage.needsFile
pub open spec fn owes(oldest: Option<nat>, flushed: Option<nat>, cut: nat) -> bool {
    lives(oldest, cut) && !reaches(flushed, cut)
}

/// How far the batch times may leave with rows that leave at `cut`.
// lean-link: root_cover = RTDB.System.Compose.CutCoverage.timesLeave
pub open spec fn timed_spec(flushed: Option<nat>, cut: nat) -> nat {
    match flushed { Some(at) => if at < cut { at } else { cut }, None => 0 }
}

pub open spec fn natural(at: Option<u64>) -> Option<nat> {
    match at { Some(at) => Some(at as nat), None => None }
}

// lean-link: root_cover = RTDB.System.Compose.CutCoverage.rebuildGap
pub open spec fn rebuild_gap_spec(first: nat, report: Option<Option<nat>>) -> Option<nat> {
    match report { Some(gap) => gap, None => Some(first) }
}

// lean-link: root_cover = RTDB.System.Compose.CutCoverage.recordLoss
pub open spec fn lacking_spec(prior: Option<nat>, pos: nat, cut: nat, found: bool) -> Option<nat> {
    if pos <= cut && !found {
        Some(match prior { Some(earlier) => if earlier < pos { earlier } else { pos }, None => pos })
    } else {
        prior
    }
}

impl Extent {
    pub open spec fn live(self, cut: u64) -> bool { lives(natural(self.oldest), cut as nat) }

    pub open spec fn reached(self, cut: u64) -> bool { reaches(natural(self.flushed), cut as nat) }

    pub open spec fn due(self, cut: u64) -> bool {
        owes(natural(self.oldest), natural(self.flushed), cut as nat)
    }
}

/// `group` lists exactly the tables below `upto` that need a file, each once and in order.
pub open spec fn selects(group: Seq<usize>, tables: Seq<Extent>, upto: int, cut: u64) -> bool {
    &&& forall|k: int| 0 <= k < group.len() ==>
        (#[trigger] group[k]) < upto && tables[group[k] as int].due(cut)
    &&& forall|j: int, k: int| 0 <= j < k < group.len() ==> (#[trigger] group[j]) < (#[trigger] group[k])
    &&& forall|i: int| 0 <= i < upto && (#[trigger] tables[i]).due(cut) ==>
        exists|k: int| 0 <= k < group.len() && (#[trigger] group[k]) as int == i
}

/// No table below `upto` has a live row at or below the cut.
pub open spec fn clear(tables: Seq<Extent>, upto: int, cut: u64) -> bool {
    forall|i: int| 0 <= i < upto ==> !(#[trigger] tables[i]).live(cut)
}

impl Covered {
    pub closed spec fn cut(self) -> u64 { self.through }

    pub closed spec fn owner(self) -> DatabaseId { self.database }
}

impl Leaving {
    pub closed spec fn owner(self) -> DatabaseId { self.database }

    pub closed spec fn cut(self) -> u64 { self.through }

    pub closed spec fn times(self) -> u64 { self.timed }
}

/// A segment holds rows from its first position to its last. One without a row has no positions.
pub type Span = Option<(u64, u64)>;

pub type SpanOf<S> = spec_fn(S) -> Option<(u64, u64)>;

/// The segment lies on one side of the cut.
pub open spec fn aside(span: Span, cut: u64) -> bool {
    match span { Some((first, last)) => !(first <= cut < last), None => true }
}

/// The segment lies above the cut, or has no row.
pub open spec fn above(span: Span, cut: u64) -> bool {
    match span { Some((first, _)) => cut < first, None => true }
}

proof fn selected(before: Seq<usize>, tables: Seq<Extent>, i: usize, cut: u64)
    requires
        i < tables.len(),
        selects(before, tables, i as int, cut),
        tables[i as int].due(cut),
    ensures selects(before.push(i), tables, i + 1, cut),
{
    let after = before.push(i);
    assert forall|j: int| 0 <= j < i + 1 && (#[trigger] tables[j]).due(cut) implies
        exists|k: int| 0 <= k < after.len() && (#[trigger] after[k]) as int == j by {
        if j == i {
            assert(after[before.len() as int] as int == j);
        } else {
            let k = choose|k: int| 0 <= k < before.len() && (#[trigger] before[k]) as int == j;
            assert(after[k] as int == j);
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Covered {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.cut()))]
    pub fn through(self) -> u64 { self.through }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.owner()))]
    pub fn database(self) -> DatabaseId { self.database }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Leaving {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.owner()))]
    pub fn database(&self) -> DatabaseId { self.database }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.cut()))]
    pub fn through(&self) -> u64 { self.through }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.times()))]
    pub fn timed(&self) -> u64 { self.timed }

    /// A cut that no catalog of any database was asked about, for a test that publishes no file.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn unpublished(through: u64) -> Self { Self { database: DatabaseId([0; 16]), through, timed: through } }

    /// Which segments stay: those above the cut. A segment that the cut would split refuses the step, since the rows above
    /// the cut are in no file.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        with Ghost(span_of): Ghost<SpanOf<S>>
        requires
            forall|segment: &S| #[trigger] span.requires((segment,)),
            forall|segment: &S, found: Option<(u64, u64)>| #[trigger] span.ensures((segment,), found)
                ==> found == span_of(*segment),
        ensures match out {
            Some(stays) => stays@.len() == segments@.len()
                && forall|i: int| 0 <= i < segments@.len() ==> aside(span_of(#[trigger] segments@[i]), self.cut())
                    && stays@[i] == above(span_of(segments@[i]), self.cut()),
            None => exists|i: int| 0 <= i < segments@.len() && !aside(span_of(#[trigger] segments@[i]), self.cut()),
        },
    ))]
    pub fn stays<S, F: Fn(&S) -> Option<(u64, u64)>>(&self, segments: &[S], span: F) -> Option<Vec<bool>> {
        #[cfg_attr(verus_keep_ghost, verus_spec(with Ghost(span_of)))]
        let stays = beyond(self.through, segments, span);
        stays
    }
}

/// Evidence that the rows of one table through its cut may leave the live index: the table's own files hold them. Only
/// [`table_leaving`] forms one, at the file record of that table, so between two records no version of a table is both live
/// and in a file. The other tables of the cut, the batch times and the clock wait for [`Leaving`].
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct TableLeaving {
    database: DatabaseId,
    through: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
impl TableLeaving {
    pub closed spec fn owner(self) -> DatabaseId { self.database }
    pub closed spec fn cut(self) -> u64 { self.through }
}
}

/// Whether the rows of a table through `cut` leave: its files, which reach `flushed`, hold them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == reaches(natural(flushed), cut as nat),
    out matches Some(leaving) ==> leaving.owner() == database && leaving.cut() == cut,
))]
pub fn table_leaving(database: DatabaseId, flushed: Option<u64>, cut: u64) -> Option<TableLeaving> {
    match flushed {
        Some(at) if cut <= at => Some(TableLeaving { database, through: cut }),
        _ => None,
    }
}

/// Whether a version at `at` is in no file of its table, whose files reach `flushed`. A flush writes only such versions, so
/// one that stays live beside its file, as a batch time does until its group landed, is not written a second time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !reaches(natural(flushed), at as nat)))]
pub fn unfiled(at: u64, flushed: Option<u64>) -> bool {
    match flushed { Some(reached) => reached < at, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TableLeaving {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.owner()))]
    pub fn database(&self) -> DatabaseId { self.database }

    /// Which segments keep the table's rows: those above the cut. `span` answers None for a segment that holds none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        with Ghost(span_of): Ghost<SpanOf<S>>
        requires
            forall|segment: &S| #[trigger] span.requires((segment,)),
            forall|segment: &S, found: Option<(u64, u64)>| #[trigger] span.ensures((segment,), found)
                ==> found == span_of(*segment),
        ensures match out {
            Some(stays) => stays@.len() == segments@.len()
                && forall|i: int| 0 <= i < segments@.len() ==> aside(span_of(#[trigger] segments@[i]), self.cut())
                    && stays@[i] == above(span_of(segments@[i]), self.cut()),
            None => exists|i: int| 0 <= i < segments@.len() && !aside(span_of(#[trigger] segments@[i]), self.cut()),
        },
    ))]
    pub fn stays<S, F: Fn(&S) -> Option<(u64, u64)>>(&self, segments: &[S], span: F) -> Option<Vec<bool>> {
        #[cfg_attr(verus_keep_ghost, verus_spec(with Ghost(span_of)))]
        let stays = beyond(self.through, segments, span);
        stays
    }
}

/// Which segments lie above `cut`, or nothing where the cut splits one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(span_of): Ghost<SpanOf<S>>
    requires
        forall|segment: &S| #[trigger] span.requires((segment,)),
        forall|segment: &S, found: Option<(u64, u64)>| #[trigger] span.ensures((segment,), found)
            ==> found == span_of(*segment),
    ensures match out {
        Some(stays) => stays@.len() == segments@.len()
            && forall|i: int| 0 <= i < segments@.len() ==> aside(span_of(#[trigger] segments@[i]), cut)
                && stays@[i] == above(span_of(segments@[i]), cut),
        None => exists|i: int| 0 <= i < segments@.len() && !aside(span_of(#[trigger] segments@[i]), cut),
    },
))]
fn beyond<S, F: Fn(&S) -> Option<(u64, u64)>>(cut: u64, segments: &[S], span: F) -> Option<Vec<bool>> {
    let mut stays: Vec<bool> = Vec::new();
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= segments@.len(), stays@.len() == i,
            forall|segment: &S| #[trigger] span.requires((segment,)),
            forall|segment: &S, found: Option<(u64, u64)>| #[trigger] span.ensures((segment,), found)
                ==> found == span_of(*segment),
            forall|k: int| 0 <= k < i ==> aside(span_of(#[trigger] segments@[k]), cut)
                && stays@[k] == above(span_of(segments@[k]), cut),
        decreases segments@.len() - i,
    ))]
    while i < segments.len() {
        let found = span(&segments[i]);
        #[cfg(verus_keep_ghost)]
        proof! { assert(found == span_of(segments@[i as int])); }
        let stay = match found {
            Some((first, last)) => {
                if first <= cut && cut < last {
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(!aside(span_of(segments@[i as int]), cut)); }
                    return None;
                }
                cut < first
            }
            None => true,
        };
        stays.push(stay);
        i += 1;
    }
    Some(stays)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Extent {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.live(cut)))]
    fn has_row(self, cut: u64) -> bool {
        match self.oldest { Some(at) => at <= cut, None => false }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.reached(cut)))]
    fn holds(self, cut: u64) -> bool {
        match self.flushed { Some(at) => cut <= at, None => false }
    }
}

/// The group, the root and the absorption at `cut` of a head of `database`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.group.times == times.due(cut),
    selects(out.group.tables@, tables@, tables@.len() as int, cut),
    match out.root {
        Cover::Complete(covered) => covered.owner() == database && covered.cut() == cut && !times.live(cut) && clear(tables@, tables@.len() as int, cut),
        Cover::TimesLive => times.live(cut) && clear(tables@, tables@.len() as int, cut),
        Cover::RowsLive => !clear(tables@, tables@.len() as int, cut),
    },
    (out.leaving is Some) == (out.group.tables@.len() == 0),
    out.leaving matches Some(leaving) ==> leaving.owner() == database && leaving.cut() == cut
        && leaving.times() as nat == timed_spec(natural(times.flushed), cut as nat),
))]
pub fn decide(database: DatabaseId, times: Extent, tables: &[Extent], cut: u64) -> Coverage {
    let mut owed: Vec<usize> = Vec::new();
    let mut rows = false;
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= tables@.len(),
            selects(owed@, tables@, i as int, cut),
            rows == !clear(tables@, i as int, cut),
        decreases tables@.len() - i,
    ))]
    while i < tables.len() {
        let table = tables[i];
        if table.has_row(cut) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(tables@[i as int].live(cut)); }
            rows = true;
            if !table.holds(cut) {
                #[cfg(verus_keep_ghost)]
                proof! { selected(owed@, tables@, i, cut); }
                owed.push(i);
            }
        }
        i += 1;
    }
    let live = times.has_row(cut);
    let leaving = if owed.is_empty() {
        let timed = match times.flushed { Some(at) => if at < cut { at } else { cut }, None => 0 };
        Some(Leaving { database, through: cut, timed })
    } else {
        None
    };
    let root = if rows {
        Cover::RowsLive
    } else if live {
        Cover::TimesLive
    } else {
        Cover::Complete(Covered { database, through: cut })
    };
    Coverage { group: Group { times: live && !times.holds(cut), tables: owed }, root, leaving }
}

/// An unwritten table still owes every live row. A completed walk may instead report no loss.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    natural(out) == rebuild_gap_spec(first as nat, match report {
        Some(missing) => Some(natural(missing)), None => None,
    }),
))]
pub(crate) fn rebuild_gap(first: u64, report: Option<Option<u64>>) -> Option<u64> {
    match report { Some(missing) => missing, None => Some(first) }
}

/// A missing or negative position is owed even at the zero cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 as int == (match transaction { Some(raw) => if raw > 0 { raw as int } else { 0int }, None => 0int }),
    out.1 == (out.0 <= cut),
))]
pub(crate) fn rebuild_row(transaction: Option<i64>, cut: u64) -> (u64, bool) {
    let pos = match transaction { Some(raw) if raw > 0 => raw as u64, _ => 0 };
    (pos, pos <= cut)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held as int == rows as int)))]
pub(crate) fn rebuild_count(held: i64, rows: u32) -> bool {
    held == rows as i64
}

/// The oldest live row that a rebuilt file lacks, after one more live row at `at`. `found` says that the file holds it,
/// or that an erase hides it. A row above the cut is not the root's to hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    natural(out) == lacking_spec(natural(oldest), at as nat, cut as nat, found),
    out == (if at <= cut && !found {
        Some(match oldest { Some(held) => if held < at { held } else { at }, None => at })
    } else {
        oldest
    }),
))]
pub fn lacking(oldest: Option<u64>, at: u64, cut: u64, found: bool) -> Option<u64> {
    if at <= cut && !found {
        Some(match oldest { Some(held) => if held < at { held } else { at }, None => at })
    } else {
        oldest
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// A row that the root owes and its rebuilt file lacks.
pub open spec fn is_lost(row: (u64, bool), cut: u64) -> bool { row.0 <= cut && !row.1 }

/// `row` said of the row at `index` that it is lost, and that it is of `at`.
pub open spec fn told_lost<E, R: Fn(usize) -> Result<(u64, bool), E>>(row: R, index: usize, cut: u64, at: u64) -> bool {
    at <= cut && call_ensures(row, (index,), Ok::<(u64, bool), E>((at, false)))
}

/// What `row` said of the row at `index` is met by `last`: it is not lost, or it is no older.
pub open spec fn met<E, R: Fn(usize) -> Result<(u64, bool), E>>(row: R, index: usize, cut: u64, last: Option<u64>) -> bool {
    exists|said: (u64, bool)| #[trigger] call_ensures(row, (index,), Ok::<(u64, bool), E>(said))
        && (is_lost(said, cut) ==> last is Some && last->0 <= said.0)
}

}

/// The oldest live row that a rebuilt file lacks, after `count` more live rows. `row` says of each its position, and whether
/// the file holds it or an erase hides it. The first refusal ends the walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|index: usize| index < count ==> #[trigger] call_requires(row, (index,)),
    ensures
        out matches Ok(last) ==> (oldest is Some ==> last is Some && last->0 <= oldest->0),
        out matches Ok(last) ==> (last is Some ==> (last == oldest
            || exists|index: usize| index < count && #[trigger] told_lost(row, index, cut, last->0))),
        out matches Ok(last) ==> (forall|index: usize| index < count ==> #[trigger] met(row, index, cut, last)),
        out matches Err(refused) ==> (exists|index: usize| index < count
            && #[trigger] call_ensures(row, (index,), Err::<(u64, bool), E>(refused))),
))]
pub fn oldest_lost<E, R: Fn(usize) -> Result<(u64, bool), E>>(count: usize, oldest: Option<u64>, cut: u64, row: R) -> Result<Option<u64>, E> {
    let mut last = oldest;
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= count,
            forall|index: usize| index < count ==> #[trigger] call_requires(row, (index,)),
            oldest is Some ==> last is Some && last->0 <= oldest->0,
            last is Some ==> (last == oldest || exists|index: usize| index < next && #[trigger] told_lost(row, index, cut, last->0)),
            forall|index: usize| index < next ==> #[trigger] met(row, index, cut, last),
        decreases count - next,
    ))]
    while next < count {
        let said = match row(next) {
            Ok(said) => said,
            Err(refused) => {
                let res: Result<Option<u64>, E> = Err(refused);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(call_ensures(row, (next,), Err::<(u64, bool), E>(res->Err_0)));
                    assert(res matches Err(e) ==> exists|index: usize| index < count
                        && #[trigger] call_ensures(row, (index,), Err::<(u64, bool), E>(e)));
                }
                return res;
            }
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = last; }
        last = lacking(last, said.0, cut, said.1);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(call_ensures(row, (next,), Ok::<(u64, bool), E>(said)));
            if last != before {
                assert(said == (said.0, false));
                assert(last == Some(said.0));
                assert(told_lost(row, next, cut, last->0));
            }
            assert forall|index: usize| index < next + 1 implies #[trigger] met(row, index, cut, last) by {
                if index < next {
                    assert(met(row, index, cut, before));
                    let held = choose|held: (u64, bool)| #[trigger] call_ensures(row, (index,), Ok::<(u64, bool), E>(held))
                        && (is_lost(held, cut) ==> before is Some && before->0 <= held.0);
                    assert(call_ensures(row, (index,), Ok::<(u64, bool), E>(held)));
                } else {
                    assert(index == next);
                }
            }
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if last is Some && last != oldest {
            let idx = choose|index: usize| index < count && #[trigger] told_lost(row, index, cut, last->0);
            assert(told_lost(row, idx, cut, last->0));
        }
    }
    Ok(last)
}

/// Whether a root rebuilt from a whole state may claim `cut`. Such a root is written beside a live index that keeps its
/// rows, so each `oldest` here is the oldest live row of that table that its rebuilt file lacks, and `flushed` is None.
/// One missing row or batch time refuses the root (`crate::head::Rewritten`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (!times.due(cut) && forall|i: int| 0 <= i < tables@.len() ==> !(#[trigger] tables@[i]).due(cut)),
    out matches Some(covered) ==> covered.owner() == database && covered.cut() == cut,
))]
pub fn rebuilt(database: DatabaseId, times: Extent, tables: &[Extent], cut: u64) -> Option<Covered> {
    let owed = decide(database, times, tables, cut).group;
    if owed.times { return None; }
    if owed.tables.is_empty() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < tables@.len() implies !(#[trigger] tables@[i]).due(cut) by {
                if tables@[i].due(cut) {
                    let k = choose|k: int| 0 <= k < owed.tables@.len() && (#[trigger] owed.tables@[k]) as int == i;
                    assert(0 <= k < owed.tables@.len());
                }
            }
        }
        Some(Covered { database, through: cut })
    } else {
        #[cfg(verus_keep_ghost)]
        proof! { assert(tables@[owed.tables@[0] as int].due(cut)); }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OWN: DatabaseId = DatabaseId([1; 16]);

    fn at(oldest: Option<u64>, flushed: Option<u64>) -> Extent { Extent { oldest, flushed } }

    #[test]
    fn a_completed_rebuild_can_clear_a_gap_but_an_unwritten_table_cannot() {
        assert_eq!(rebuild_gap(2, None), Some(2));
        assert_eq!(rebuild_gap(2, Some(None)), None);
        assert_eq!(rebuild_gap(2, Some(Some(7))), Some(7));
        for raw in [None, Some(i64::MIN), Some(0)] {
            assert_eq!(rebuild_row(raw, 0), (0, true));
        }
        assert_eq!(rebuild_row(Some(7), 7), (7, true));
        assert_eq!(rebuild_row(Some(8), 7), (8, false));
        assert!(!rebuild_count(-1, u32::MAX));
        assert!(rebuild_count(i64::from(u32::MAX), u32::MAX));
    }

    #[test]
    fn a_table_without_a_row_at_the_cut_is_skipped_and_its_next_file_starts_where_the_last_ended() {
        let tables = [at(Some(4), Some(3)), at(None, Some(3)), at(Some(9), Some(3))];
        let first = decide(OWN, at(Some(4), Some(3)), &tables, 5);
        assert_eq!(first.group, Group { times: true, tables: vec![0] });
        assert_eq!((first.root, first.leaving), (Cover::RowsLive, None));
        let later = decide(OWN, at(Some(7), Some(5)), &[at(None, Some(5)), at(Some(8), Some(3)), at(Some(9), Some(3))], 9);
        assert_eq!(later.group, Group { times: true, tables: vec![1, 2] });
    }

    #[test]
    fn an_empty_cut_owes_nothing_and_its_root_is_admitted() {
        let empty = decide(OWN, at(None, Some(5)), &[at(None, Some(5)), at(Some(8), None)], 7);
        assert_eq!(empty.group, Group { times: false, tables: Vec::new() });
        assert!(matches!(empty.root, Cover::Complete(covered) if (covered.database(), covered.through()) == (OWN, 7)));
    }

    #[test]
    fn a_rebuilt_root_is_refused_while_one_live_table_or_batch_time_has_no_file() {
        let (written, missed) = (at(Some(4), Some(5)), at(Some(4), None));
        assert_eq!(rebuilt(OWN, at(None, None), &[written, written], 5).map(Covered::through), Some(5));
        assert_eq!(rebuilt(OWN, at(None, None), &[written, missed], 5), None, "a table no flush ever wrote");
        assert_eq!(rebuilt(OWN, missed, &[written], 5), None, "a batch time no file holds");
        assert_eq!(rebuilt(OWN, at(None, None), &[at(Some(6), None)], 5).map(Covered::through), Some(5), "a row above the cut");
    }

    #[test]
    fn a_table_leaves_when_its_own_files_reach_the_cut_and_no_later_cut_writes_it_again() {
        assert_eq!(table_leaving(OWN, None, 5), None);
        assert_eq!(table_leaving(OWN, Some(4), 5), None);
        for flushed in [5, 6] {
            let leaving = table_leaving(OWN, Some(flushed), 5).unwrap();
            assert_eq!(leaving.database(), OWN);
            assert_eq!(leaving.stays(&[Some((3, 5)), Some((6, 9)), None], |span| *span), Some(vec![false, true, true]));
            assert_eq!(leaving.stays(&[Some((3, 6))], |span| *span), None, "a segment on both sides of the cut");
        }
        assert_eq!([4, 5, 6].map(|at| unfiled(at, Some(5))), [false, false, true]);
        assert!(unfiled(1, None));
    }

    #[test]
    fn a_missing_row_is_the_oldest_live_one_at_or_below_the_cut_that_was_not_found() {
        let rows = [(6, true), (4, false), (3, false), (2, true), (9, false)];
        assert_eq!(rows.iter().fold(None, |oldest, &(at, found)| lacking(oldest, at, 5, found)), Some(3));
        assert_eq!(rows.iter().fold(None, |oldest, &(at, found)| lacking(oldest, at, 2, found)), None);
        assert_eq!(lacking(None, 5, 5, false), Some(5), "a row at the cut");
    }

    #[test]
    fn a_cut_with_no_row_still_owes_the_batch_times_an_earlier_group_left() {
        let owed = decide(OWN, at(Some(4), Some(3)), &[at(None, Some(5))], 5);
        assert_eq!(owed.group, Group { times: true, tables: Vec::new() });
        assert_eq!((owed.root, owed.leaving), (Cover::TimesLive, Some(Leaving { database: OWN, through: 5, timed: 3 })));
        let written = decide(OWN, at(Some(4), Some(5)), &[at(None, Some(5))], 5);
        assert_eq!((written.group.times, written.leaving), (false, Some(Leaving { database: OWN, through: 5, timed: 5 })));
        assert_eq!(written.root, Cover::TimesLive, "a time still live is not yet absorbed");
    }

    #[test]
    fn rows_leave_only_with_the_last_table_whatever_order_the_files_land_in() {
        let (held, open) = (at(Some(4), Some(5)), at(Some(4), Some(3)));
        for tables in [[held, open], [open, held]] {
            assert_eq!(decide(OWN, held, &tables, 5).leaving, None);
        }
        assert_eq!(decide(OWN, held, &[held, held], 5).leaving, Some(Leaving { database: OWN, through: 5, timed: 5 }));
        assert_eq!(decide(OWN, at(Some(4), None), &[held, held], 5).leaving, Some(Leaving { database: OWN, through: 5, timed: 0 }));
    }

    #[test]
    fn a_segment_goes_whole_or_refuses_the_step() {
        let leaving = decide(OWN, at(None, None), &[at(Some(4), Some(5))], 5).leaving.unwrap();
        let spans = |spans: &[Option<(u64, u64)>]| leaving.stays(spans, |span| *span);
        assert_eq!(spans(&[Some((3, 5)), Some((6, 9)), None]), Some(vec![false, true, true]));
        assert_eq!(spans(&[Some((3, 5)), Some((5, 6))]), None, "a row above the cut would go with it");
        assert_eq!(spans(&[]), Some(vec![]));
    }
}
