//! What the files through one cut still lack, decided once for the group that writes them, the live rows that leave
//! with them and the root that names them.
//!
//! A flush cut writes one file per table it owes, a `Publish` appends each, the live index then drops what the files
//! hold, and a root claims every row at or below its cut. Each of these asks the same question of the same data: which
//! table has a live row at or below the cut that its files do not reach. [`decide`] answers it for the writer
//! (`rtdb_writer::flush_cut`, `FlushWriter::checkpoint`, `cut_root`) and for every node that replays the log
//! (`HeadState::step`, `Committed::admit_publication`). `HeadState::coverage` projects a head onto its arguments.
//!
//! The batch times are one more table. Their file comes first in the group, so a crash inside it leaves either nothing
//! or a head whose times are in a file. The absorption asks for them again, by their own flushed position, so no group,
//! whatever its order, can drop a time that no file holds.
//!
//! `verification/verus/root_cover` mounts this file. Its laws are Bijection's `RootAdmission` (`rootable_iff`, `flush`,
//! `group_safe`, `lands`) over these functions.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One table at a cut: the oldest row it still holds live, and the position its files reach.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct Extent {
    /// A position at or below every live row, and at or below the cut only if some live row is. None without a row.
    pub oldest: Option<u64>,
    pub flushed: Option<u64>,
}

/// The files a cut owes. The batch times come first, then the tables by their index in the caller's order.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct Group {
    pub times: bool,
    pub tables: Vec<usize>,
}

/// Evidence that no row or batch time through its cut is live and in no file. [`decide`] forms one where none is live at
/// or below the cut, and [`rebuilt`] where every one that is live was found in the root's own files. Which of the rows
/// already in files a root names is not its claim: a filtered fork's root holds the selected ones.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct Covered {
    through: u64,
}

/// Whether a root may claim the cut.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Cover {
    Complete(Covered),
    /// Every row is in a file and a batch time is not. A writer publishes no such root. A replay opens over one, and
    /// lets no segment go for it.
    TimesLive,
    RowsLive,
}

#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct Coverage {
    pub group: Group,
    pub root: Cover,
    /// The rows through the cut may leave the live index, with the batch times through this position.
    pub leaving: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A live row lies at or below the cut.
pub open spec fn lives(oldest: Option<nat>, cut: nat) -> bool {
    match oldest { Some(at) => at <= cut, None => false }
}

/// The files hold every row through the cut.
pub open spec fn reaches(flushed: Option<nat>, cut: nat) -> bool {
    match flushed { Some(at) => cut <= at, None => false }
}

/// The table needs a file at this cut.
pub open spec fn owes(oldest: Option<nat>, flushed: Option<nat>, cut: nat) -> bool {
    lives(oldest, cut) && !reaches(flushed, cut)
}

/// How far the batch times may leave with rows that leave at `cut`.
pub open spec fn timed(flushed: Option<nat>, cut: nat) -> nat {
    match flushed { Some(at) => if at < cut { at } else { cut }, None => 0 }
}

pub open spec fn natural(at: Option<u64>) -> Option<nat> {
    match at { Some(at) => Some(at as nat), None => None }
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

impl Covered {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.cut()))]
    pub fn through(self) -> u64 { self.through }
}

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

/// The group, the root and the absorption at `cut`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.group.times == times.due(cut),
    selects(out.group.tables@, tables@, tables@.len() as int, cut),
    match out.root {
        Cover::Complete(covered) => covered.cut() == cut && !times.live(cut) && clear(tables@, tables@.len() as int, cut),
        Cover::TimesLive => times.live(cut) && clear(tables@, tables@.len() as int, cut),
        Cover::RowsLive => !clear(tables@, tables@.len() as int, cut),
    },
    (out.leaving is Some) == (out.group.tables@.len() == 0),
    out.leaving matches Some(through) ==> through as nat == timed(natural(times.flushed), cut as nat),
))]
pub fn decide(times: Extent, tables: &[Extent], cut: u64) -> Coverage {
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
        Some(match times.flushed { Some(at) => if at < cut { at } else { cut }, None => 0 })
    } else {
        None
    };
    let root = if rows {
        Cover::RowsLive
    } else if live {
        Cover::TimesLive
    } else {
        Cover::Complete(Covered { through: cut })
    };
    Coverage { group: Group { times: live && !times.holds(cut), tables: owed }, root, leaving }
}

/// The oldest live row that a rebuilt file lacks, after one more live row at `at`. `found` says that the file holds it,
/// or that an erase hides it. A row above the cut is not the root's to hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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

/// Whether a root rebuilt from a whole state may claim `cut`. Such a root is written beside a live index that keeps its
/// rows, so each `oldest` here is the oldest live row of that table that its rebuilt file lacks, and `flushed` is None.
/// One missing row or batch time refuses the root (`crate::head::Rewritten`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (!times.due(cut) && forall|i: int| 0 <= i < tables@.len() ==> !(#[trigger] tables@[i]).due(cut)),
    out matches Some(covered) ==> covered.cut() == cut,
))]
pub fn rebuilt(times: Extent, tables: &[Extent], cut: u64) -> Option<Covered> {
    let owed = decide(times, tables, cut).group;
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
        Some(Covered { through: cut })
    } else {
        #[cfg(verus_keep_ghost)]
        proof! { assert(tables@[owed.tables@[0] as int].due(cut)); }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(oldest: Option<u64>, flushed: Option<u64>) -> Extent { Extent { oldest, flushed } }

    #[test]
    fn a_table_without_a_row_at_the_cut_is_skipped_and_its_next_file_starts_where_the_last_ended() {
        let tables = [at(Some(4), Some(3)), at(None, Some(3)), at(Some(9), Some(3))];
        let first = decide(at(Some(4), Some(3)), &tables, 5);
        assert_eq!(first.group, Group { times: true, tables: vec![0] });
        assert_eq!((first.root, first.leaving), (Cover::RowsLive, None));
        let later = decide(at(Some(7), Some(5)), &[at(None, Some(5)), at(Some(8), Some(3)), at(Some(9), Some(3))], 9);
        assert_eq!(later.group, Group { times: true, tables: vec![1, 2] });
    }

    #[test]
    fn an_empty_cut_owes_nothing_and_its_root_is_admitted() {
        let empty = decide(at(None, Some(5)), &[at(None, Some(5)), at(Some(8), None)], 7);
        assert_eq!(empty.group, Group { times: false, tables: Vec::new() });
        assert!(matches!(empty.root, Cover::Complete(covered) if covered.through() == 7));
    }

    #[test]
    fn a_rebuilt_root_is_refused_while_one_live_table_or_batch_time_has_no_file() {
        let (written, missed) = (at(Some(4), Some(5)), at(Some(4), None));
        assert_eq!(rebuilt(at(None, None), &[written, written], 5).map(Covered::through), Some(5));
        assert_eq!(rebuilt(at(None, None), &[written, missed], 5), None, "a table no flush ever wrote");
        assert_eq!(rebuilt(missed, &[written], 5), None, "a batch time no file holds");
        assert_eq!(rebuilt(at(None, None), &[at(Some(6), None)], 5).map(Covered::through), Some(5), "a row above the cut");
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
        let owed = decide(at(Some(4), Some(3)), &[at(None, Some(5))], 5);
        assert_eq!(owed.group, Group { times: true, tables: Vec::new() });
        assert_eq!((owed.root, owed.leaving), (Cover::TimesLive, Some(3)));
        let written = decide(at(Some(4), Some(5)), &[at(None, Some(5))], 5);
        assert_eq!((written.group.times, written.leaving), (false, Some(5)));
        assert_eq!(written.root, Cover::TimesLive, "a time still live is not yet absorbed");
    }

    #[test]
    fn rows_leave_only_with_the_last_table_whatever_order_the_files_land_in() {
        let (held, open) = (at(Some(4), Some(5)), at(Some(4), Some(3)));
        for tables in [[held, open], [open, held]] {
            assert_eq!(decide(held, &tables, 5).leaving, None);
        }
        assert_eq!(decide(held, &[held, held], 5).leaving, Some(5));
        assert_eq!(decide(at(Some(4), None), &[held, held], 5).leaving, Some(0));
    }
}
