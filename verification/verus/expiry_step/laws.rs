// What the deadline index and the `expires` table hold of one row after a record.
//
// Left open: that `derive_write` gives every erased version of the row, that the basis reads under the masks of earlier erases,
// and that the append stages these changes in the record's own reservation. Also that the carrier read lists every version of the
// row in `held` or its end in `kept`, and that the read of a rebuild applies the masks of the row.

use crate::row_ends::{
    EndChange, Ending, ShownEnd, VersionName, end_changes, ends_taken, left, listed, named, stood, takes_up, told,
};
use vstd::prelude::*;

verus! {

/// What an index that held `held` holds once `changes` are staged.
pub open spec fn holds_after(held: Set<i64>, changes: Seq<EndChange>, at: i64) -> bool {
    told(changes, at, true) || (held.contains(at) && !told(changes, at, false))
}

/// LAW: an index that held the ends of the versions that stood holds the ends of the versions that are left, and no other. So no
/// end is lost to the sweep, and none stays for an erased or superseded version.
pub(crate) fn the_index_follows_the_versions(before: &[Ending], after: &[Ending], erased: &[VersionName], held: Ghost<Set<i64>>)
    requires forall|at: i64| #[trigger] held@.contains(at) <==> stood(before@, at),
{
    let changes = end_changes(before, after, erased);
    assert(forall|at: i64| #[trigger] holds_after(held@, changes@, at) <==> left(after@, erased@, at));
}

/// LAW: once a record erased every version of a row, the index holds no end of it, and so does not name its key.
pub(crate) fn an_erased_row_is_not_named(before: &[Ending], after: &[Ending], erased: &[VersionName], held: Ghost<Set<i64>>)
    requires
        forall|at: i64| #[trigger] held@.contains(at) <==> stood(before@, at),
        forall|i: int| 0 <= i < after@.len() ==> named(erased@, (#[trigger] after@[i]).name),
{
    let changes = end_changes(before, after, erased);
    assert(forall|at: i64| !left(after@, erased@, at));
    assert(forall|at: i64| !(#[trigger] holds_after(held@, changes@, at)));
}

/// LAW: an erase takes no end that another version still has, so that version ends on its day.
pub(crate) fn a_shared_end_stays(held: &[Ending], erased: &[VersionName], kept: usize)
    requires kept < held@.len(), !named(erased@, held@[kept as int].name),
{
    let changes = end_changes(held, held, erased);
    let ghost at = held@[kept as int].at;
    assert(left(held@, erased@, at));
    assert(!told(changes@, at, false));
}

/// LAW: an erase of every version of a row takes the entry of each end that one of them had, unless a version keeps it that the
/// erase could not name.
pub(crate) fn an_erase_takes_the_entries_of_its_row(held: &[Ending], kept: &[i64], erased: &[VersionName], at: Ghost<i64>)
    requires
        forall|i: int| 0 <= i < held@.len() ==> named(erased@, (#[trigger] held@[i]).name),
        stood(held@, at@),
        !listed(kept@, at@),
{
    let taken = ends_taken(held, kept, erased);
    assert(!left(held@, erased@, at@));
    assert(listed(taken@, at@));
}

/// LAW: an erase takes no entry whose end a version still has, so the sweep and a first expiry still find that version.
pub(crate) fn an_entry_stays_that_a_version_can_need(held: &[Ending], kept: &[i64], erased: &[VersionName], at: i64)
    requires listed(kept@, at) || left(held@, erased@, at),
{
    let taken = ends_taken(held, kept, erased);
    assert(!listed(taken@, at));
}

/// LAW: a rebuild takes up no entry of a row that shows no version, so an erased row does not come back into the deadline index.
pub(crate) fn a_rebuild_does_not_name_an_erased_row(shown: &[ShownEnd], at: i64)
    requires shown@.len() == 0,
{
    let taken_up = takes_up(shown, at);
    assert(!taken_up);
}

}
