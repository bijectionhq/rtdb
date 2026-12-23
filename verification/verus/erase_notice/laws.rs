// What a feed owes a reader when an erase removes a row (RTDB `Read.EraseNotice`).
use crate::erase_notice::{EraseNotice, ErasedRow, Reader, Remains, erase_notice, read_erased};
use crate::past_restore::{IntervalErase, IntervalErases, PastRestore, goes_untold};
use vstd::prelude::*;

verus! {

/// The reader reads a row with this label. `read` are the labels of a reader of labels.
pub open spec fn sees<L>(reader: Reader, read: Set<L>, label: Option<L>) -> bool {
    match reader {
        Reader::Every => true,
        Reader::Nothing => false,
        Reader::Labels => label matches Some(label) && read.contains(label),
    }
}

/// `remains` is true of an erase that removed a row with `label`, and `named` are the labels that its commit recorded.
pub open spec fn tells_truly<L>(remains: Remains, read: Set<L>, label: Option<L>, named: Set<L>) -> bool {
    match remains {
        Remains::Place(reads) => label matches Some(label) && reads == read.contains(label),
        Remains::Recorded(names) => {
            &&& label matches Some(label) ==> named.contains(label)
            &&& names == (exists|one: L| #[trigger] named.contains(one) && read.contains(one))
        },
        Remains::Unknown => true,
    }
}

/// Whoever read a row that an erase takes is told: the feed shows the erase or ends, and an answer ends.
pub fn who_read_the_row_is_told<L>(
    reader: Reader, remains: Remains, named: bool, Ghost(read): Ghost<Set<L>>, Ghost(label): Ghost<Option<L>>, Ghost(labels): Ghost<Set<L>>,
)
    requires tells_truly(remains, read, label, labels), sees(reader, read, label),
{
    let (reads, may_read) = read_erased(reader, remains);
    let notice = erase_notice(ErasedRow { reads, may_read, starts_empty: false, named });
    assert(!(notice is Pass));
}

/// A reader of none of the labels that the erase took is told nothing, wherever the erase left its labels.
pub fn who_reads_no_erased_label_learns_nothing<L>(
    remains: Remains, starts_empty: bool, named: bool, Ghost(read): Ghost<Set<L>>, Ghost(label): Ghost<Option<L>>, Ghost(labels): Ghost<Set<L>>,
)
    requires
        tells_truly(remains, read, label, labels), !(remains is Unknown),
        label matches Some(label) ==> !read.contains(label),
        forall|one: L| #[trigger] labels.contains(one) ==> !read.contains(one),
{
    let (reads, may_read) = read_erased(Reader::Labels, remains);
    let notice = erase_notice(ErasedRow { reads, may_read, starts_empty, named });
    assert(notice is Pass);
}

/// A reader who may hold the row is shown the erase or ended, never passed.
pub fn a_reader_who_may_hold_the_row_is_told(reads: bool, may_read: bool, named: bool)
    requires reads || may_read,
{
    let notice = erase_notice(ErasedRow { reads, may_read, starts_empty: false, named });
    assert(!(notice is Pass));
}

/// A reader who never could read the row is told nothing, whatever the feed could name.
pub fn a_reader_who_never_could_read_the_row_learns_nothing(starts_empty: bool, named: bool) {
    let notice = erase_notice(ErasedRow { reads: false, may_read: false, starts_empty, named });
    assert(notice is Pass);
}

/// A reader from before the first commit holds nothing, so its feed goes on.
pub fn a_reader_from_genesis_is_never_ended(reads: bool, may_read: bool, named: bool) {
    let notice = erase_notice(ErasedRow { reads, may_read, starts_empty: true, named });
    assert(!(notice is End));
}

/// A row is put, a cursor at the cap holds it, an erase removes it and a restore to the cap undoes the batch of the erase.
/// The reader gets no marker, so it rebuilds.
pub fn no_reader_passes_a_restore_over_an_erase_it_may_hold(
    erases: &IntervalErases, Ghost(i): Ghost<int>,
)
    requires
        0 <= i < erases.list().len(),
        erases.ends().0 < erases.list()[i].at <= erases.ends().1,
        erases.list()[i].reads || erases.list()[i].may_read,
{
    let past = PastRestore::new(false, erases);
    proof { assert(goes_untold(erases.list()[i], erases.ends().0, erases.ends().1, false)); }
    assert(past is None);
}

/// Two restores to one cap: the newest marker is the one the reader gets, and the erases below the older one count too.
pub fn a_second_restore_hides_no_erase_under_the_first(
    first: u64, erases: &IntervalErases, Ghost(i): Ghost<int>,
)
    requires
        0 <= i < erases.list().len(),
        erases.ends().0 < erases.list()[i].at <= first,
        first < erases.ends().1,
        erases.list()[i].reads || erases.list()[i].may_read,
{
    let past = PastRestore::new(false, erases);
    proof { assert(goes_untold(erases.list()[i], erases.ends().0, erases.ends().1, false)); }
    assert(past is None);
}

/// A reader who never could read the erased rows passes the restore as if they had not existed.
pub fn a_stranger_passes_the_restore(starts_empty: bool, erases: &IntervalErases)
    requires forall|i: int| 0 <= i < erases.list().len()
        ==> !(#[trigger] erases.list()[i]).reads && !erases.list()[i].may_read,
{
    let past = PastRestore::new(starts_empty, erases);
    assert(past is Some);
}

/// A reader from before the first commit holds nothing.
pub fn a_reader_from_genesis_passes_the_restore(erases: &IntervalErases) {
    let past = PastRestore::new(true, erases);
    assert(past is Some);
}

/// The marker names the ends of the interval whose erases were judged, and no others.
pub fn the_marker_names_the_judged_interval(cap: u64, at: u64, starts_empty: bool, erases: Vec<IntervalErase>) {
    let whole = IntervalErases::whole(cap, at, erases);
    if let Some(past) = PastRestore::new(starts_empty, &whole) {
        let (named_cap, named_at) = (past.cap(), past.at());
        assert(named_cap == cap && named_at == at);
    }
}

/// A reader at the cap gets a marker from the judged erases alone.
pub fn a_reader_at_the_cap_is_never_inside(cap: u64, at: u64) {
    let past = PastRestore::inside(cap, cap, at);
    assert(past is None);
}

}
