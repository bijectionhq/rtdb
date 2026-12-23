// What the drops of a table's column sketches leave behind (`rtdb_catalog` `TableCatalog::sketch_drops`).
use crate::sketch_drop::{covered_through, holds_undone, must_drop};
use vstd::prelude::*;

verus! {

/// Dropping for an erase clears the need for it, and for every erase no later than it.
pub fn a_drop_clears_its_erase(dropped: Option<i64>, erase: i64, earlier: i64)
    requires earlier <= erase,
{
    let through = covered_through(dropped, erase);
    let again = must_drop(Some(through), erase);
    let older = must_drop(Some(through), earlier);
    assert(!again && !older);
}

/// A later drop through an older time uncovers no erase that an earlier drop covered.
pub fn no_drop_uncovers_an_erase(last: i64, through: i64, erase: i64) {
    let covered = !must_drop(Some(last), erase);
    let next = covered_through(Some(last), through);
    let still = !must_drop(Some(next), erase);
    assert(covered ==> still);
}

/// A drop after the marker of a restore clears the versions that it undid. One before the marker does not, nor does none.
pub fn one_drop_after_a_restore_is_enough(marker: u64, before: u64, after: u64)
    requires before <= marker < after,
{
    let cleared = holds_undone(Some(after), Some(marker));
    let early = holds_undone(Some(before), Some(marker));
    let never = holds_undone(None, Some(marker));
    let whole = holds_undone(None, None);
    assert(!cleared && early && never && !whole);
}

/// A table that never dropped its sketches needs the drop for any erase, however early its time.
pub fn a_first_erase_always_drops(erase: i64) {
    let needed = must_drop(None, erase);
    assert(needed);
}

}
