// What the drops of a table's column sketches leave behind (`rtdb_catalog` `TableCatalog::sketch_drops`).
use crate::sketch_drop::{covered_through, must_drop};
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

/// A table that never dropped its sketches needs the drop for any erase, however early its time.
pub fn a_first_erase_always_drops(erase: i64) {
    let needed = must_drop(None, erase);
    assert(needed);
}

}
