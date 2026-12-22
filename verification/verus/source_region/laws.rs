// An erase of a family imported from a lost region is never purged by what this storage domain destroyed
// (RTDB `Erase.ReplacedRegion`).
use crate::source_region::{PurgeStanding, purge_standing};
use vstd::prelude::*;

verus! {

/// SOURCE-REGION-1: no settlement of this storage domain purges an erase of an imported family.
fn an_imported_family_is_never_purged_here(settled_here: bool) {
    let out = purge_standing(settled_here, true);
    assert(!(out is Purged));
}

/// SOURCE-REGION-2: the lost region is named only once nothing is owed here.
fn a_region_is_named_only_after_everything_here_settled(replaced: bool) {
    let out = purge_standing(false, replaced);
    assert(out is Owed);
}

/// SOURCE-REGION-3: a family founded here is purged by its own receipt.
fn a_local_family_is_purged_by_its_receipt() {
    let out = purge_standing(true, false);
    assert(out is Purged);
}

}
