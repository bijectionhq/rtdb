// The last writes of a fence installation and of a founder entry (`rust/crates/cell-records/src/settlement.rs`, Lean
// `RTDB.Cell.Settlement`). `FenceLineages::install` and `ControlRecords::settle_founder` ask the steps at each read.
use crate::settlement::{InstallStep, Installation, entry_settles, install_step};
use vstd::prelude::*;

verus! {

/// A lineage that stands is never proposed over or created again.
pub fn a_registered_lineage_is_never_replaced(held: Installation) {
    let step = install_step(held, true);
    assert(step is Answer || step is Settle);
}

/// An installed identity whose lineage object is lost gets no fresh lineage. Only a rebuild may follow.
pub fn a_lost_lineage_is_never_installed_again(registered: bool) {
    let step = install_step(Installation::Installed, registered);
    assert(step is Answer);
}

/// Another ledger's pending installation, whose installer may be gone, blocks nobody.
pub fn a_pending_installation_blocks_no_ledger(held: Installation)
    requires !(held is Installed),
{
    let step = install_step(held, false);
    assert(step is Propose || step is Create);
    let next = install_step(Installation::Pending { own: true }, false);
    assert(next is Create);
}

/// Revisions only grow, so an entry settles only if the revision that signed it was current when the entry landed.
pub fn an_entry_settles_at_the_revision_it_landed_under(signed: u64, landed: u64, current: u64)
    requires signed <= landed, landed <= current,
{
    let settles = entry_settles(signed, current);
    if settles {
        assert(landed == signed);
    }
}

/// An entry that a rotation overtook is not answered before it is signed anew.
pub fn an_overtaken_entry_is_signed_anew(signed: u64, current: u64)
    requires signed < current,
{
    let settles = entry_settles(signed, current);
    assert(!settles);
}

}
