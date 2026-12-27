// The last write of a founder entry (`rust/crates/cell-registers/src/settlement.rs`, Lean `RTDB.Cell.Settlement`).
// `ControlRecords::settle_founder` asks the step at each read.
use crate::settlement::entry_settles;
use vstd::prelude::*;

verus! {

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
