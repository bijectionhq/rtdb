// What an admission of units says (Lean `RTDB.Erase.ClosedUnits`).

use crate::open_units::all_open;
use vstd::prelude::*;

verus! {

/// Units of which the ledger closed one are not all open, so `open_units` cannot admit them.
pub proof fn a_unit_that_the_ledger_closed_is_refused<U>(
    units: Seq<U>, closes: spec_fn(U) -> bool, closed: spec_fn(U) -> bool, at: int,
)
    requires 0 <= at < units.len(), closed(units[at]),
    ensures !all_open(units, closes, closed),
{
}

/// A batch cannot write under a unit that it closes itself, in either order.
pub proof fn a_unit_that_the_batch_closes_is_refused<U>(
    units: Seq<U>, closes: spec_fn(U) -> bool, closed: spec_fn(U) -> bool, at: int,
)
    requires 0 <= at < units.len(), closes(units[at]),
    ensures !all_open(units, closes, closed),
{
}

}
