//! Which run may leave the hot catalog for the cold archive.
//!
//! No rewrite reaches an archived run. A rewrite that is owed or can still fall due would therefore wait for ever, or no
//! plan would name it again. Verus area `cold_offload`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the catalog says of one live file.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) struct Run {
    /// Its class is historical and it lies above level 0.
    pub(crate) historical: bool,
    /// It still has the form of a warm run.
    pub(crate) warm: bool,
    /// The table had an erase after the file was admitted.
    pub(crate) tainted: bool,
    /// It can hold a row of a closed unit.
    pub(crate) closed_unit: bool,
    /// A drop of the table hides rows of it, or will once the history window has passed.
    pub(crate) dropped: bool,
    /// A cap or a cell mask hides rows of it, or a birth handed it down and no publication here admitted it.
    pub(crate) masked: bool,
    /// It can hold a version that ended before the history floor that the database was told to raise.
    pub(crate) below_floor: bool,
    /// It holds a receipt that lapses.
    pub(crate) lapsing: bool,
    /// An index still waits for its section over the file.
    pub(crate) owes_section: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn leaves(run: Run) -> bool {
    run.historical && !run.warm && !run.tainted && !run.closed_unit && !run.dropped && !run.masked && !run.below_floor
        && !run.lapsing && !run.owes_section
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == leaves(run)))]
pub(crate) fn may_leave(run: Run) -> bool {
    let settled = !run.tainted && !run.closed_unit && !run.dropped && !run.masked;
    run.historical && !run.warm && settled && !run.below_floor && !run.lapsing && !run.owes_section
}

#[cfg(test)]
mod tests {
    use super::*;

    const COLD: Run = Run {
        historical: true, warm: false, tainted: false, closed_unit: false, dropped: false, masked: false, below_floor: false,
        lapsing: false, owes_section: false,
    };

    #[test]
    fn a_run_leaves_only_once_no_rewrite_of_it_is_owed_or_can_fall_due() {
        assert!(may_leave(COLD));
        for kept in [
            Run { historical: false, ..COLD }, Run { warm: true, ..COLD }, Run { tainted: true, ..COLD },
            Run { closed_unit: true, ..COLD }, Run { dropped: true, ..COLD }, Run { masked: true, ..COLD },
            Run { below_floor: true, ..COLD }, Run { lapsing: true, ..COLD }, Run { owes_section: true, ..COLD },
        ] {
            assert!(!may_leave(kept), "{kept:?}");
        }
    }
}
