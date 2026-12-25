//! Which run may leave the hot catalog for the cold archive.
//!
//! No rewrite reaches an archived run. A rewrite that is owed or can still fall due would therefore wait for ever, or no
//! plan would name it again. Verus area `cold_offload`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the catalog says of one live file.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Run {
    /// Its class is historical and it lies above level 0.
    pub(crate) historical: bool,
    /// It still has the form of a warm run.
    pub(crate) warm: bool,
    /// The table had an erase after the file was admitted.
    pub(crate) tainted: bool,
    /// An erase patched the file, so a rewrite of it is owed or will be.
    pub(crate) patched: bool,
    /// Every erase of the table since the file was admitted was asked about it, and its audit found no row in reach.
    pub(crate) asked: bool,
    /// It can hold a row of a closed unit.
    pub(crate) closed_unit: bool,
    /// A drop of the table hides rows of it, or will once the history window has passed.
    pub(crate) dropped: bool,
    /// A cap hides rows of it, or a birth handed it down and no publication here admitted it.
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

/// No erase has a row left to take from the file, and none is still to be asked.
pub(crate) open spec fn clear_of_erases(run: Run) -> bool { !run.tainted || (run.asked && !run.patched) }

/// The erase lies in `(after, through]`.
pub(crate) open spec fn within(erase: u64, after: u64, through: u64) -> bool { after < erase <= through }

pub(crate) open spec fn leaves(run: Run) -> bool {
    run.historical && !run.warm && clear_of_erases(run) && !run.closed_unit && !run.dropped && !run.masked && !run.below_floor
        && !run.lapsing && !run.owes_section
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == leaves(run)))]
pub(crate) fn may_leave(run: Run) -> bool {
    let clear = !run.tainted || (run.asked && !run.patched);
    let settled = clear && !run.closed_unit && !run.dropped && !run.masked;
    run.historical && !run.warm && settled && !run.below_floor && !run.lapsing && !run.owes_section
}

/// Whether an answer that covers each erase in `(after, through]` answers for every erase of a file that was admitted at
/// `admitted`, where the table's latest erase is `last`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forall|erase: u64| admitted < erase <= last ==> #[trigger] within(erase, after, through)),
))]
pub(crate) fn answers_for(admitted: u64, after: u64, through: u64, last: u64) -> bool {
    let out = admitted >= last || (after <= admitted && last <= through);
    #[cfg(verus_keep_ghost)]
    proof! {
        if admitted < last { assert(within(last, after, through) <==> after < last <= through); }
        if admitted < last && admitted < after { assert(!within((admitted + 1) as u64, after, through)); }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const COLD: Run = Run {
        historical: true, warm: false, tainted: false, patched: false, asked: false, closed_unit: false, dropped: false, masked: false, below_floor: false,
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
        let older = Run { tainted: true, ..COLD };
        assert!(may_leave(Run { asked: true, ..older }));
        assert!(!may_leave(Run { asked: true, patched: true, ..older }), "the rewrite of a patched file ends its archive wait");
        assert!(!may_leave(Run { asked: true, closed_unit: true, ..older }));
    }

    #[test]
    fn an_answer_covers_every_erase_since_the_admission() {
        assert!(answers_for(5, 5, 9, 9) && answers_for(6, 5, 9, 9) && answers_for(9, 9, 9, 9));
        assert!(!answers_for(4, 5, 9, 9), "the erase at 5 was not asked");
        assert!(!answers_for(5, 5, 8, 9), "the last erase was not asked");
    }
}
