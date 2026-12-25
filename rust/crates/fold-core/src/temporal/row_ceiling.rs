//! When each instant of a row stopped being shown, as the walk over its versions, newest first, knows it so far.
//!
//! Most rows have one version, so the first is only noted. It is laid over the ceiling once a second one comes.
//!
//! Verus area `row_events`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::Timestamp;
use super::ceiling_step::overwrite_normalized;
#[cfg(verus_keep_ghost)]
use super::ceiling_step::{covers, disjoint_cells, normal, valid_ceiling};

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
enum Laid {
    /// No version of the row holds an instant yet.
    Nothing,
    /// The one version that holds instants, not laid over the cells yet: its span and the time that it began at.
    Noted(Timestamp, Timestamp, Timestamp),
    /// The cells hold every version.
    Cells,
}

pub(super) struct RowCeiling { laid: Laid, valid_times: Vec<Timestamp>, ceilings: Vec<Timestamp> }

#[cfg(verus_keep_ghost)]
verus! {

pub(super) closed spec fn ends_in(bounds: Seq<Timestamp>, ceilings: Seq<Timestamp>, point: i64) -> i64 {
    ceilings[choose|cell: int| covers(bounds, cell, point)].0
}

proof fn a_cell_covers(bounds: Seq<Timestamp>, point: i64, last: int) -> (cell: int)
    requires 0 < last < bounds.len(), bounds[0].0 <= point < bounds[last].0,
    ensures covers(bounds, cell, point),
    decreases last,
{
    if bounds[last - 1].0 <= point { last - 1 } else { a_cell_covers(bounds, point, last - 1) }
}

/// The cell that covers a point tells when it ends.
pub(super) proof fn its_cell_tells(bounds: Seq<Timestamp>, ceilings: Seq<Timestamp>, point: i64) -> (cell: int)
    requires valid_ceiling(bounds, ceilings), point < i64::MAX,
    ensures covers(bounds, cell, point), ends_in(bounds, ceilings, point) == ceilings[cell].0,
{
    let cell = a_cell_covers(bounds, point, bounds.len() - 1);
    let chosen = choose|chosen: int| covers(bounds, chosen, point);
    disjoint_cells(bounds, cell, chosen, point);
    cell
}

/// After an overwrite each point ends at the new time inside the span, and where it did outside.
proof fn laid_over(
    old_bounds: Seq<Timestamp>, old_ends: Seq<Timestamp>, bounds: Seq<Timestamp>, ends: Seq<Timestamp>,
    lower: Timestamp, upper: Timestamp, from: Timestamp,
)
    requires
        valid_ceiling(old_bounds, old_ends), valid_ceiling(bounds, ends),
        forall|point: i64, j: int| lower.0 <= point < upper.0 && #[trigger] covers(bounds, j, point) ==> ends[j] == from,
        forall|point: i64, i: int, j: int|
            (point < lower.0 || point >= upper.0) && #[trigger] covers(old_bounds, i, point) && #[trigger] covers(bounds, j, point)
            ==> old_ends[i] == ends[j],
    ensures forall|point: i64| point < i64::MAX ==> #[trigger] ends_in(bounds, ends, point)
        == if lower.0 <= point < upper.0 { from.0 } else { ends_in(old_bounds, old_ends, point) },
{
    assert forall|point: i64| point < i64::MAX implies #[trigger] ends_in(bounds, ends, point)
        == if lower.0 <= point < upper.0 { from.0 } else { ends_in(old_bounds, old_ends, point) } by {
        let i = its_cell_tells(old_bounds, old_ends, point);
        let j = its_cell_tells(bounds, ends, point);
    }
}

impl RowCeiling {
    pub(super) closed spec fn wf(self) -> bool {
        match self.laid {
            Laid::Nothing => true,
            Laid::Noted(lower, upper, _) => lower.0 < upper.0,
            Laid::Cells => valid_ceiling(self.valid_times@, self.ceilings@) && normal(self.valid_times@, self.ceilings@),
        }
    }

    /// No version of the row holds an instant yet.
    pub(super) closed spec fn untouched(self) -> bool { self.laid is Nothing }

    pub(super) closed spec fn in_cells(self) -> bool { self.laid is Cells }

    /// The system time from which on no older version of the row is shown at the instant.
    pub(super) closed spec fn ends_at(self, point: i64) -> i64 {
        match self.laid {
            Laid::Nothing => i64::MAX,
            Laid::Noted(lower, upper, from) => if lower.0 <= point < upper.0 { from.0 } else { i64::MAX },
            Laid::Cells => ends_in(self.valid_times@, self.ceilings@, point),
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RowCeiling {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.wf(), out.untouched(), forall|point: i64| #[trigger] out.ends_at(point) == i64::MAX,
    ))]
    pub(super) fn new() -> Self { Self { laid: Laid::Nothing, valid_times: Vec::new(), ceilings: Vec::new() } }

    /// Begins the next row. The room for the cells stays.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).wf(), final(self).untouched(), forall|point: i64| #[trigger] final(self).ends_at(point) == i64::MAX,
    ))]
    pub(super) fn begin(&mut self) { self.laid = Laid::Nothing; }

    /// The span that waits to be laid over the cells.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures out is None <==> self.untouched() || self.in_cells(), out matches Some((lower, upper)) ==> lower.0 < upper.0,
    ))]
    pub(super) fn waiting(&self) -> Option<(Timestamp, Timestamp)> {
        match self.laid {
            Laid::Noted(lower, upper, _) => Some((lower, upper)),
            Laid::Nothing | Laid::Cells => None,
        }
    }

    /// Lays the noted version over the cells. Nothing that the ceiling tells changes.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).wf(),
        ensures
            final(self).wf(),
            final(self).untouched() == old(self).untouched(),
            final(self).in_cells() == !old(self).untouched(),
            forall|point: i64| point < i64::MAX ==> #[trigger] final(self).ends_at(point) == old(self).ends_at(point),
    ))]
    pub(super) fn settle(&mut self) {
        if let Laid::Noted(lower, upper, from) = self.laid {
            self.valid_times.clear();
            self.valid_times.push(Timestamp(i64::MIN));
            self.valid_times.push(Timestamp(i64::MAX));
            self.ceilings.clear();
            self.ceilings.push(Timestamp(i64::MAX));
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost bounds = self.valid_times@; let ghost ends = self.ceilings@; }
            overwrite_normalized(&mut self.valid_times, &mut self.ceilings, lower, upper, from);
            self.laid = Laid::Cells;
            #[cfg(verus_keep_ghost)]
            proof! {
                laid_over(bounds, ends, self.valid_times@, self.ceilings@, lower, upper, from);
                assert forall|point: i64| point < i64::MAX implies #[trigger] self.ends_at(point) == old(self).ends_at(point) by {
                    let first = its_cell_tells(bounds, ends, point);
                    assert(ends_in(self.valid_times@, self.ceilings@, point)
                        == if lower.0 <= point < upper.0 { from.0 } else { ends_in(bounds, ends, point) });
                }
            }
        }
    }

    /// The bounds of the cells and the time that ends each, once they hold every version. `None` before.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures
            out is Some <==> self.in_cells(),
            out matches Some((bounds, ends)) ==> valid_ceiling(bounds@, ends@)
                && forall|point: i64, cell: int| #[trigger] covers(bounds@, cell, point) ==> ends@[cell].0 == self.ends_at(point),
    ))]
    pub(super) fn cells(&self) -> Option<(&[Timestamp], &[Timestamp])> {
        match self.laid {
            Laid::Nothing | Laid::Noted(_, _, _) => None,
            Laid::Cells => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|point: i64, cell: int| #[trigger] covers(self.valid_times@, cell, point)
                        implies self.ceilings@[cell].0 == self.ends_at(point) by {
                        let last = self.valid_times@.len() - 1;
                        if cell + 1 < last { assert(self.valid_times@[cell + 1].0 < self.valid_times@[last].0); }
                        let told = its_cell_tells(self.valid_times@, self.ceilings@, point);
                        disjoint_cells(self.valid_times@, cell, told, point);
                    }
                }
                Some((self.valid_times.as_slice(), self.ceilings.as_slice()))
            }
        }
    }

    /// Takes a version that holds `[lower, upper)` from the system time `from` on.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).wf(), lower.0 <= upper.0,
        ensures
            final(self).wf(),
            forall|point: i64| point < i64::MAX ==> #[trigger] final(self).ends_at(point)
                == if lower.0 <= point < upper.0 { from.0 } else { old(self).ends_at(point) },
    ))]
    pub(super) fn take(&mut self, lower: Timestamp, upper: Timestamp, from: Timestamp) {
        if lower.0 >= upper.0 { return; }
        if let Laid::Nothing = self.laid {
            self.laid = Laid::Noted(lower, upper, from);
            return;
        }
        self.settle();
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost settled = *self; }
        overwrite_normalized(&mut self.valid_times, &mut self.ceilings, lower, upper, from);
        #[cfg(verus_keep_ghost)]
        proof! {
            laid_over(settled.valid_times@, settled.ceilings@, self.valid_times@, self.ceilings@, lower, upper, from);
            assert forall|point: i64| point < i64::MAX implies #[trigger] self.ends_at(point)
                == if lower.0 <= point < upper.0 { from.0 } else { old(self).ends_at(point) } by {
                assert(settled.ends_at(point) == old(self).ends_at(point));
                assert(ends_in(self.valid_times@, self.ceilings@, point)
                    == if lower.0 <= point < upper.0 { from.0 } else { ends_in(settled.valid_times@, settled.ceilings@, point) });
            }
        }
    }

    /// Moves the cells into this room, whose own content is dropped.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).wf(),
        ensures
            final(self).wf(), final(self).untouched() == old(self).untouched(), final(self).in_cells() == old(self).in_cells(),
            forall|point: i64| #[trigger] final(self).ends_at(point) == old(self).ends_at(point),
    ))]
    pub(super) fn move_into(&mut self, valid_times: Vec<Timestamp>, ceilings: Vec<Timestamp>) {
        let mut bounds = valid_times;
        let mut ends = ceilings;
        bounds.clear();
        ends.clear();
        bounds.append(&mut self.valid_times);
        ends.append(&mut self.ceilings);
        self.valid_times = bounds;
        self.ceilings = ends;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.valid_times@ =~= old(self).valid_times@);
            assert(self.ceilings@ =~= old(self).ceilings@);
        }
    }
}
