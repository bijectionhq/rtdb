// What a reader may conclude of a position from a gap in the chain above it (`rtdb_log` `classify_active_puncture`).
use crate::nomination_step::{told, Gap, Told};
use vstd::prelude::*;

verus! {

/// What is true of each position: `covered` that a checkpoint holds it, `lost` that nothing does.
pub struct History {
    pub covered: spec_fn(u64) -> bool,
    pub lost: spec_fn(u64) -> bool,
}

/// What the evidence of a gap that ends at `end` shows. A release covers everything through its position, and a loss covers
/// the lost segment.
pub open spec fn shows(history: History, gap: Gap, end: u64) -> bool {
    match gap {
        Gap::Released(through) => forall|p: u64| p <= through ==> #[trigger] (history.covered)(p),
        Gap::Lost(base) => forall|p: u64| base <= p <= end ==> #[trigger] (history.lost)(p),
    }
}

/// A position is told released only if a checkpoint covers it, and told lost only if it is one of the lost ones.
pub fn a_gap_is_told_only_of_what_it_reaches(Ghost(history): Ghost<History>, at: u64, dropped: bool, gap: Gap, end: u64) -> (out: Told)
    requires shows(history, gap, end), at <= end,
    ensures
        out is Released ==> (history.covered)(at),
        out is Lost ==> (history.lost)(at),
{
    told(at, dropped, gap)
}

}
