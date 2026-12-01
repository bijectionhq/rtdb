#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires previous > after, next > after,
    ensures
        out.0 == if previous < next { previous } else { next },
        out.0 > after,
        out.1 == (out.0 as int == after as int + 1),
))]
pub(super) fn range_minimum(previous: u64, next: u64, after: u64) -> (u64, bool) {
    let first = if next < previous { next } else { previous };
    (first, first == after.saturating_add(1))
}

#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct StoreTouch {
    pub position: u64,
    pub matched_ranges: Vec<usize>,
}

impl StoreTouch {
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).position == if position < old(self).position { position } else { old(self).position },
            final(self).matched_ranges@ == if position < old(self).position { seq![ordinal] }
                else if position == old(self).position { old(self).matched_ranges@.push(ordinal) }
                else { old(self).matched_ranges@ },
    ))]
    pub(super) fn record_ordinal(&mut self, position: u64, ordinal: usize) {
        if position < self.position {
            self.position = position;
            self.matched_ranges.clear();
        }
        if position == self.position {
            self.matched_ranges.push(ordinal);
        }
    }
}
