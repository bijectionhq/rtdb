//! The rows that a record stages, counted from one effect to the next.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The events staged so far. The buffer gives each event the next ordinal, so while every effect stages its own row or
/// none, the row of an effect lies after the rows of the effects before it, and no row belongs to no effect.
pub(super) struct RowStep {
    staged: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl RowStep {
        pub(super) closed spec fn count(&self) -> nat { self.staged as nat }
    }

    /// The rows that one step stages.
    pub(super) open spec fn rows(writes: bool) -> nat {
        if writes { 1 } else { 0 }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RowStep {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.count() == staged))]
    pub(super) fn at(staged: u64) -> Self { Self { staged } }

    /// The step after one effect, or none if the buffer did not grow by exactly the row that the effect writes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> staged as nat == self.count() + rows(writes),
        out matches Some(next) ==> next.count() == staged,
    ))]
    pub(super) fn after(self, writes: bool, staged: u64) -> Option<Self> {
        let row = if writes { 1 } else { 0 };
        if staged < self.staged || staged - self.staged != row { return None; }
        Some(Self { staged })
    }
}

#[cfg(test)]
mod tests {
    use super::RowStep;

    #[test]
    fn an_effect_stages_its_own_row_or_none() {
        assert!(RowStep::at(3).after(true, 4).is_some());
        assert!(RowStep::at(3).after(false, 3).is_some());
        for (writes, staged) in [(true, 3), (true, 5), (true, 2), (false, 4), (false, 2)] {
            assert!(RowStep::at(3).after(writes, staged).is_none(), "{writes} {staged}");
        }
        assert!(RowStep::at(u64::MAX).after(true, 0).is_none());
    }
}
