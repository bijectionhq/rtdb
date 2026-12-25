//! Whether a published prefix answers a fresh read.
//!
//! `verification/verus/confirmed_prefix` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a published prefix and the seat over it say about the cut that a fresh read asked for.
#[derive(Clone, Copy)]
pub(super) struct Asked {
    /// The last position the prefix holds.
    pub(super) through: u64,
    /// The position the read has to see.
    pub(super) target: u64,
    /// The last record of the cut that hides rows.
    pub(super) last_masking: u64,
    /// The seat writes the segment that the cut names.
    pub(super) owns_segment: bool,
    /// The seat, now or when the prefix was taken, saw a fence or an append without an answer.
    pub(super) doubted: bool,
    /// The decision over the prefix was not withdrawn.
    pub(super) live: bool,
    /// The writer decided a write that the prefix does not hold yet.
    pub(super) in_flight: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Answers {
    Now,
    /// A write under way can bring the prefix to the target.
    Later,
    /// The writer has to be asked.
    Never,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Asked {
    /// Nothing speaks against the seat that published the prefix.
    pub(super) open spec fn stands(self) -> bool {
        self.owns_segment && !self.doubted && self.live
    }

    /// The prefix holds every record that the read must see, and every erase of the cut.
    pub(super) open spec fn covers(self) -> bool {
        self.target <= self.through && self.last_masking <= self.through
    }
}

} // verus!

impl Asked {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Now <==> self.stands() && self.covers(),
            out is Later <==> self.stands() && self.in_flight && self.through < self.target,
    ))]
    pub(super) fn answers(self) -> Answers {
        if !self.owns_segment || self.doubted || !self.live { return Answers::Never; }
        if self.through < self.target { return if self.in_flight { Answers::Later } else { Answers::Never }; }
        if self.last_masking <= self.through { Answers::Now } else { Answers::Never }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const AT_TARGET: Asked =
        Asked { through: 7, target: 7, last_masking: 5, owns_segment: true, doubted: false, live: true, in_flight: false };

    #[test]
    fn only_an_undoubted_prefix_at_the_target_answers_now() {
        assert_eq!(AT_TARGET.answers(), Answers::Now);
        for doubted in [
            Asked { owns_segment: false, ..AT_TARGET }, Asked { doubted: true, ..AT_TARGET }, Asked { live: false, ..AT_TARGET },
            Asked { last_masking: 8, ..AT_TARGET }, Asked { target: 8, ..AT_TARGET },
        ] {
            assert_eq!(doubted.answers(), Answers::Never);
        }
    }

    #[test]
    fn a_read_waits_only_for_a_write_under_way() {
        let behind = Asked { target: 8, in_flight: true, ..AT_TARGET };
        assert_eq!(behind.answers(), Answers::Later);
        assert_eq!(Asked { doubted: true, ..behind }.answers(), Answers::Never);
        assert_eq!(Asked { last_masking: 8, in_flight: true, ..AT_TARGET }.answers(), Answers::Never);
    }
}
