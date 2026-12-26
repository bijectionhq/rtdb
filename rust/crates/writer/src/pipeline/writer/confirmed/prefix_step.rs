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

// lean-link: confirmed_prefix = RTDB.Writer.ConfirmedPrefix.capture
pub(super) open spec fn captured_through_spec(through: u64, owed_notice: bool) -> Option<u64> {
    if owed_notice { None } else { Some(through) }
}

// lean-link: confirmed_prefix = RTDB.Writer.ConfirmedPrefix.doubted
pub(super) open spec fn doubted_spec(fenced: bool, unknown: bool, now_fenced: bool, now_unknown: bool) -> bool {
    fenced || unknown || now_fenced || now_unknown
}

// lean-link: confirmed_prefix = RTDB.Writer.ConfirmedPrefix.stands
pub(super) open spec fn prefix_stands(owns: bool, doubted: bool, live: bool) -> bool {
    owns && !doubted && live
}

// lean-link: confirmed_prefix = RTDB.Writer.ConfirmedPrefix.covers
pub(super) open spec fn prefix_covers(through: u64, target: u64, last_masking: u64) -> bool {
    target <= through && last_masking <= through
}

impl Asked {
    /// Nothing speaks against the seat that published the prefix.
    pub(super) open spec fn stands(self) -> bool {
        prefix_stands(self.owns_segment, self.doubted, self.live)
    }

    /// The prefix holds every record that the read must see, and every erase of the cut.
    pub(super) open spec fn covers(self) -> bool {
        prefix_covers(self.through, self.target, self.last_masking)
    }
}

} // verus!

/// An erase still owed to readers prevents publication even at an otherwise durable head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == captured_through_spec(through, owed_notice)))]
pub(super) fn captured_through(through: u64, owed_notice: bool) -> Option<u64> {
    if owed_notice { return None; }
    Some(through)
}

/// Neither a clean current stand nor a clean original stand clears uncertainty on the other one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == doubted_spec(fenced, unknown, now_fenced, now_unknown)))]
pub(super) fn doubted(fenced: bool, unknown: bool, now_fenced: bool, now_unknown: bool) -> bool {
    (fenced || unknown) || (now_fenced || now_unknown)
}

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
    fn a_prefix_keeps_its_exact_end_and_neither_stand_can_clear_the_other() {
        assert_eq!(captured_through(u64::MAX, false), Some(u64::MAX));
        assert_eq!(captured_through(0, true), None);
        assert!(!doubted(false, false, false, false));
        assert!(doubted(true, false, false, false));
        assert!(doubted(false, true, false, false));
        assert!(doubted(false, false, true, false));
        assert!(doubted(false, false, false, true));
    }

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
