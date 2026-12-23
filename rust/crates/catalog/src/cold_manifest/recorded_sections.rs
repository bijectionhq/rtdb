//! Which index sections the summary of a cold manifest records, and what a reader takes from that.
//!
//! A read of a section counts the runs of a manifest without opening it. A manifest that answers for a key although one of its
//! runs lacks the section hides that run's rows from the read. The Verus area `section_status` mounts this file and holds it
//! to the rule by which a reader judges one run.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a run answers for the sections of a generation: it has the section, or each of its rows is older. `last_written` is
/// the newest position of its rows, where that is known.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (advertised || match last_written { Some(last) => last < generation, None => false }),
))]
pub(super) fn run_answers(advertised: bool, last_written: Option<u64>, generation: u64) -> bool {
    advertised || match last_written { Some(last) => last < generation, None => false }
}

/// Whether a manifest whose newest run ends at `through` can hold a row of a generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (generation <= through)))]
pub(super) fn reaches(through: u64, generation: u64) -> bool { generation <= through }

/// Whether a manifest answers for a key of a generation, given whether its summary records the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (through < generation || recorded)))]
pub(super) fn manifest_answers(through: u64, generation: u64, recorded: bool) -> bool {
    !reaches(through, generation) || recorded
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_section_or_a_known_older_end_answers() {
        assert!(run_answers(true, None, 7) && run_answers(true, Some(9), 7) && run_answers(false, Some(6), 7));
        assert!(!run_answers(false, None, 7) && !run_answers(false, Some(7), 7));
        assert!(manifest_answers(6, 7, false) && manifest_answers(7, 7, true) && !manifest_answers(7, 7, false));
    }
}
