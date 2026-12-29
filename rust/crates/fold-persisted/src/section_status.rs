//! The one section rule (`spec/index.allium` S1, S4): what a run's published descriptor says of one key's section,
//! the same for a hot catalog file and a cold run. A run that advertises the key's runs carries the section; a run whose
//! known last written position is below the key's generation predates it; any other run is missing it, so a read refuses
//! `section-missing` instead of omitting its rows. An unknown bound never predates.
//!
//! Lean: `RTDB.Read.SectionStatus.status` (RTDB Link area `section_status`), which decides what each run
//! contributes to the fold of `RTDB.Read.Sections`. The `section_status` Verus area mounts this file.
//!
//! A live segment has the same rule for its head sections. Its mark says that each write of the table since the generation
//! derived the section. One write that did not leaves a gap for the life of the segment, so a flush publishes no section
//! with a missing row (Lean `RTDB.Read.SectionHistory`, `Segment`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A run's section status for one key.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SectionStatus {
    Advertised,
    Predates,
    Missing,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: section_status = RTDB.Read.SectionStatus.status
pub open spec fn section_status_spec(advertised: bool, last_written: Option<u64>, generation: u64) -> SectionStatus {
    if advertised {
        SectionStatus::Advertised
    } else {
        match last_written {
            Some(last) => if last < generation { SectionStatus::Predates } else { SectionStatus::Missing },
            None => SectionStatus::Missing,
        }
    }
}

// lean-link: section_status = RTDB.Read.SectionHistory.Segment.covers
pub open spec fn segment_covers_spec(last_written: Option<u64>, complete: bool, generation: u64) -> bool {
    complete || match last_written {
        Some(last) => last < generation,
        None => true,
    }
}

// lean-link: section_status = RTDB.Read.SectionHistory.Segment.step
pub open spec fn marked_spec(
    last_written: Option<u64>, complete: bool, indexed: bool, position: u64, generation: u64,
) -> bool {
    (indexed && segment_covers_spec(last_written, complete, generation))
        || (!indexed && complete && position < generation)
}

}

/// The status of a run whose descriptor advertises the key's runs or not, with its last written position if known.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == section_status_spec(advertised, last_written, generation)))]
pub fn section_status(advertised: bool, last_written: Option<u64>, generation: u64) -> SectionStatus {
    if advertised {
        SectionStatus::Advertised
    } else {
        match last_written {
            Some(last) => if last < generation { SectionStatus::Predates } else { SectionStatus::Missing },
            None => SectionStatus::Missing,
        }
    }
}

/// Whether a live segment answers for a key: it has no row of the generation, or its section is complete.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == segment_covers_spec(last_written, complete, generation)))]
pub fn segment_covers(last_written: Option<u64>, complete: bool, generation: u64) -> bool {
    match last_written {
        Some(last) => complete || last < generation,
        None => true,
    }
}

/// Whether a segment's section is complete after a write of rows of its table at `position`. `last_written` and
/// `complete` are the state before it, and `indexed` says whether the write derived the section.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == marked_spec(last_written, complete, indexed, position, generation)))]
pub fn marked(last_written: Option<u64>, complete: bool, indexed: bool, position: u64, generation: u64) -> bool {
    if indexed { segment_covers(last_written, complete, generation) } else { complete && position < generation }
}

/// Whether a write at `position` leaves a gap in a section that was complete until then: it wrote rows of the table at or
/// after the generation and did not derive the section.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (complete && wrote_rows && !indexed && generation <= position),
    complete && wrote_rows && !indexed ==> forall|last: Option<u64>| out != marked_spec(last, complete, false, position, generation),
))]
pub fn leaves_gap(complete: bool, wrote_rows: bool, indexed: bool, position: u64, generation: u64) -> bool {
    complete && wrote_rows && !indexed && generation <= position
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_known_earlier_bound_predates_and_an_unknown_one_fails_closed() {
        assert_eq!(section_status(true, None, 5), SectionStatus::Advertised);
        assert_eq!(section_status(false, Some(4), 5), SectionStatus::Predates);
        assert_eq!(section_status(false, Some(5), 5), SectionStatus::Missing);
        assert_eq!(section_status(false, None, 5), SectionStatus::Missing);
    }

    #[test]
    fn a_write_without_the_section_leaves_a_gap_that_no_later_write_closes() {
        assert!(marked(None, false, true, 5, 5), "the first row of the generation derives a complete section");
        assert!(marked(Some(4), false, true, 6, 5), "rows of an older generation owe nothing");
        assert!(marked(Some(3), true, false, 4, 5));
        assert!(!marked(Some(5), true, false, 6, 5));
        assert!(!marked(Some(6), false, true, 7, 5));
        assert!(leaves_gap(true, true, false, 5, 5) && !leaves_gap(true, true, false, 4, 5));
        assert!(!leaves_gap(true, false, false, 5, 5) && !leaves_gap(true, true, true, 5, 5) && !leaves_gap(false, true, false, 5, 5));
        assert!(segment_covers(Some(4), false, 5) && !segment_covers(Some(5), false, 5) && segment_covers(Some(5), true, 5));
    }
}
