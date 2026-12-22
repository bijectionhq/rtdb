//! The one section rule (`spec/index.allium` S1, S4): what a run's published descriptor says of one key's section,
//! the same for a hot catalog file and a cold run. A run that advertises the key's runs carries the section; a run whose
//! known last written position is below the key's generation predates it; any other run is missing it, so a read refuses
//! `section-missing` instead of omitting its rows. An unknown bound never predates.
//!
//! Lean: `RTDB.Read.SectionStatus.status` (RTDB Link area `section_status`), read by Bijection's
//! `Bijection.Laws.Boundary.Section`. The `section_status` Verus area mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A run's section status for one key.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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
}
