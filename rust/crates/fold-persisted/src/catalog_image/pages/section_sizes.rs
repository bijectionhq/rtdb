//! What the head and the tables of a database take in its root, by section, including the resident series reservation.

use std::collections::BTreeMap;

use rtdb_history::Section;

use crate::schemas::{
    COLD_ARCHIVE_INDEX_NAME, DEFINITIONS_SNAPSHOT_NAME, ERASURE_SNAPSHOT_NAME, GLOBAL_GENERATIONS_NAME,
    GROUPED_EXPIRY_CARRIES_NAME, INSTANT_SERIES_MANIFEST_NAME, LINEAGE_SNAPSHOT_NAME, OWNER_COUNTER_SNAPSHOT_NAME,
    RETENTION_SNAPSHOT_NAME, ROW_ADDRESS_HISTORY_NAME, TEXT_EPOCHS_SNAPSHOT_NAME,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod section_step;

#[path = "section_sizes_w43_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod section_sizes_w43_step;

pub use section_step::{RootPage, RootSection};

impl RootPage {
    pub const ALL: [Self; 3] = [Self::Schema, Self::Statistics, Self::Registers];
}

impl RootSection {
    pub const ALL: [Self; 11] = [
        Self::RowAddresses, Self::TextCounts, Self::InstantSeries, Self::Globals, Self::OwnerCounters, Self::Erases,
        Self::Definitions, Self::Retention, Self::Tables, Self::Statistics, Self::Other,
    ];

    /// The registers with a section of their own.
    const REGISTERS: [(&'static str, Self); 7] = [
        (ROW_ADDRESS_HISTORY_NAME, Self::RowAddresses),
        (TEXT_EPOCHS_SNAPSHOT_NAME, Self::TextCounts),
        (INSTANT_SERIES_MANIFEST_NAME, Self::InstantSeries),
        (GLOBAL_GENERATIONS_NAME, Self::Globals),
        (OWNER_COUNTER_SNAPSHOT_NAME, Self::OwnerCounters),
        (ERASURE_SNAPSHOT_NAME, Self::Erases),
        (DEFINITIONS_SNAPSHOT_NAME, Self::Definitions),
    ];

    const NAMED_SNAPSHOTS: &'static [&'static str] = &[
        LINEAGE_SNAPSHOT_NAME,
        DEFINITIONS_SNAPSHOT_NAME,
        RETENTION_SNAPSHOT_NAME,
        ROW_ADDRESS_HISTORY_NAME,
        GROUPED_EXPIRY_CARRIES_NAME,
        COLD_ARCHIVE_INDEX_NAME,
    ];

    /// The section that counts the register snapshot `family`.
    fn of(family: &str) -> Self {
        let own = Self::REGISTERS.into_iter().find(|(name, _)| *name == family).map(|(_, section)| section);
        section_step::register_section(own, Self::NAMED_SNAPSHOTS.contains(&family))
    }

    pub fn name(self) -> &'static str { section_step::section_name(self) }

    pub fn page(self) -> RootPage { section_step::section_page(self) }
}

/// The bytes of each section of a root, without the few that frame a section on its page.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SectionSizes(BTreeMap<RootSection, usize>);

impl SectionSizes {
    pub(super) fn of<'a>(registers: impl IntoIterator<Item = &'a Section>) -> Self {
        let mut sizes = Self::default();
        for register in registers {
            sizes.add(RootSection::of(register.family()), register.bytes().len());
        }
        sizes
    }

    pub(super) fn with_catalog(mut self, tables: usize, statistics: usize) -> Self {
        self.add(RootSection::Tables, tables);
        self.add(RootSection::Statistics, statistics);
        self
    }

    pub(super) fn with_series(mut self, bytes: usize) -> Self {
        if let Some(reserved) = section_sizes_w43_step::series_bytes(bytes) {
            self.0.insert(RootSection::InstantSeries, reserved);
        }
        self
    }

    fn add(&mut self, section: RootSection, bytes: usize) {
        let held = self.0.entry(section).or_default();
        *held = section_step::grown(*held, bytes);
    }

    pub fn bytes(&self, section: RootSection) -> usize { self.0.get(&section).copied().unwrap_or(0) }

    pub fn on(&self, page: RootPage) -> usize {
        self.0.iter().fold(0, |held, (&section, &bytes)| section_step::page_bytes(held, section, bytes, page))
    }

    /// The section that takes the most of all, `None` while nothing does.
    pub fn largest(&self) -> Option<(RootSection, usize)> {
        RootPage::ALL.into_iter().fold(None, |held, page| section_step::larger(held, self.largest_on(page)))
    }

    /// The section that takes the most of `page`, `None` while nothing does.
    pub fn largest_on(&self, page: RootPage) -> Option<(RootSection, usize)> {
        self.0.iter().fold(None, |held, (&section, &bytes)| {
            section_step::larger(held, section_step::takes_of(section, bytes, page))
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn fixture(sizes: impl IntoIterator<Item = (RootSection, usize)>) -> Self { Self(sizes.into_iter().collect()) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::IndexHead;

    #[test]
    fn each_register_is_counted_on_the_page_that_holds_it() {
        assert_eq!(RootSection::NAMED_SNAPSHOTS, IndexHead::NAMED_SNAPSHOTS);
        for (family, section) in RootSection::REGISTERS {
            assert_eq!(RootSection::of(family), section);
            assert_eq!(section.page() == RootPage::Schema, IndexHead::NAMED_SNAPSHOTS.contains(&family), "{family}");
        }
        for family in IndexHead::NAMED_SNAPSHOTS {
            assert_eq!(RootSection::of(family).page(), RootPage::Schema, "{family}");
        }
        assert_eq!(RootSection::of("rtdb.a.LaterRegister"), RootSection::Other);
    }

    #[test]
    fn a_page_names_its_own_largest_section() {
        let sizes = SectionSizes::fixture([(RootSection::RowAddresses, 5), (RootSection::Definitions, 2), (RootSection::TextCounts, 9)]);
        assert_eq!(sizes.on(RootPage::Schema), 7);
        assert_eq!(sizes.largest_on(RootPage::Schema), Some((RootSection::RowAddresses, 5)));
        assert_eq!(sizes.largest_on(RootPage::Registers), Some((RootSection::TextCounts, 9)));
        assert_eq!(sizes.largest_on(RootPage::Statistics), None);
    }

    #[test]
    fn a_label_names_one_section() {
        let names: std::collections::BTreeSet<_> = RootSection::ALL.into_iter().map(RootSection::name).collect();
        assert_eq!(names.len(), RootSection::ALL.len());
    }
}
