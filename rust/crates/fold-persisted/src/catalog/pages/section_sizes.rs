//! What the head and the tables of a database take in its root, by section, counted from bytes that are encoded already.

use std::collections::BTreeMap;

use rtdb_history::Section;
use rtdb_value::schema::Schema;

use crate::history::{
    Definitions, Erasure, GlobalGenerations, IndexHead, InstantSeriesManifest, OwnerCounterSnapshot, RowAddressHistory, TextEpochs,
};

/// Where a section lies. A root whose schema or statistics page is above [`ROOT_PAGE_BYTES`](crate::catalog::roots::ROOT_PAGE_BYTES)
/// is refused. The registers are split over small pages, so only the memory of the nodes that open the database limits them.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootPage {
    Schema,
    Statistics,
    Registers,
}

impl RootPage {
    pub const ALL: [Self; 3] = [Self::Schema, Self::Statistics, Self::Registers];
}

/// A part of the root that grows by itself. The set is fixed, so its names are safe as metric labels.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum RootSection {
    RowAddresses,
    TextCounts,
    InstantSeries,
    Globals,
    OwnerCounters,
    Erases,
    Definitions,
    /// Pins, holds, forks, restores and the summaries of archived files.
    Retention,
    /// The names, columns and index declarations of the tables in the catalog.
    Tables,
    Statistics,
    Other,
}

impl RootSection {
    pub const ALL: [Self; 11] = [
        Self::RowAddresses, Self::TextCounts, Self::InstantSeries, Self::Globals, Self::OwnerCounters, Self::Erases,
        Self::Definitions, Self::Retention, Self::Tables, Self::Statistics, Self::Other,
    ];

    /// The registers with a section of their own.
    const REGISTERS: [(&'static str, Self); 7] = [
        (RowAddressHistory::NAME, Self::RowAddresses),
        (TextEpochs::NAME, Self::TextCounts),
        (InstantSeriesManifest::NAME, Self::InstantSeries),
        (GlobalGenerations::NAME, Self::Globals),
        (OwnerCounterSnapshot::NAME, Self::OwnerCounters),
        (Erasure::NAME, Self::Erases),
        (Definitions::NAME, Self::Definitions),
    ];

    /// The section that counts the register snapshot `family`.
    fn of(family: &str) -> Self {
        match Self::REGISTERS.into_iter().find(|(name, _)| *name == family) {
            Some((_, section)) => section,
            None if IndexHead::NAMED_SNAPSHOTS.contains(&family) => Self::Retention,
            None => Self::Other,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::RowAddresses => "row_addresses",
            Self::TextCounts => "text_counts",
            Self::InstantSeries => "instant_series",
            Self::Globals => "globals",
            Self::OwnerCounters => "owner_counters",
            Self::Erases => "erases",
            Self::Definitions => "definitions",
            Self::Retention => "retention",
            Self::Tables => "tables",
            Self::Statistics => "statistics",
            Self::Other => "other",
        }
    }

    pub fn page(self) -> RootPage {
        match self {
            Self::RowAddresses | Self::InstantSeries | Self::Definitions | Self::Retention | Self::Tables => RootPage::Schema,
            Self::Statistics => RootPage::Statistics,
            Self::TextCounts | Self::Globals | Self::OwnerCounters | Self::Erases | Self::Other => RootPage::Registers,
        }
    }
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

    fn add(&mut self, section: RootSection, bytes: usize) {
        let held = self.0.entry(section).or_default();
        *held = held.saturating_add(bytes);
    }

    pub fn bytes(&self, section: RootSection) -> usize { self.0.get(&section).copied().unwrap_or(0) }

    pub fn on(&self, page: RootPage) -> usize {
        self.0.iter().filter(|(section, _)| section.page() == page).fold(0, |sum, (_, &bytes)| sum.saturating_add(bytes))
    }

    /// The section that takes the most of all, `None` while nothing does.
    pub fn largest(&self) -> Option<(RootSection, usize)> {
        RootPage::ALL.into_iter().filter_map(|page| self.largest_on(page)).max_by_key(|&(_, bytes)| bytes)
    }

    /// The section that takes the most of `page`, `None` while nothing does.
    pub fn largest_on(&self, page: RootPage) -> Option<(RootSection, usize)> {
        self.0.iter().map(|(&section, &bytes)| (section, bytes))
            .filter(|(section, bytes)| section.page() == page && *bytes > 0)
            .max_by_key(|&(_, bytes)| bytes)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn fixture(sizes: impl IntoIterator<Item = (RootSection, usize)>) -> Self { Self(sizes.into_iter().collect()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_register_is_counted_on_the_page_that_holds_it() {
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
