//! Which page holds a section of a root, and how the bytes of the sections add up.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a section lies. The statistics page must fit [`ROOT_PAGE_BYTES`](crate::catalog::roots::ROOT_PAGE_BYTES).
/// The schema and registers are split over bounded pages. Openers still pay for the entire image.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RootPage {
    Schema,
    Statistics,
    Registers,
}

/// A part of the root that grows by itself. The set is fixed, so its names are safe as metric labels.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, Ord, PartialEq, PartialOrd))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn page_of(section: RootSection) -> RootPage {
    match section {
        RootSection::RowAddresses | RootSection::Definitions | RootSection::Retention
        | RootSection::Tables => RootPage::Schema,
        RootSection::Statistics => RootPage::Statistics,
        RootSection::InstantSeries | RootSection::TextCounts | RootSection::Globals | RootSection::OwnerCounters | RootSection::Erases
        | RootSection::Other => RootPage::Registers,
    }
}

/// The sum, or the largest count where the sum is no `usize`.
pub open spec fn sum(held: usize, bytes: usize) -> usize {
    if held + bytes <= usize::MAX { (held + bytes) as usize } else { usize::MAX }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == page_of(section)))]
pub(crate) fn section_page(section: RootSection) -> RootPage {
    match section {
        RootSection::RowAddresses | RootSection::Definitions | RootSection::Retention
        | RootSection::Tables => RootPage::Schema,
        RootSection::Statistics => RootPage::Statistics,
        RootSection::InstantSeries | RootSection::TextCounts | RootSection::Globals | RootSection::OwnerCounters | RootSection::Erases
        | RootSection::Other => RootPage::Registers,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> page_of(section) == page))]
pub(crate) fn lies_on(section: RootSection, page: RootPage) -> bool {
    match (section_page(section), page) {
        (RootPage::Schema, RootPage::Schema)
        | (RootPage::Statistics, RootPage::Statistics)
        | (RootPage::Registers, RootPage::Registers) => true,
        (RootPage::Schema | RootPage::Statistics | RootPage::Registers, _) => false,
    }
}

/// The section that counts a register: its `own` one, else the one of the registers that the index head names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match own {
        Some(section) => section,
        None => if of_head { RootSection::Retention } else { RootSection::Other },
    },
))]
pub(crate) fn register_section(own: Option<RootSection>, of_head: bool) -> RootSection {
    match own {
        Some(section) => section,
        None if of_head => RootSection::Retention,
        None => RootSection::Other,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sum(held, bytes)))]
pub(crate) fn grown(held: usize, bytes: usize) -> usize {
    if bytes <= usize::MAX - held { held + bytes } else { usize::MAX }
}

/// The bytes of `page` after `section` was counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if page_of(section) == page { sum(held, bytes) } else { held },
))]
pub(crate) fn page_bytes(held: usize, section: RootSection, bytes: usize, page: RootPage) -> usize {
    if lies_on(section, page) { grown(held, bytes) } else { held }
}

/// `section` where it takes something of `page`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if page_of(section) == page && bytes > 0 { Some((section, bytes)) } else { None },
))]
pub(crate) fn takes_of(section: RootSection, bytes: usize, page: RootPage) -> Option<(RootSection, usize)> {
    if bytes > 0 && lies_on(section, page) { Some((section, bytes)) } else { None }
}

/// The larger of two. Of two that take the same, the `next` one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (held, next) {
        (Some(first), Some(second)) => if second.1 >= first.1 { next } else { held },
        (Some(_), None) => held,
        (None, _) => next,
    },
))]
pub(crate) fn larger(held: Option<(RootSection, usize)>, next: Option<(RootSection, usize)>) -> Option<(RootSection, usize)> {
    match (held, next) {
        (Some(first), Some(second)) => if first.1 > second.1 { Some(first) } else { Some(second) },
        (Some(first), None) => Some(first),
        (None, second) => second,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match section {
        RootSection::RowAddresses => out@ == "row_addresses"@,
        RootSection::TextCounts => out@ == "text_counts"@,
        RootSection::InstantSeries => out@ == "instant_series"@,
        RootSection::Globals => out@ == "globals"@,
        RootSection::OwnerCounters => out@ == "owner_counters"@,
        RootSection::Erases => out@ == "erases"@,
        RootSection::Definitions => out@ == "definitions"@,
        RootSection::Retention => out@ == "retention"@,
        RootSection::Tables => out@ == "tables"@,
        RootSection::Statistics => out@ == "statistics"@,
        RootSection::Other => out@ == "other"@,
    },
))]
pub(crate) fn section_name(section: RootSection) -> &'static str {
    match section {
        RootSection::RowAddresses => "row_addresses",
        RootSection::TextCounts => "text_counts",
        RootSection::InstantSeries => "instant_series",
        RootSection::Globals => "globals",
        RootSection::OwnerCounters => "owner_counters",
        RootSection::Erases => "erases",
        RootSection::Definitions => "definitions",
        RootSection::Retention => "retention",
        RootSection::Tables => "tables",
        RootSection::Statistics => "statistics",
        RootSection::Other => "other",
    }
}
