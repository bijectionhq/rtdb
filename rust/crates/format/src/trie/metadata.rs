use {
    rtdb_storage_encoding::{time::{EventHeader, EventOp}, id::Iid, coord::Version},
    rtdb_value::{time::{Interval, TemporalBounds}, timestamp::Timestamp},
    rtdb_storage_encoding::object::ObjectRef,
};

use super::bloom::Bloom;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod metadata_step;
use metadata_step::{last_recency, least_time, not_ruled_out, projects_stored_times, row_span, spans_all_time, tells_bounds, within_ids};

use super::reach_step::{Extent, Limits, all_known, prune_temporally};
use super::select_step::{Dated, ScanBounds, may_show_page, select as select_dated_pages};
use super::summary_step::{Bounds, BoundsSummary, join_summary};
#[cfg(test)]
use super::summary_step::join_position;

/// The inclusive span of two authenticated position ranges.
#[cfg(test)]
pub fn cover_position_ranges(left: (Version, Version), right: (Version, Version)) -> (Version, Version) {
    let bounds = |(first, last): (Version, Version)| Bounds { lower: first.0, upper: last.0 };
    let joined = join_position(bounds(left), bounds(right));
    (Version(joined.lower), Version(joined.upper))
}

/// Header of one stored piece in a table's history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PieceHeader {
    pub iid: Iid,
    pub valid_time: Interval,
    pub system_from: Timestamp,
    pub recency: Option<Timestamp>,
    pub position: Option<Version>,
    pub op: EventOp,
}

/// Conservative bounds over a nonempty page or a nonempty group of pages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Summary(BoundsSummary);

impl Summary {
    fn of_header(header: PieceHeader) -> Self {
        let may_hold_erase = header.op == EventOp::Erase;
        let (valid_from, valid_to) = row_span(may_hold_erase, header.valid_time.lower().0, header.valid_time.upper().0);
        Self(BoundsSummary {
            iid: point(u128::from_be_bytes(header.iid.0)),
            valid_from: point(valid_from),
            valid_to: point(valid_to),
            system_from: point(header.system_from.0),
            positions: header.position.map(|position| point(position.0)),
            recency: header.recency.map(|recency| point(recency.0)),
            may_hold_erase,
        })
    }

    fn join(self, other: Self) -> Self {
        Self(join_summary(self.0, other.0))
    }

    pub fn iid_range(self) -> (Iid, Iid) {
        (
            Iid(self.0.iid.lower.to_be_bytes()),
            Iid(self.0.iid.upper.to_be_bytes()),
        )
    }

    /// The inclusive range, or unknown if any row lacks an authenticated history position.
    pub fn position_range(self) -> Option<(Version, Version)> {
        self.0
            .positions
            .map(|range| (Version(range.lower), Version(range.upper)))
    }

    pub fn valid_from_range(self) -> (Timestamp, Timestamp) {
        (
            Timestamp(self.0.valid_from.lower),
            Timestamp(self.0.valid_from.upper),
        )
    }

    pub fn valid_to_range(self) -> (Timestamp, Timestamp) {
        (
            Timestamp(self.0.valid_to.lower),
            Timestamp(self.0.valid_to.upper),
        )
    }

    pub fn system_from_range(self) -> (Timestamp, Timestamp) {
        (
            Timestamp(self.0.system_from.lower),
            Timestamp(self.0.system_from.upper),
        )
    }

    /// The inclusive range, or unknown if any row lacks a recency bound.
    pub fn recency_range(self) -> Option<(Timestamp, Timestamp)> {
        self.0
            .recency
            .map(|range| (Timestamp(range.lower), Timestamp(range.upper)))
    }

    pub fn may_hold_erase(self) -> bool {
        self.0.may_hold_erase
    }

    /// Projects the bounds used by page selection.
    pub fn page(self, page_index: u32) -> PageSummary {
        PageSummary {
            page_index,
            temporal: Some(TemporalSummary {
                min_valid_from: self.valid_from_range().0,
                max_valid_to: self.valid_to_range().1,
                min_system_from: self.system_from_range().0,
                max_system_from: self.system_from_range().1,
            }),
            recency: last_recency(self.0.recency.map(|range| (range.lower, range.upper))).map(Timestamp),
            iid_range: Some(self.iid_range()),
            iid_filter: None,
        }
    }
}

fn point<T: Copy>(value: T) -> Bounds<T> {
    Bounds {
        lower: value,
        upper: value,
    }
}

/// Covers all headers in a page. An empty page has no summary.
pub fn summarize(headers: impl IntoIterator<Item = PieceHeader>) -> Option<Summary> {
    summarize_derived(headers.into_iter().map(Summary::of_header))
}

/// Covers the union of the inputs. Each unknown range remains unknown in the result.
pub fn summarize_derived(inputs: impl IntoIterator<Item = Summary>) -> Option<Summary> {
    inputs.into_iter().reduce(Summary::join)
}

/// Summarizes headers as they are decoded and returns the first decoding error.
pub fn try_summarize<E>(
    headers: impl IntoIterator<Item = Result<PieceHeader, E>>,
) -> Result<Option<Summary>, E> {
    headers
        .into_iter()
        .try_fold(None, |summary: Option<Summary>, header| {
            let next = Summary::of_header(header?);
            Ok(Some(summary.map_or(next, |summary| summary.join(next))))
        })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TemporalSummary {
    pub min_valid_from: Timestamp,
    pub max_valid_to: Timestamp,
    pub min_system_from: Timestamp,
    pub max_system_from: Timestamp,
}

impl TemporalSummary {
    /// Whether versions with these bounds, none current from `recency` on, may be shown within `bounds`.
    pub fn may_show(self, recency: Timestamp, bounds: TemporalBounds) -> bool {
        let (valid, system) = (bounds.valid_time, bounds.system_time);
        super::reach_step::may_show((self.min_valid_from.0, self.max_valid_to.0), self.min_system_from.0, recency.0,
            (valid.lower().0, valid.upper().0), (system.lower().0, system.upper().0))
    }
    pub fn may_hold_erase(self) -> bool { spans_all_time(self.min_valid_from.0, self.max_valid_to.0) }
    fn extent(self) -> Extent {
        Extent {
            valid: (self.min_valid_from.0, self.max_valid_to.0),
            system: (self.min_system_from.0, self.max_system_from.0),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageSummary {
    pub page_index: u32,
    pub temporal: Option<TemporalSummary>,
    pub recency: Option<Timestamp>,
    /// Inclusive extrema; absence requires retaining the page for an IID lookup.
    pub iid_range: Option<(Iid, Iid)>,
    /// Every IID of the page; absence requires retaining the page for an IID lookup.
    pub iid_filter: Option<Bloom>,
}

impl PageSummary {
    /// Summarizes one page and builds the IID filter from the same rows.
    pub fn from_events(page_index: u32, rows: &[EventHeader], recency: Option<Timestamp>) -> Self {
        let mut filter = Bloom::with_capacity(rows.len());
        let summary = summarize(rows.iter().map(|row| {
            filter.insert(&row.iid);
            PieceHeader {
                iid: row.iid,
                valid_time: row.valid_time,
                system_from: row.system_from,
                recency,
                position: None,
                op: row.op,
            }
        }));
        match summary {
            Some(summary) => Self {
                iid_filter: Some(filter),
                ..summary.page(page_index)
            },
            None => Self {
                page_index,
                temporal: None,
                recency,
                iid_range: None,
                iid_filter: None,
            },
        }
    }

    fn may_hold(&self, iid: Iid) -> bool {
        let range = self.iid_range.map(|(lower, upper)| (u128::from_be_bytes(lower.0), u128::from_be_bytes(upper.0)));
        within_ids(range, u128::from_be_bytes(iid.0))
            && not_ruled_out(self.iid_filter.as_ref().map(|filter| filter.may_contain(&iid)))
    }

    /// With one page there are no other matches that could depend on it.
    /// Missing bounds or bypassing temporal pruning still admits every IID-compatible page.
    pub fn selected_alone(&self, options: PruningOptions, content_matches: bool) -> bool {
        if !not_ruled_out(options.iid.map(|iid| self.may_hold(iid))) { return false; }
        let Some((times, recency)) = self.temporal.zip(self.recency) else { return true; };
        options.bypass_temporal_pruning || (content_matches && times.may_show(recency, options.bounds))
    }
}

/// The pages that may hold a version of `iid`, in input order.
pub fn select_point_pages(pages: &[PageSummary], iid: Iid) -> Vec<&PageSummary> {
    pages.iter().filter(|page| page.may_hold(iid)).collect()
}

/// Where a file sits in a table's LSM: level 0, or a current or historical file from level 1.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FileClass { L0, Current, Historical }

/// One live data file of a table, as the catalog records it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileMeta {
    pub object: ObjectRef,
    pub level: u32,
    /// The file's IID partition as base-4 digits; empty at level 0.
    pub part: Vec<u8>,
    pub class: FileClass,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PruningOptions {
    pub bounds: TemporalBounds,
    pub projects_temporal_columns: bool,
    pub clamp_valid_time: bool,
    pub bypass_temporal_pruning: bool,
    pub iid: Option<Iid>,
}

/// Returns matching pages followed by pages that can supersede, constrain or erase their rows.
/// A page whose recency does not pass the bounds shows nothing and holds no erase, which never ends.
/// Where such a page is read all the same, to constrain a projected time, every page that may show a version is read with it.
/// Both groups keep their input order.
/// Calls `content_matches` in input order for IID-compatible pages whose temporal and recency bounds intersect.
/// A false result means no put in the page can match.
/// With temporal pruning bypassed or any IID-compatible page missing temporal bounds or recency, returns all IID-compatible pages in input order and skips the predicate.
pub fn select_pages(pages: &[PageSummary], options: PruningOptions, content_matches: impl FnMut(&PageSummary) -> bool) -> Vec<&PageSummary> {
    select_pages_from_iter(pages.iter(), options, content_matches)
}

/// Applies the selection rules of [`select_pages`] to summaries borrowed from the caller's storage.
#[doc(hidden)]
pub fn select_pages_from_iter<'a>(
    pages: impl Iterator<Item = &'a PageSummary>, options: PruningOptions, content_matches: impl FnMut(&PageSummary) -> bool,
) -> Vec<&'a PageSummary> {
    let mut eligible = Vec::new();
    let mut emitted = Vec::new();
    let mut dependent = Vec::new();
    select_pages_impl(pages, options, content_matches, &mut eligible, &mut emitted, &mut dependent);
    emitted
}

/// Applies the selection rules of [`select_pages`] using caller-owned worklists.
/// Clears all three worklists on entry and places the result in `emitted`.
/// Returning all IID-compatible pages can swap the allocations of `eligible` and `emitted`.
/// Capacity for one reference per page in each worklist avoids growth during selection.
#[doc(hidden)]
pub fn select_pages_with_scratch<'a>(
    pages: &'a [PageSummary], options: PruningOptions, content_matches: impl FnMut(&PageSummary) -> bool,
    eligible: &mut Vec<&'a PageSummary>, emitted: &mut Vec<&'a PageSummary>, dependent: &mut Vec<&'a PageSummary>,
) {
    select_pages_impl(pages.iter(), options, content_matches, eligible, emitted, dependent);
}

fn select_pages_impl<'a>(
    pages: impl Iterator<Item = &'a PageSummary>, options: PruningOptions, mut content_matches: impl FnMut(&PageSummary) -> bool,
    eligible: &mut Vec<&'a PageSummary>, emitted: &mut Vec<&'a PageSummary>, dependent: &mut Vec<&'a PageSummary>,
) {
    eligible.clear();
    emitted.clear();
    dependent.clear();
    eligible.extend(pages.filter(|page| not_ruled_out(options.iid.map(|iid| page.may_hold(iid)))));
    if !prune_temporally(options.bypass_temporal_pruning, || {
        all_known(eligible.as_slice(), |page: &PageSummary| tells_bounds(page.temporal.is_some(), page.recency.is_some()))
    }) {
        std::mem::swap(eligible, emitted);
        return;
    }
    let read = ScanBounds {
        valid: (options.bounds.valid_time.lower().0, options.bounds.valid_time.upper().0),
        system: (options.bounds.system_time.lower().0, options.bounds.system_time.upper().0),
        limits: Limits {
            least: least_time(options.bounds.valid_time.lower().0, options.bounds.system_time.lower().0),
            projects: projects_stored_times(options.projects_temporal_columns, options.clamp_valid_time),
        },
    };
    let dated: Vec<Dated<'a, PageSummary>> = eligible.iter().filter_map(|&page| {
        let temporal = page.temporal?;
        let recency = page.recency?;
        let extent = temporal.extent();
        let matched = may_show_page(read, extent, recency.0) && content_matches(page);
        Some(Dated { page, extent, recency: recency.0, matched })
    }).collect();
    let refs: Vec<&Dated<'a, PageSummary>> = dated.iter().collect();
    let mut selected = Vec::with_capacity(refs.len());
    let mut work = Vec::with_capacity(refs.len());
    select_dated_pages(read, refs.as_slice(), &mut selected, &mut work);
    emitted.extend(selected.into_iter().map(|dated| dated.page));
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::time::Interval;

    #[test]
    fn a_single_page_has_the_same_selection_as_the_dependency_walk() {
        let times = TemporalSummary { min_valid_from: Timestamp(10), max_valid_to: Timestamp(20),
            min_system_from: Timestamp(5), max_system_from: Timestamp(6) };
        for temporal in [None, Some(times)] {
            for recency in [None, Some(Timestamp(8)), Some(Timestamp(30))] {
                let page = PageSummary { page_index: 0, temporal, recency, iid_range: Some((Iid::MIN, Iid::MIN)), iid_filter: None };
                for iid in [None, Some(Iid::MIN), Some(Iid::MAX)] {
                    for valid in [0, 10, 20] {
                        for bypass_temporal_pruning in [false, true] {
                            let options = PruningOptions {
                                bounds: TemporalBounds { valid_time: Interval::at(Timestamp(valid)).unwrap(),
                                    system_time: Interval::at(Timestamp(10)).unwrap() },
                                projects_temporal_columns: true, clamp_valid_time: false, bypass_temporal_pruning, iid,
                            };
                            for matched in [false, true] {
                                let selected = select_pages(std::slice::from_ref(&page), options, |_| matched);
                                assert_eq!(page.selected_alone(options, matched), !selected.is_empty());
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn selection_checks_content_in_input_order_and_compares_only_initial_matches() {
        let page = |page_index, min_valid_from, max_valid_to| PageSummary {
            page_index,
            temporal: Some(TemporalSummary { min_valid_from, max_valid_to, min_system_from: Timestamp(5), max_system_from: Timestamp(5) }),
            recency: Some(Timestamp(100)),
            iid_range: None,
            iid_filter: None,
        };
        let pages = [
            page(0, Timestamp::MIN, Timestamp::MAX),
            page(1, Timestamp(10), Timestamp(20)),
            page(2, Timestamp(0), Timestamp(5)),
        ];
        let options = PruningOptions {
            bounds: TemporalBounds {
                valid_time: Interval::new(Timestamp(10), Timestamp(30)).unwrap(),
                system_time: Interval::new(Timestamp(0), Timestamp(10)).unwrap(),
            },
            projects_temporal_columns: true, clamp_valid_time: false, bypass_temporal_pruning: false, iid: None,
        };
        let mut visited = Vec::new();
        let selected = select_pages(&pages, options, |page| {
            visited.push(page.page_index);
            page.page_index == 1
        });
        assert_eq!(visited, [0, 1]);
        assert_eq!(selected, [&pages[1], &pages[0]]);

        let mut eligible = Vec::with_capacity(pages.len());
        let mut emitted = Vec::with_capacity(pages.len());
        let mut dependent = Vec::with_capacity(pages.len());
        select_pages_with_scratch(&pages, PruningOptions { bypass_temporal_pruning: true, ..options },
            |_| panic!("Bypassed pruning must skip content checks"), &mut eligible, &mut emitted, &mut dependent);
        assert_eq!(emitted, [&pages[0], &pages[1], &pages[2]]);
    }

    #[test]
    fn borrowed_selection_preserves_candidate_identity_and_order() {
        let page = |page_index| PageSummary {
            page_index,
            temporal: Some(TemporalSummary {
                min_valid_from: Timestamp(10), max_valid_to: Timestamp(20),
                min_system_from: Timestamp(5), max_system_from: Timestamp(5),
            }),
            recency: Some(Timestamp(100)),
            iid_range: None,
            iid_filter: None,
        };
        let pages = [
            page(8),
            page(3),
            PageSummary { temporal: Some(TemporalSummary {
                min_valid_from: Timestamp::MIN, max_valid_to: Timestamp::MAX,
                min_system_from: Timestamp(50), max_system_from: Timestamp(50),
            }), ..page(5) },
            PageSummary { temporal: None, recency: None, iid_range: Some((Iid::MIN, Iid::MIN)), ..page(2) },
            PageSummary { recency: None, ..page(6) },
        ];
        let options = PruningOptions {
            bounds: TemporalBounds {
                valid_time: Interval::new(Timestamp(10), Timestamp(30)).unwrap(),
                system_time: Interval::new(Timestamp(0), Timestamp(10)).unwrap(),
            },
            projects_temporal_columns: true, clamp_valid_time: false, bypass_temporal_pruning: false,
            iid: Some(Iid([9; 16])),
        };
        let mut visited = Vec::new();
        let selected = select_pages_from_iter([2, 0, 3, 1].into_iter().map(|index| &pages[index]), options, |page| {
            visited.push(page.page_index);
            std::ptr::eq(page, &pages[0])
        });
        assert_eq!(visited, [8, 3]);
        assert_eq!(selected.len(), 3);
        assert!(selected.into_iter().zip([0, 2, 1]).all(|(page, index)| std::ptr::eq(page, &pages[index])));

        let selected = select_pages_from_iter([2, 0, 3, 1, 4].into_iter().map(|index| &pages[index]), options,
            |_| panic!("Missing recency must skip content checks"));
        assert_eq!(selected, [&pages[2], &pages[0], &pages[1], &pages[4]]);
    }

    fn header(iid: Iid, valid: (i64, i64), system_from: i64) -> EventHeader {
        EventHeader {
            position: None, iid, system_from: Timestamp(system_from), commit_position: 0,
            valid_time: Interval::new(Timestamp(valid.0), Timestamp(valid.1)).unwrap(), op: rtdb_storage_encoding::time::EventOp::Put,
        }
    }

    #[test]
    fn a_summary_bounds_its_rows_and_its_filter_finds_every_iid() {
        let rows = [header(Iid([4; 16]), (5, 9), 3), header(Iid([2; 16]), (1, 20), 7), header(Iid([6; 16]), (2, 3), 1)];
        let summary = PageSummary::from_events(4, &rows, Some(Timestamp(50)));
        assert_eq!(summary.temporal, Some(TemporalSummary {
            min_valid_from: Timestamp(1), max_valid_to: Timestamp(20), min_system_from: Timestamp(1), max_system_from: Timestamp(7),
        }));
        assert_eq!(summary.iid_range, Some((Iid([2; 16]), Iid([6; 16]))));
        let pages = [summary, PageSummary::from_events(5, &[], None)];
        for row in &rows { assert_eq!(select_point_pages(&pages, row.iid), [&pages[0], &pages[1]]); }
        assert_eq!(select_point_pages(&pages, Iid([9; 16])), [&pages[1]]);
    }

    fn summary_row(id: u8, position: Option<Version>, from: i64, to: i64) -> PieceHeader {
        PieceHeader {
            iid: Iid([id; 16]),
            valid_time: Interval::from_micros(from, to).unwrap(),
            system_from: Timestamp(i64::from(id)),
            recency: Some(Timestamp(to)),
            position,
            op: EventOp::Put,
        }
    }

    #[test]
    fn metadata_summary_covers_rows_after_the_first() {
        let a = summary_row(5, Some(Version(40)), 10, 11);
        let b = summary_row(1, Some(Version(60)), -3, 35);
        let summary = summarize([a, b]).unwrap();

        assert_eq!(summary.iid_range(), (b.iid, a.iid));
        assert_eq!(summary.position_range(), Some((Version(40), Version(60))));
        assert_eq!(cover_position_ranges((Version(50), Version(60)), (Version(40), Version(45))),
            summary.position_range().unwrap());
        assert_eq!(summary.valid_from_range(), (Timestamp(-3), Timestamp(10)));
        assert_eq!(summary.valid_to_range(), (Timestamp(11), Timestamp(35)));
        assert_eq!(summary.system_from_range(), (Timestamp(1), Timestamp(5)));
        assert_eq!(
            summary.recency_range(),
            Some((Timestamp(11), Timestamp(35)))
        );
        assert_eq!(
            summary,
            summarize_derived([summarize([b]).unwrap(), summarize([a]).unwrap()]).unwrap()
        );
        assert_eq!(summarize([]), None);
    }

    #[test]
    fn metadata_summary_leaves_unpositioned_history_unbounded() {
        let mut erase = summary_row(2, None, 0, 1);
        erase.op = EventOp::Erase;
        erase.recency = None;
        let known = summarize([summary_row(1, Some(Version(9)), -1, 0)]).unwrap();
        let unknown = summarize([erase]).unwrap();
        let summary = summarize_derived([known, unknown]).unwrap();

        assert!(summary.may_hold_erase());
        assert_eq!(summary.position_range(), None);
        assert_eq!(summary.recency_range(), None);
        assert_eq!(summary.valid_from_range().0, Timestamp::MIN);
        assert_eq!(summary.valid_to_range().1, Timestamp::MAX);
    }

    #[test]
    fn metadata_page_bounds_cover_an_erase_outside_its_encoded_span() {
        let mut marker = header(Iid([4; 16]), (5, 9), 3);
        marker.op = EventOp::Erase;
        let page = PageSummary::from_events(4, &[marker], Some(Timestamp::MAX));
        let bounds = page.temporal.unwrap();
        assert_eq!(bounds.min_valid_from, Timestamp::MIN);
        assert_eq!(bounds.max_valid_to, Timestamp::MAX);
        assert!(page.may_hold(marker.iid));
    }

}
