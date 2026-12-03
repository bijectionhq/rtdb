use std::cmp::Ordering;

use rtdb_types::{
    EventHeader, EventOp, Iid, Interval, TemporalBounds, Timestamp, Value,
    kernel::{ObjectRef, Pos},
};

use crate::{base4_bucket, bloom::Bloom};

use super::summary_step::{Bounds, BoundsSummary, join_summary};

/// Header of one stored piece in a table's history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PieceHeader {
    pub iid: Iid,
    pub valid_time: Interval,
    pub system_from: Timestamp,
    pub recency: Option<Timestamp>,
    pub position: Option<Pos>,
    pub op: EventOp,
}

/// Conservative bounds over a nonempty page or a nonempty group of pages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Summary(BoundsSummary);

impl Summary {
    fn of_header(header: PieceHeader) -> Self {
        let may_hold_erase = header.op == EventOp::Erase;
        let valid_time = if may_hold_erase {
            Interval::ALL
        } else {
            header.valid_time
        };
        Self(BoundsSummary {
            iid: point(u128::from_be_bytes(header.iid.0)),
            valid_from: point(valid_time.lower().0),
            valid_to: point(valid_time.upper().0),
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
    pub fn position_range(self) -> Option<(Pos, Pos)> {
        self.0
            .positions
            .map(|range| (Pos(range.lower), Pos(range.upper)))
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
            recency: self.recency_range().map(|(_, upper)| upper),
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
    fn intersects(self, bounds: TemporalBounds) -> bool {
        self.min_valid_from < bounds.valid_time.upper() && bounds.valid_time.lower() < self.max_valid_to
            && self.intersects_system_time(bounds)
    }
    fn intersects_system_time(self, bounds: TemporalBounds) -> bool { self.min_system_from < bounds.system_time.upper() }
    fn may_hold_erase(self) -> bool { self.min_valid_from == Timestamp::MIN && self.max_valid_to == Timestamp::MAX }
    fn can_affect(self, emit: Self) -> bool {
        emit.min_system_from <= self.max_system_from
            && self.min_valid_from < emit.max_valid_to && emit.min_valid_from < self.max_valid_to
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
        self.iid_range.is_none_or(|(lower, upper)| lower <= iid && iid <= upper)
            && self.iid_filter.as_ref().is_none_or(|filter| filter.may_contain(&iid))
    }
}

/// The pages that may hold a version of `iid`, in input order.
pub fn select_point_pages(pages: &[PageSummary], iid: Iid) -> Vec<&PageSummary> {
    pages.iter().filter(|page| page.may_hold(iid)).collect()
}

/// Where a file sits in a table's LSM: level 0, or a current or historical file from level 1.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FileClass { L0, Current, Historical }

/// A set of the places a read looks: the live index and the three file classes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct ClassMask(u8);

impl ClassMask {
    pub const NONE: Self = Self(0);
    pub const LIVE: Self = Self(1);
    pub const L0: Self = Self(1 << 1);
    pub const CURRENT: Self = Self(1 << 2);
    pub const HISTORICAL: Self = Self(1 << 3);
    /// The places that hold every version with an open system time, which is all a head read needs.
    pub const HEAD: Self = Self(Self::LIVE.0 | Self::L0.0 | Self::CURRENT.0);
    pub const ALL: Self = Self(Self::HEAD.0 | Self::HISTORICAL.0);

    pub const fn union(self, other: Self) -> Self { Self(self.0 | other.0) }
    pub const fn contains(self, other: Self) -> bool { self.0 & other.0 == other.0 }

    pub const fn admits(self, class: FileClass) -> bool {
        self.contains(match class { FileClass::L0 => Self::L0, FileClass::Current => Self::CURRENT, FileClass::Historical => Self::HISTORICAL })
    }
}

impl std::ops::BitOr for ClassMask {
    type Output = Self;
    fn bitor(self, other: Self) -> Self { self.union(other) }
}

/// One live data file of a table, as the catalog records it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileMeta {
    pub object: ObjectRef,
    pub level: u32,
    /// The file's IID partition as base-4 digits; empty at level 0.
    pub part: Vec<u8>,
    pub class: FileClass,
}

impl FileMeta {
    /// Whether every IID under this file's partition starts with `iid`'s digits, i.e. `part ⊑ iid`.
    pub fn covers(&self, iid: Iid) -> bool {
        self.part.iter().enumerate().all(|(depth, &digit)| base4_bucket(&iid.0, depth) == Some(digit))
    }
}

/// The files of `class` whose partition covers `iid`, in input order.
pub fn select_point(files: &[FileMeta], iid: Iid, class: ClassMask) -> Vec<&FileMeta> {
    files.iter().filter(|file| class.admits(file.class) && file.covers(iid)).collect()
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
/// Both groups keep their input order.
/// Calls `content_matches` in input order for IID-compatible pages whose temporal and recency bounds intersect.
/// A false result means no put in the page can match.
/// With temporal pruning bypassed or any IID-compatible page missing temporal bounds or recency, returns all IID-compatible pages in input order and skips the predicate.
pub fn select_pages<'a>(pages: &'a [PageSummary], options: PruningOptions, content_matches: impl FnMut(&PageSummary) -> bool) -> Vec<&'a PageSummary> {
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
    eligible.extend(pages.filter(|page| options.iid.is_none_or(|iid| page.may_hold(iid))));
    if options.bypass_temporal_pruning || eligible.iter().any(|page| page.temporal.is_none() || page.recency.is_none()) {
        std::mem::swap(eligible, emitted);
        return;
    }
    let minimum_recency = options.bounds.valid_time.lower().min(options.bounds.system_time.lower());
    let intersects = |page: &PageSummary, temporal: TemporalSummary| {
        temporal.intersects(options.bounds) && page.recency.is_none_or(|recency| minimum_recency < recency)
    };
    for page in eligible.iter().copied() {
        let Some(temporal) = page.temporal else { continue; };
        if intersects(page, temporal) && content_matches(page) {
            emitted.push(page);
        } else if temporal.intersects_system_time(options.bounds) || temporal.may_hold_erase() {
            dependent.push(page);
        }
    }
    let initial_matches = emitted.len();
    if initial_matches == 0 { return; }
    let min_valid_from = emitted.iter().filter_map(|page| page.temporal.map(|t| t.min_valid_from)).min().unwrap_or(Timestamp::MIN);
    let min_system_from = emitted.iter().filter_map(|page| page.temporal.map(|t| t.min_system_from)).min().unwrap_or(Timestamp::MIN);
    for page in dependent.iter().copied() {
        let Some(temporal) = page.temporal else { continue; };
        if temporal.max_system_from < min_system_from { continue; }
        let retains = temporal.may_hold_erase() || if options.projects_temporal_columns && !options.clamp_valid_time {
            page.recency.is_none_or(|recency| recency >= min_valid_from || recency >= min_system_from)
                && emitted[..initial_matches].iter().any(|candidate| candidate.temporal.is_none_or(|t| temporal.can_affect(t)))
        } else { intersects(page, temporal) };
        if retains { emitted.push(page); }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_types::Interval;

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
            valid_time: Interval::new(Timestamp(valid.0), Timestamp(valid.1)).unwrap(), op: rtdb_types::EventOp::Put,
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

    #[test]
    fn point_selection_keeps_files_of_the_class_whose_partition_covers_the_iid() {
        let file = |seq, class, part: &[u8]| FileMeta {
            object: ObjectRef { name: rtdb_types::kernel::ObjectName { incarnation: rtdb_types::kernel::Incarnation([0; 32]), seq }, digest: [0; 32] },
            level: u32::from(class != FileClass::L0), part: part.to_vec(), class,
        };
        let files = [file(0, FileClass::L0, &[]), file(1, FileClass::Current, &[1]), file(2, FileClass::Current, &[2]),
            file(3, FileClass::Historical, &[1, 3])];
        let iid = Iid([0b0111_0000; 16]);
        assert_eq!(select_point(&files, iid, ClassMask::HEAD), [&files[0], &files[1]]);
        assert_eq!(select_point(&files, iid, ClassMask::ALL), [&files[0], &files[1], &files[3]]);
        assert_eq!(select_point(&files, iid, ClassMask::CURRENT | ClassMask::HISTORICAL), [&files[1], &files[3]]);
        assert!(ClassMask::HEAD.contains(ClassMask::LIVE) && !ClassMask::HEAD.admits(FileClass::Historical));
    }

    fn summary_row(id: u8, position: Option<Pos>, from: i64, to: i64) -> PieceHeader {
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
        let a = summary_row(5, Some(Pos(40)), 10, 11);
        let b = summary_row(1, Some(Pos(60)), -3, 35);
        let summary = summarize([a, b]).unwrap();

        assert_eq!(summary.iid_range(), (b.iid, a.iid));
        assert_eq!(summary.position_range(), Some((Pos(40), Pos(60))));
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
        let known = summarize([summary_row(1, Some(Pos(9)), -1, 0)]).unwrap();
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

#[derive(Clone, Debug, PartialEq)]
pub struct ScalarBounds { pub minimum: Value, pub maximum: Value }

#[derive(Clone, Debug, PartialEq)]
pub struct ColumnSummary {
    pub bounds: Option<ScalarBounds>,
    pub null_count: Option<u64>,
    pub value_count: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Comparison { Equal, NotEqual, Less, LessEqual, Greater, GreaterEqual }

impl ColumnSummary {
    /// False proves that no value matches; incomparable types, NaNs and unsigned physical bounds return true.
    pub fn may_match(&self, comparison: Comparison, value: &Value) -> bool {
        if self.value_count == Some(0) || matches!(value, Value::Null | Value::Undefined) { return false; }
        let Some(bounds) = &self.bounds else { return true; };
        if [&bounds.minimum, &bounds.maximum].iter().any(|value| matches!(value, Value::U8(_) | Value::U16(_) | Value::U32(_) | Value::U64(_))) { return true; }
        let Some(minimum) = scalar_compare(&bounds.minimum, value) else { return true; };
        let Some(maximum) = scalar_compare(&bounds.maximum, value) else { return true; };
        match comparison {
            Comparison::Equal => minimum != Ordering::Greater && maximum != Ordering::Less,
            Comparison::NotEqual => minimum != Ordering::Equal || maximum != Ordering::Equal,
            Comparison::Less => minimum == Ordering::Less,
            Comparison::LessEqual => minimum != Ordering::Greater,
            Comparison::Greater => maximum == Ordering::Greater,
            Comparison::GreaterEqual => maximum != Ordering::Less,
        }
    }

    pub fn may_be_null(&self) -> bool { self.null_count != Some(0) }
}

fn scalar_compare(left: &Value, right: &Value) -> Option<Ordering> {
    match (left, right) {
        (Value::Bool(a), Value::Bool(b)) => Some(a.cmp(b)),
        (Value::I8(a), Value::I8(b)) => Some(a.cmp(b)),
        (Value::I16(a), Value::I16(b)) => Some(a.cmp(b)),
        (Value::I32(a), Value::I32(b)) => Some(a.cmp(b)),
        (Value::I64(a), Value::I64(b)) => Some(a.cmp(b)),
        (Value::U8(a), Value::U8(b)) => Some(a.cmp(b)),
        (Value::U16(a), Value::U16(b)) => Some(a.cmp(b)),
        (Value::U32(a), Value::U32(b)) => Some(a.cmp(b)),
        (Value::U64(a), Value::U64(b)) => Some(a.cmp(b)),
        (Value::F32(a), Value::F32(b)) => a.partial_cmp(b),
        (Value::F64(a), Value::F64(b)) => a.partial_cmp(b),
        (Value::Utf8(a), Value::Utf8(b)) => Some(a.as_bytes().cmp(b.as_bytes())),
        (Value::Binary(a), Value::Binary(b)) | (Value::FixedSizeBinary(a), Value::FixedSizeBinary(b)) => Some(a.cmp(b)),
        (Value::Uuid(a), Value::Uuid(b)) => Some(a.cmp(b)),
        (Value::DateDay(a), Value::DateDay(b)) => Some(a.cmp(b)),
        (Value::DateMilli(a), Value::DateMilli(b)) => Some(a.cmp(b)),
        (Value::Time { value: a, unit: au, bit_width: aw }, Value::Time { value: b, unit: bu, bit_width: bw }) if au == bu && aw == bw => Some(a.cmp(b)),
        (Value::Timestamp { value: a, unit: au, timezone: az }, Value::Timestamp { value: b, unit: bu, timezone: bz }) if au == bu && az == bz => Some(a.cmp(b)),
        (Value::Duration { value: a, unit: au }, Value::Duration { value: b, unit: bu }) if au == bu => Some(a.cmp(b)),
        _ => None,
    }
}
