//! Typed row events and the projection shared by hosted and embedded feeds.

use std::{num::NonZeroU64, ops::Bound};
use std::collections::BTreeSet;

use rtdb_value::{coord::{Cut, TimedCut, Version}, timestamp::Timestamp};

use rtdb_index::derive::{cover, uncovered};
use crate::{filter::ValidSelect, interest::Selection, model::{Row, TableName, ValidTime}};

mod hash_range;
pub use hash_range::KeyedSelection;
mod declared_key;
pub use declared_key::DeclaredReactionKey;
pub mod events;
pub mod lanes;

pub const CHANGE_WINDOW: u64 = 1 << 16;
const MAX_GROUPS: usize = 1024;
const MAX_EVENTS: usize = 4096;
const MAX_BYTES: usize = 64 * 1024 * 1024;

/// A reaction's immutable hash input within one logical place.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Deserialize, serde::Serialize)]
pub enum KeySelector {
    RowId,
    DeclaredColumn(String),
}

pub fn group_limit(requested: u32) -> usize {
    std::num::NonZeroUsize::new(requested as usize).map_or(MAX_GROUPS, |limit| limit.get().min(MAX_GROUPS))
}

/// An exclusive cursor. An ordinal is assigned before selection and erase masking.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChangeCursor {
    Commit(Version),
    Event { version: Version, ordinal: NonZeroU64 },
}

impl ChangeCursor {
    pub fn version(self) -> Version {
        match self {
            Self::Commit(version) | Self::Event { version, .. } => version,
        }
    }

    pub fn ordinal(self) -> Option<NonZeroU64> {
        match self {
            Self::Commit(_) => None,
            Self::Event { ordinal, .. } => Some(ordinal),
        }
    }

    /// Includes every event consumed by `earlier`.
    pub fn covers(self, earlier: Self) -> bool {
        self >= earlier
    }
}

impl Ord for ChangeCursor {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.version().cmp(&other.version()).then_with(|| match (self.ordinal(), other.ordinal()) {
            (Some(left), Some(right)) => left.cmp(&right),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        })
    }
}

impl PartialOrd for ChangeCursor {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}

/// A hosted lane's exclusive cursor in the writer's signed receipt order.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Deserialize, serde::Serialize)]
pub struct WriterChangeCursor {
    version: Version,
    end: WriterCommitEnd,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Deserialize, serde::Serialize)]
enum WriterCommitEnd {
    Receipt([u8; 32]),
    Complete,
}

impl WriterChangeCursor {
    pub fn commit(version: Version) -> Self { Self { version, end: WriterCommitEnd::Complete } }

    pub fn event(version: Version, receipt: [u8; 32]) -> Self {
        Self { version, end: WriterCommitEnd::Receipt(receipt) }
    }

    pub fn version(self) -> Version { self.version }

    pub fn receipt(self) -> Option<[u8; 32]> {
        match self.end {
            WriterCommitEnd::Receipt(receipt) => Some(receipt),
            WriterCommitEnd::Complete => None,
        }
    }

    pub fn unconsumed(self) -> Bound<(Version, [u8; 32])> {
        Bound::Excluded((self.version, self.receipt().unwrap_or([u8::MAX; 32])))
    }
}

/// The committing writer's database and version, and this event's position in that commit.
/// A consumer can store the receipt alongside its effects using an ordinary atomic submit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChangeReceipt {
    pub commit: Cut,
    pub ordinal: NonZeroU64,
}

impl ChangeReceipt {
    pub fn cursor(self) -> ChangeCursor {
        ChangeCursor::Event { version: self.commit.version(), ordinal: self.ordinal }
    }
}

/// Zero requests the server maximum for each independent limit.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ChangeLimits {
    pub groups: u32,
    pub events: u32,
    pub bytes: u32,
}

impl ChangeLimits {
    pub fn event_limit(self) -> usize { bounded(self.events, MAX_EVENTS) }
    pub fn byte_limit(self) -> usize { bounded(self.bytes, MAX_BYTES) }
}

fn bounded(requested: u32, max: usize) -> usize {
    if requested == 0 { max } else { (requested as usize).min(max) }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Changes {
    Page {
        through: TimedCut,
        cursor: ChangeCursor,
        groups: Vec<ChangeGroup<ReceiptedChange>>,
        range_completeness: Vec<RangeCompleteness>,
    },
    Restored { cap: Version, at: Version, cap_time: Option<Timestamp> },
}

/// A storage-key range covered by the admitted selection through a whole version.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RangeCompleteness {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
    pub complete_through: Version,
}

/// The delivery cursor caps each named range, even when its source finished reading further.
pub fn range_completeness(
    selection: &Selection, through: Version, partial: bool,
) -> impl Iterator<Item = RangeCompleteness> + '_ {
    let complete = through.0.checked_sub(u64::from(partial)).map(Version);
    selection.places.iter().filter_map(move |place| {
        let complete_through = complete?;
        let (start, end) = rtdb_value::place::place_key_range(place)?;
        Some(RangeCompleteness { start, end, complete_through })
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReceiptedChange {
    pub receipt: ChangeReceipt,
    pub change: RowChange,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CursorPinLapsing {
    pub cursor: ChangeCursor,
    pub expires: Timestamp,
}

/// A feed read under a retained cursor. The warning can accompany an empty page.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PinnedChanges {
    pub changes: Changes,
    pub pin_lapsing: Option<CursorPinLapsing>,
}

pub enum FeedWindow<T> {
    Restored(T),
    Through(u64),
}

/// The next page stops at the first cap ahead of it. A cursor at or inside an undone span gets a marker.
/// The newest span containing a cursor outranks a span with the cursor exactly at its cap.
pub fn feed_window<T>(
    after: u64, mut upper: u64, newest_first: impl IntoIterator<Item = T>, positions: impl Fn(&T) -> (u64, u64),
) -> FeedWindow<T> {
    let mut at_cap = None;
    for restore in newest_first {
        let (cap, marker) = positions(&restore);
        if cap < after && after < marker { return FeedWindow::Restored(restore); }
        if cap == after && after < marker && at_cap.is_none() { at_cap = Some(restore); }
        if cap > after { upper = upper.min(cap); }
    }
    at_cap.map_or(FeedWindow::Through(upper), FeedWindow::Restored)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChangeGroup<T = RowChange> {
    pub at: Version,
    pub events: Vec<T>,
}

/// Collapse an already bounded, ordered page, preserving its original coverage.
/// A point keeps one key in the working set, and an event with no key survives unchanged.
pub fn retain_latest_rows<T, K: Ord>(groups: &mut Vec<ChangeGroup<T>>, mut key: impl FnMut(&mut T) -> Option<K>) {
    let mut seen = BTreeSet::new();
    for group in groups.iter_mut().rev() {
        group.events.reverse();
        group.events.retain_mut(|event| key(event).is_none_or(|key| seen.insert(key)));
        group.events.reverse();
    }
    groups.retain(|group| !group.events.is_empty());
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RowChange<Image = Row> {
    pub table: TableName,
    pub place: Vec<u8>,
    pub id: Vec<u8>,
    /// Readable prior images over the valid-time slices replaced by this event.
    pub before: Vec<Image>,
    pub action: ChangeAction<Image>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ChangeAction<Image = Row> {
    Put(Image),
    Touched,
    Delete,
    Erased,
    /// An admitted receipt whose removed image is masked. The selected change has no row address.
    ErasedAddress,
    Schema,
}

impl<Image> RowChange<Image> {
    /// Point changes can be applied as a whole-row replacement or removal.
    pub fn coalescing_key(&mut self) -> Option<Vec<u8>> {
        self.before.clear();
        match self.action {
            ChangeAction::Put(_) | ChangeAction::Touched | ChangeAction::Delete | ChangeAction::Erased =>
                Some(rtdb_value::place::row_key(&self.place, &self.id)),
            ChangeAction::ErasedAddress | ChangeAction::Schema => None,
        }
    }

    /// Projects the change with the same predicate for owned and shared images, after storage masks its reads.
    /// The caller strips memberships from images before exposing them.
    pub fn select_valid_with(
        mut self, selection: &Selection, valid: ValidSelect, visible: bool, at: i64,
        row: impl Fn(&Image) -> &Row,
    ) -> Option<Self> {
        if selection.table != self.table
            || (!matches!(self.action, ChangeAction::Schema) && !selection.admits_place(&self.place))
        {
            return None;
        }
        if matches!(self.action, ChangeAction::ErasedAddress) {
            self.place.clear();
            self.id.clear();
            self.before.clear();
            return visible.then_some(self);
        }
        if selection.ids_only && matches!(self.action, ChangeAction::Delete)
            && selection.filter.as_ref().is_some_and(|filter| !filter.may_match_id(&self.id))
        {
            return None;
        }
        let matches = |image: &Image| {
            let row = row(image);
            valid.admits(&row.valid) && row.live_at(at) && selection.matches(row)
        };
        self.before.retain(matches);
        if let ChangeAction::Put(after) = &self.action {
            if visible && matches(after) {
                if selection.ids_only { self.action = ChangeAction::Touched; }
            } else if !self.before.is_empty() {
                self.action = ChangeAction::Delete;
            } else {
                return None;
            }
        } else if self.before.is_empty()
            && (!visible || (valid != ValidSelect::All && matches!(self.action, ChangeAction::Delete)))
        {
            return None;
        }
        if selection.ids_only || matches!(self.action, ChangeAction::Erased | ChangeAction::Schema) {
            self.before.clear();
        }
        Some(self)
    }
}

impl RowChange {
    /// Match the interest after storage has masked erased rows and determined which images its authority reads.
    pub fn select(self, selection: &Selection, visible: bool, at: i64) -> Option<Self> {
        self.select_valid(selection, ValidSelect::All, visible, at)
    }

    pub fn select_valid(self, selection: &Selection, valid: ValidSelect, visible: bool, at: i64) -> Option<Self> {
        let mut selected = self.select_valid_with(selection, valid, visible, at, |row| row)?;
        for row in &mut selected.before { row.units.clear(); }
        if let ChangeAction::Put(after) = &mut selected.action { after.units.clear(); }
        Some(selected)
    }
}

/// Visible predecessor images, newest edit first, clipped to the interval being replaced.
/// An edit with no image still covers its valid interval.
pub fn prior_images<T>(
    edits: impl IntoIterator<Item = (ValidTime, Option<T>)>,
    replaced: ValidTime,
) -> Vec<(ValidTime, T)>
where
    T: Clone,
{
    let replaced_end = replaced.to.unwrap_or(i64::MAX);
    let mut covered = Vec::new();
    let mut images = Vec::new();
    for (valid, image) in edits {
        let lo = valid.from.max(replaced.from);
        let hi = valid.to.unwrap_or(i64::MAX).min(replaced_end);
        if lo >= hi { continue; }
        if let Some(image) = image {
            images.extend(uncovered(&covered, lo, hi).into_iter().map(|(from, to)| {
                (ValidTime { from, to: (to != i64::MAX).then_some(to) }, image.clone())
            }));
        }
        cover(&mut covered, lo, hi);
        if covered.as_slice() == [(replaced.from, replaced_end)] { break; }
    }
    images
}

/// Counts the newest-first prefix of `edits` needed to cover `ValidTime::ALWAYS`,
/// stopping early once `limit` edits have been examined without settling.
/// Any older edit beyond the returned count is completely superseded in every valid
/// instant and cannot affect `prior_images(..., ValidTime::ALWAYS)`.
pub fn visible_history_len(
    edits: impl IntoIterator<Item = ValidTime>,
    limit: usize,
) -> usize {
    let mut iter = edits.into_iter();
    let Some(first) = iter.next() else { return 0; };
    if first == ValidTime::ALWAYS || limit <= 1 {
        return 1;
    }
    let mut covered = Vec::new();
    let mut count = 1usize;
    let lo = first.from;
    let hi = first.to.unwrap_or(i64::MAX);
    if lo < hi {
        cover(&mut covered, lo, hi);
        if covered.as_slice() == [(i64::MIN, i64::MAX)] {
            return 1;
        }
    }
    for valid in iter {
        count += 1;
        let lo = valid.from;
        let hi = valid.to.unwrap_or(i64::MAX);
        if lo < hi {
            cover(&mut covered, lo, hi);
            if covered.as_slice() == [(i64::MIN, i64::MAX)] {
                break;
            }
        }
        if count >= limit {
            break;
        }
    }
    count
}

#[derive(Clone, Copy)]
pub enum PriorImage<T> {
    Readable(T),
    Masked,
}

/// A masked predecessor slice turns its delete into an address-only event.
/// An actual deletion still covers older edits without contributing an image.
pub fn change_before_images<T: Clone>(
    edits: impl IntoIterator<Item = (ValidTime, Option<PriorImage<T>>)>, replaced: ValidTime, deleting: bool,
) -> Option<Vec<(ValidTime, T)>> {
    let mut before = Vec::new();
    for (valid, image) in prior_images(edits, replaced) {
        match image {
            PriorImage::Readable(image) => before.push((valid, image)),
            PriorImage::Masked if deleting => return None,
            PriorImage::Masked => {}
        }
    }
    Some(before)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{filter::{Column, Compare, Filter}, model::Value};

    #[test]
    fn keys_only_deletes_keep_unknown_images_but_skip_disjoint_addresses() {
        let table = TableName::new("app", "offers").unwrap();
        let lower = Filter::Compare { column: Column::Id, op: Compare::Ge, value: Value::Id(b"m".to_vec()) };
        let field = Filter::IsNull(Column::Field("price".into()));
        let mut selection = Selection {
            table: table.clone(), places: BTreeSet::new(), families: BTreeSet::new(), ids_only: true,
            filter: Some(Filter::And(vec![lower.clone(), Filter::Not(Box::new(field.clone()))])),
        };
        let delete = |id: &[u8]| RowChange::<Row> {
            table: table.clone(), place: b"shop".to_vec(), id: id.to_vec(),
            before: Vec::new(), action: ChangeAction::Delete,
        };
        assert!(delete(b"a").select(&selection, true, 0).is_none());
        assert!(delete(b"m").select(&selection, true, 0).is_some());
        assert!(delete(b"m").select(&selection, false, 0).is_none());
        let erased = RowChange { action: ChangeAction::ErasedAddress, ..delete(b"a") };
        assert!(erased.select(&selection, true, 0).unwrap().id.is_empty());
        selection.filter = Some(Filter::Or(vec![lower, field]));
        assert!(delete(b"a").select(&selection, true, 0).is_some());
        selection.filter = Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(b"m".to_vec()) });
        assert!(delete(b"a").select(&selection, true, 0).is_none());
        assert!(delete(b"m").select(&selection, true, 0).is_some());
    }

    #[test]
    fn visible_history_len_stops_at_settling_suffix_or_limit() {
        assert_eq!(visible_history_len(std::iter::empty(), 10), 0);

        let overwrites = std::iter::repeat_n(ValidTime::ALWAYS, 2_000);
        assert_eq!(visible_history_len(overwrites, 1_025), 1);
        assert_eq!(visible_history_len([ValidTime::ALWAYS], 0), 1);

        let partial = |from, to| ValidTime { from, to: Some(to) };
        let mut with_base = vec![partial(10, 20), partial(20, 30), partial(30, 40), ValidTime::ALWAYS];
        with_base.extend((0..2_000).map(|i| partial(i * 10, i * 10 + 5)));
        assert_eq!(visible_history_len(with_base, 1_025), 4);

        let mut split_cover = vec![
            ValidTime { from: i64::MIN, to: Some(100) },
            ValidTime { from: 100, to: None },
        ];
        split_cover.extend((0..2_000).map(|i| partial(i * 10, i * 10 + 5)));
        assert_eq!(visible_history_len(split_cover, 1_025), 2);

        let unbounded = (0..1_500).map(|i| partial(i * 10, i * 10 + 5));
        assert_eq!(visible_history_len(unbounded, 514), 514);
    }
}
